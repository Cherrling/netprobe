// Package icmp implements shared Linux ping/raw sockets with one epoll loop.
package icmp

import (
	"container/heap"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"net/netip"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"netprobe/internal/model"
	"netprobe/internal/probe"
)

type Options struct {
	Capacity   int
	Mode       string
	IPv4, IPv6 bool
}
type queued struct {
	request probe.Request
	at      time.Time
}
type packetSocket struct {
	fd   int
	ipv4 bool
	id   uint16
}
type pending struct {
	serial          uint64
	socket          *packetSocket
	size            int
	start, deadline time.Time
	result          model.Result
	index           int
}
type deadlines []*pending

func (h deadlines) Len() int           { return len(h) }
func (h deadlines) Less(i, j int) bool { return h[i].deadline.Before(h[j].deadline) }
func (h deadlines) Swap(i, j int)      { h[i], h[j] = h[j], h[i]; h[i].index = i; h[j].index = j }
func (h *deadlines) Push(x any)        { p := x.(*pending); p.index = len(*h); *h = append(*h, p) }
func (h *deadlines) Pop() any {
	old := *h
	p := old[len(old)-1]
	old[len(old)-1] = nil
	*h = old[:len(old)-1]
	p.index = -1
	return p
}

type Backend struct {
	mu         sync.Mutex
	closed     bool
	terminal   error
	epoll      int
	wake       [2]int
	requests   chan queued
	results    chan model.Result
	slots      chan struct{}
	stop, done chan struct{}
	sockets    map[int]*packetSocket
	v4, v6     *packetSocket
	raw        bool
	nonce      [16]byte
	serial     uint64
	active     map[uint64]*pending
	deadlines  deadlines
	ignored    atomic.Uint64
}

// Ignored counts malformed, foreign, duplicate, late and insufficiently quoted
// packets. It is diagnostic; these packets never create a second probe result.
func (b *Backend) Ignored() uint64 { return b.ignored.Load() }

func New(o Options) (*Backend, error) {
	if o.Capacity < 1 || o.Capacity > 65535 || (!o.IPv4 && !o.IPv6) || (o.Mode != "ping" && o.Mode != "raw") {
		return nil, errors.New("invalid ICMP backend options")
	}
	b := &Backend{epoll: -1, wake: [2]int{-1, -1}, raw: o.Mode == "raw", requests: make(chan queued, o.Capacity), results: make(chan model.Result, o.Capacity), slots: make(chan struct{}, o.Capacity), stop: make(chan struct{}), done: make(chan struct{}), sockets: make(map[int]*packetSocket), active: make(map[uint64]*pending)}
	if _, err := rand.Read(b.nonce[:]); err != nil {
		return nil, err
	}
	var err error
	b.epoll, err = syscall.EpollCreate1(syscall.EPOLL_CLOEXEC)
	if err != nil {
		return nil, err
	}
	fail := func(err error) (*Backend, error) { return nil, errors.Join(err, b.closeFDs()) }
	if err = syscall.Pipe2(b.wake[:], syscall.O_NONBLOCK|syscall.O_CLOEXEC); err != nil {
		return fail(err)
	}
	if err = syscall.EpollCtl(b.epoll, syscall.EPOLL_CTL_ADD, b.wake[0], &syscall.EpollEvent{Events: syscall.EPOLLIN, Fd: int32(b.wake[0])}); err != nil {
		return fail(err)
	}
	if o.IPv4 {
		b.v4, err = b.openSocket(true)
		if err != nil {
			return fail(err)
		}
	}
	if o.IPv6 {
		b.v6, err = b.openSocket(false)
		if err != nil {
			return fail(err)
		}
	}
	go b.run()
	return b, nil
}
func (b *Backend) openSocket(ipv4 bool) (*packetSocket, error) {
	family, protocol, level, recverr := syscall.AF_INET6, syscall.IPPROTO_ICMPV6, syscall.IPPROTO_IPV6, syscall.IPV6_RECVERR
	var bind syscall.Sockaddr = &syscall.SockaddrInet6{}
	if ipv4 {
		family, protocol, level, recverr = syscall.AF_INET, syscall.IPPROTO_ICMP, syscall.IPPROTO_IP, syscall.IP_RECVERR
		bind = &syscall.SockaddrInet4{}
	}
	kind := syscall.SOCK_DGRAM
	if b.raw {
		kind = syscall.SOCK_RAW
	}
	fd, err := syscall.Socket(family, kind|syscall.SOCK_NONBLOCK|syscall.SOCK_CLOEXEC, protocol)
	if err != nil {
		return nil, err
	}
	fail := func(err error) (*packetSocket, error) { return nil, errors.Join(err, syscall.Close(fd)) }
	if err = syscall.Bind(fd, bind); err != nil {
		return fail(err)
	}
	if err = syscall.SetsockoptInt(fd, level, recverr, 1); err != nil {
		return fail(err)
	}
	s := &packetSocket{fd: fd, ipv4: ipv4, id: binary.BigEndian.Uint16(b.nonce[:2])}
	if !b.raw {
		local, err := syscall.Getsockname(fd)
		if err != nil {
			return fail(err)
		}
		switch a := local.(type) {
		case *syscall.SockaddrInet4:
			s.id = uint16(a.Port)
		case *syscall.SockaddrInet6:
			s.id = uint16(a.Port)
		default:
			return fail(errors.New("unexpected ping socket address"))
		}
	}
	if err = syscall.EpollCtl(b.epoll, syscall.EPOLL_CTL_ADD, fd, &syscall.EpollEvent{Events: syscall.EPOLLIN | syscall.EPOLLERR, Fd: int32(fd)}); err != nil {
		return fail(err)
	}
	b.sockets[fd] = s
	return s, nil
}
func (b *Backend) closeFDs() error {
	var err error
	for fd := range b.sockets {
		err = errors.Join(err, syscall.Close(fd))
	}
	for _, fd := range []int{b.epoll, b.wake[0], b.wake[1]} {
		if fd >= 0 {
			err = errors.Join(err, syscall.Close(fd))
		}
	}
	return err
}

// TrySubmit never waits for network I/O or result consumption. A rejected request
// produces no result; the dispatcher must record it as NOT_SENT or LOCAL_ERROR.
func (b *Backend) TrySubmit(r probe.Request) error {
	if err := r.Validate(); err != nil {
		return err
	}
	if r.Port != 0 || r.PayloadSize < 24 || r.PayloadSize > 1400 {
		return errors.New("ICMP requires port zero and payload size in 24..1400")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return probe.ErrClosed
	}
	select {
	case b.slots <- struct{}{}:
	default:
		return probe.ErrFull
	}
	b.requests <- queued{request: r, at: time.Now()}
	b.signal()
	return nil
}

func (b *Backend) Receive(ctx context.Context) (model.Result, error) {
	select {
	case r, ok := <-b.results:
		if !ok {
			return model.Result{}, probe.ErrClosed
		}
		<-b.slots
		return r, nil
	case <-ctx.Done():
		return model.Result{}, ctx.Err()
	}
}

// Close is concurrent-safe and does not require a running result consumer.
func (b *Backend) Close() error {
	b.mu.Lock()
	if !b.closed {
		b.closed = true
		close(b.stop)
		b.signal()
	}
	b.mu.Unlock()
	<-b.done
	return b.terminal
}

// The fallback one-second epoll timeout bounds observation even if a wake write
// is interrupted. EAGAIN simply means the pipe already contains a wake notification.
func (b *Backend) signal() {
	for {
		_, err := syscall.Write(b.wake[1], []byte{1})
		if err == syscall.EINTR {
			continue
		}
		if err != nil && err != syscall.EAGAIN {
			b.terminal = errors.Join(b.terminal, err)
		}
		return
	}
}

func (b *Backend) run() {
	var loopErr error
	defer func() {
		b.mu.Lock()
		b.closed = true
		b.mu.Unlock()
		status := model.Cancelled
		if loopErr != nil {
			status = model.LocalError
		}
		for _, p := range b.active {
			b.finish(p, status, time.Now())
		}
		for {
			select {
			case q := <-b.requests:
				b.results <- unsent(q, status)
			default:
				goto drained
			}
		}
	drained:
		b.mu.Lock()
		b.terminal = errors.Join(b.terminal, loopErr, b.closeFDs())
		b.mu.Unlock()
		close(b.results)
		close(b.done)
	}()
	var events [8]syscall.EpollEvent
	var wakeBuf [256]byte
	var sendBuf [1408]byte
	for {
		select {
		case <-b.stop:
			return
		default:
		}
		for i := 0; i < 128; i++ {
			select {
			case q := <-b.requests:
				select {
				case <-b.stop:
					b.results <- unsent(q, model.Cancelled)
					return
				default:
				}
				b.send(q, sendBuf[:])
			default:
				goto commandsDone
			}
		}
	commandsDone:
		now := time.Now()
		for len(b.deadlines) > 0 && !now.Before(b.deadlines[0].deadline) {
			b.finish(b.deadlines[0], model.Timeout, now)
		}
		wait := 1000
		if len(b.requests) > 0 {
			wait = 0
		} else if len(b.deadlines) > 0 {
			ms := (time.Until(b.deadlines[0].deadline) + time.Millisecond - 1) / time.Millisecond
			if ms < 0 {
				ms = 0
			}
			if ms < time.Duration(wait) {
				wait = int(ms)
			}
		}
		n, err := syscall.EpollWait(b.epoll, events[:], wait)
		if err == syscall.EINTR {
			continue
		}
		if err != nil {
			loopErr = err
			return
		}
		select {
		case <-b.stop:
			return
		default:
		}
		for _, e := range events[:n] {
			fd := int(e.Fd)
			if fd == b.wake[0] {
				for {
					n, err := syscall.Read(fd, wakeBuf[:])
					if err == syscall.EINTR {
						continue
					}
					if err == syscall.EAGAIN {
						break
					}
					if err != nil {
						loopErr = err
						return
					}
					if n == 0 {
						loopErr = io.ErrUnexpectedEOF
						return
					}
				}
			} else if s := b.sockets[fd]; s != nil {
				if err = b.readSocket(s, true); err != nil {
					loopErr = err
					return
				}
				if err = b.readSocket(s, false); err != nil {
					loopErr = err
					return
				}
			}
		}
	}
}
func unsent(q queued, status model.Status) model.Result {
	return model.Result{Task: q.request.Task, IP: q.request.IP.Unmap(), Status: status, ScheduleDelay: q.request.ScheduleDelay + time.Since(q.at)}
}
func (b *Backend) send(q queued, buffer []byte) {
	r := q.request
	ip := r.IP.Unmap()
	s := b.v6
	var address syscall.Sockaddr = &syscall.SockaddrInet6{Addr: ip.As16()}
	if ip.Is4() {
		s = b.v4
		address = &syscall.SockaddrInet4{Addr: ip.As4()}
	}
	if s == nil || b.serial == math.MaxUint64 {
		b.results <- unsent(q, model.LocalError)
		return
	}
	// Clear queued asynchronous errors before sharing this socket with a new
	// destination. A concurrent error can still fail sendto; that operation is
	// unsent/local, never incorrectly charged as a network failure of the new IP.
	if err := b.readSocket(s, true); err != nil {
		b.results <- unsent(q, model.LocalError)
		return
	}
	if _, err := syscall.GetsockoptInt(s.fd, syscall.SOL_SOCKET, syscall.SO_ERROR); err != nil {
		b.results <- unsent(q, model.LocalError)
		return
	}
	b.serial++
	packet := buffer[:8+r.PayloadSize]
	echoPacket(packet, s.ipv4, s.id, b.serial, b.nonce)
	start := time.Now()
	if err := syscall.Sendto(s.fd, packet, 0, address); err != nil {
		b.results <- unsent(q, model.LocalError)
		return
	}
	p := &pending{serial: b.serial, socket: s, size: r.PayloadSize, start: start, deadline: start.Add(r.Timeout), index: -1, result: model.Result{Task: r.Task, IP: ip, Sent: true, SentAt: start.UTC(), ScheduleDelay: r.ScheduleDelay + start.Sub(q.at)}}
	b.active[p.serial] = p
	heap.Push(&b.deadlines, p)
}
func (b *Backend) finish(p *pending, status model.Status, now time.Time) {
	heap.Remove(&b.deadlines, p.index)
	delete(b.active, p.serial)
	p.result.Status = status
	if status == model.OK {
		p.result.RTT = now.Sub(p.start)
	}
	b.results <- p.result
}
func addressOf(sa syscall.Sockaddr) netip.Addr {
	switch a := sa.(type) {
	case *syscall.SockaddrInet4:
		return netip.AddrFrom4(a.Addr)
	case *syscall.SockaddrInet6:
		if a.ZoneId == 0 {
			return netip.AddrFrom16(a.Addr).Unmap()
		}
	}
	return netip.Addr{}
}
func (b *Backend) readSocket(s *packetSocket, errorQueue bool) error {
	var packet [4096]byte
	var control [512]byte
	flags := syscall.MSG_DONTWAIT
	if errorQueue {
		flags |= syscall.MSG_ERRQUEUE
	}
	for i := 0; i < 128; i++ {
		n, oobn, recvFlags, sa, err := syscall.Recvmsg(s.fd, packet[:], control[:], flags)
		if err == syscall.EAGAIN {
			return nil
		}
		if err == syscall.EINTR {
			continue
		}
		if err != nil {
			// Error-queue reports can also surface as a normal recv error. They have no
			// identity here; leave their authenticated handling to MSG_ERRQUEUE.
			if err == syscall.EHOSTUNREACH || err == syscall.ENETUNREACH || err == syscall.ECONNREFUSED || err == syscall.EMSGSIZE || err == syscall.EPROTO {
				return nil
			}
			return err
		}
		if recvFlags&(syscall.MSG_TRUNC|syscall.MSG_CTRUNC) != 0 {
			b.ignored.Add(1)
			continue
		}
		data := packet[:n]
		addr := addressOf(sa)
		status := model.OK
		if errorQueue {
			var ok bool
			status, ok = extendedError(control[:oobn], s.ipv4)
			if !ok {
				b.ignored.Add(1)
				continue
			}
			// Raw IPv4 error queues may include the quoted IP header; ping queues do not.
			if s.ipv4 && len(data) > 0 && data[0]>>4 == 4 {
				data = stripIPv4(data)
			}
		} else if b.raw && s.ipv4 {
			data = stripIPv4(data)
		}
		b.match(s, data, addr, !errorQueue, status, time.Now())
	}
	return nil
}
func (b *Backend) match(s *packetSocket, data []byte, addr netip.Addr, reply bool, status model.Status, now time.Time) {
	serial, ok := identity(data, s.ipv4, reply, s.id, b.nonce)
	if reply && s.ipv4 && checksum(data) != 0 {
		ok = false
	}
	p := b.active[serial]
	if !ok || p == nil || p.socket != s || !sameAddress(p.result.IP, addr) || len(data) > 8+p.size || (reply && len(data) != 8+p.size) {
		b.ignored.Add(1)
		return
	}
	if !now.Before(p.deadline) {
		b.finish(p, model.Timeout, now)
		b.ignored.Add(1)
		return
	}
	b.finish(p, status, now)
}
func extendedError(control []byte, ipv4 bool) (model.Status, bool) {
	messages, err := syscall.ParseSocketControlMessage(control)
	if err != nil {
		return 0, false
	}
	for _, m := range messages {
		if (ipv4 && (m.Header.Level != syscall.IPPROTO_IP || m.Header.Type != syscall.IP_RECVERR)) || (!ipv4 && (m.Header.Level != syscall.IPPROTO_IPV6 || m.Header.Type != syscall.IPV6_RECVERR)) {
			continue
		}
		if len(m.Data) < 16 {
			return 0, false
		}
		// Linux sock_extended_err: errno u32, origin/type/code/pad u8, info/data u32.
		origin, kind := m.Data[4], m.Data[5]
		if origin == 1 {
			return model.LocalError, true
		}
		if ipv4 && origin == 2 && (kind == 3 || kind == 11) {
			return model.Unreachable, true
		}
		if !ipv4 && origin == 3 && (kind == 1 || kind == 2 || kind == 3) {
			return model.Unreachable, true
		}
	}
	return 0, false
}
