// Package tcp implements bounded TCP connect probes on Linux using one epoll loop.
package tcp

import (
	"container/heap"
	"context"
	"errors"
	"io"
	"sync"
	"syscall"
	"time"

	"netprobe/internal/model"
	"netprobe/internal/probe"
)

type queued struct {
	request probe.Request
	at      time.Time
}
type connection struct {
	fd       int
	start    time.Time
	deadline time.Time
	result   model.Result
	index    int
}
type deadlines []*connection

func (h deadlines) Len() int           { return len(h) }
func (h deadlines) Less(i, j int) bool { return h[i].deadline.Before(h[j].deadline) }
func (h deadlines) Swap(i, j int)      { h[i], h[j] = h[j], h[i]; h[i].index = i; h[j].index = j }
func (h *deadlines) Push(x any)        { c := x.(*connection); c.index = len(*h); *h = append(*h, c) }
func (h *deadlines) Pop() any {
	old := *h
	c := old[len(old)-1]
	old[len(old)-1] = nil
	*h = old[:len(old)-1]
	c.index = -1
	return c
}

// Backend reserves capacity until a result is consumed, so even a stalled
// collector cannot grow sockets, request queues or result buffers without bound.
// Call Receive to release capacity; Close cancels and retains all accepted work.
type Backend struct {
	mu        sync.Mutex
	closed    bool
	terminal  error
	epoll     int
	wake      [2]int
	requests  chan queued
	results   chan model.Result
	slots     chan struct{}
	stop      chan struct{}
	done      chan struct{}
	active    map[int]*connection
	deadlines deadlines
}

func New(maxOutstanding int) (*Backend, error) {
	if maxOutstanding < 1 || maxOutstanding > 65535 {
		return nil, errors.New("TCP capacity must be in 1..65535")
	}
	ep, err := syscall.EpollCreate1(syscall.EPOLL_CLOEXEC)
	if err != nil {
		return nil, err
	}
	b := &Backend{epoll: ep, requests: make(chan queued, maxOutstanding), results: make(chan model.Result, maxOutstanding), slots: make(chan struct{}, maxOutstanding), stop: make(chan struct{}), done: make(chan struct{}), active: make(map[int]*connection)}
	if err = syscall.Pipe2(b.wake[:], syscall.O_NONBLOCK|syscall.O_CLOEXEC); err != nil {
		return nil, errors.Join(err, syscall.Close(ep))
	}
	if err = syscall.EpollCtl(ep, syscall.EPOLL_CTL_ADD, b.wake[0], &syscall.EpollEvent{Events: syscall.EPOLLIN, Fd: int32(b.wake[0])}); err != nil {
		return nil, errors.Join(err, syscall.Close(ep), syscall.Close(b.wake[0]), syscall.Close(b.wake[1]))
	}
	go b.run()
	return b, nil
}

// TrySubmit never waits for network I/O or result consumption. A rejected request
// produces no result; the dispatcher must record it as NOT_SENT or LOCAL_ERROR.
func (b *Backend) TrySubmit(r probe.Request) error {
	if err := r.Validate(); err != nil {
		return err
	}
	if r.Port == 0 || r.PayloadSize != 0 {
		return errors.New("TCP requires a nonzero port and no payload")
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
		for _, c := range b.active {
			b.finish(c, status)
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
		b.terminal = errors.Join(b.terminal, loopErr, syscall.Close(b.epoll), syscall.Close(b.wake[0]), syscall.Close(b.wake[1]))
		b.mu.Unlock()
		close(b.results)
		close(b.done)
	}()
	events := make([]syscall.EpollEvent, 128)
	var wakeBuf [256]byte
	for {
		select {
		case <-b.stop:
			return
		default:
		}
		// Bound command work per iteration so a busy submitter cannot starve deadlines.
		for i := 0; i < 128; i++ {
			select {
			case q := <-b.requests:
				select {
				case <-b.stop:
					b.results <- unsent(q, model.Cancelled)
					return
				default:
				}
				b.start(q)
			default:
				goto commandsDone
			}
		}
	commandsDone:
		now := time.Now()
		for len(b.deadlines) > 0 && !now.Before(b.deadlines[0].deadline) {
			b.finish(b.deadlines[0], model.Timeout)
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
		n, err := syscall.EpollWait(b.epoll, events, wait)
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
				continue
			}
			c := b.active[fd]
			if c == nil {
				continue
			}
			// Deadline wins over a completion first observed after the timeout. Once
			// removed, late readiness cannot produce another result.
			if !time.Now().Before(c.deadline) {
				b.finish(c, model.Timeout)
				continue
			}
			errno, err := syscall.GetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_ERROR)
			if err != nil {
				b.finish(c, model.LocalError)
			} else {
				b.finish(c, classify(syscall.Errno(errno)))
			}
		}
	}
}
func unsent(q queued, status model.Status) model.Result {
	return model.Result{Task: q.request.Task, IP: q.request.IP, Status: status, ScheduleDelay: q.request.ScheduleDelay + time.Since(q.at)}
}
func (b *Backend) start(q queued) {
	r := q.request
	family := syscall.AF_INET6
	var address syscall.Sockaddr
	ip := r.IP.Unmap()
	if ip.Is4() {
		family = syscall.AF_INET
		address = &syscall.SockaddrInet4{Port: int(r.Port), Addr: ip.As4()}
	} else {
		address = &syscall.SockaddrInet6{Port: int(r.Port), Addr: ip.As16()}
	}
	fd, err := syscall.Socket(family, syscall.SOCK_STREAM|syscall.SOCK_NONBLOCK|syscall.SOCK_CLOEXEC, syscall.IPPROTO_TCP)
	if err != nil {
		b.results <- unsent(q, model.LocalError)
		return
	}
	start := time.Now()
	c := &connection{fd: fd, start: start, deadline: start.Add(r.Timeout), index: -1, result: model.Result{Task: r.Task, IP: ip, ScheduleDelay: r.ScheduleDelay + start.Sub(q.at)}}
	err = syscall.Connect(fd, address)
	if err == nil || err == syscall.EINPROGRESS || err == syscall.ECONNREFUSED || err == syscall.ETIMEDOUT {
		c.result.Sent = true
		c.result.SentAt = start.UTC()
	}
	if c.result.Sent && !time.Now().Before(c.deadline) {
		b.finish(c, model.Timeout)
		return
	}
	if err != syscall.EINPROGRESS {
		b.finish(c, classify(err))
		return
	}
	if err = syscall.EpollCtl(b.epoll, syscall.EPOLL_CTL_ADD, fd, &syscall.EpollEvent{Events: syscall.EPOLLOUT | syscall.EPOLLERR | syscall.EPOLLHUP, Fd: int32(fd)}); err != nil {
		b.finish(c, model.LocalError)
		return
	}
	b.active[fd] = c
	heap.Push(&b.deadlines, c)
}
func (b *Backend) finish(c *connection, status model.Status) {
	if c.index >= 0 {
		heap.Remove(&b.deadlines, c.index)
		delete(b.active, c.fd)
	}
	c.result.Status = status
	if status == model.OK {
		c.result.RTT = time.Since(c.start)
	}
	// Closing removes the descriptor from epoll. No application data is written.
	if err := syscall.Close(c.fd); err != nil {
		c.result.Status = model.LocalError
		c.result.RTT = 0
	}
	b.results <- c.result
}
func classify(err error) model.Status {
	switch err {
	case nil, syscall.Errno(0):
		return model.OK
	case syscall.ETIMEDOUT:
		return model.Timeout
	case syscall.ECONNREFUSED:
		return model.Refused
	case syscall.ENETUNREACH, syscall.EHOSTUNREACH, syscall.ENETDOWN:
		return model.Unreachable
	default:
		return model.LocalError
	}
}
