package icmp

import (
	"bytes"
	"container/heap"
	"context"
	"encoding/binary"
	"errors"
	"net/netip"
	"os"
	"sync"
	"syscall"
	"testing"
	"time"

	"netprobe/internal/model"
	"netprobe/internal/probe"
)

func matcher() (*Backend, *packetSocket) {
	s := &packetSocket{ipv4: true, id: 1024}
	return &Backend{nonce: [16]byte{17, 27}, active: make(map[uint64]*pending), results: make(chan model.Result, 8)}, s
}
func addPending(b *Backend, s *packetSocket, serial uint64, now time.Time) *pending {
	p := &pending{serial: serial, socket: s, size: 56, start: now, deadline: now.Add(time.Second), index: -1, result: model.Result{Task: model.Task{Target: int(serial), Planned: now.UTC(), Window: now.UTC()}, Sent: true, SentAt: now.UTC(), IP: netip.MustParseAddr("127.0.0.1")}}
	b.active[serial] = p
	heap.Push(&b.deadlines, p)
	return p
}
func response(b *Backend, s *packetSocket, serial uint64, reply bool) []byte {
	packet := make([]byte, 64)
	echoPacket(packet, s.ipv4, s.id, serial, b.nonce)
	if reply {
		if s.ipv4 {
			packet[0] = 0
		} else {
			packet[0] = 129
		}
		packet[2] = 0
		packet[3] = 0
		if s.ipv4 {
			binary.BigEndian.PutUint16(packet[2:4], checksum(packet))
		}
	}
	return packet
}
func TestOutOfOrderWrapDuplicatesAndLateReplies(t *testing.T) {
	b, s := matcher()
	now := time.Now()
	old := addPending(b, s, 1, now)
	fresh := addPending(b, s, 65537, now)
	// Same sequence and IP, different serials. New response can arrive first.
	b.match(s, response(b, s, fresh.serial, true), fresh.result.IP, true, model.OK, now.Add(3*time.Millisecond))
	r := <-b.results
	if r.Task.Target != 65537 || r.RTT != 3*time.Millisecond {
		t.Fatal(r)
	}
	b.match(s, response(b, s, fresh.serial, true), fresh.result.IP, true, model.OK, now.Add(4*time.Millisecond))
	if len(b.results) != 0 || len(b.active) != 1 {
		t.Fatal("duplicate completed another request")
	}
	b.match(s, response(b, s, old.serial, true), old.result.IP, true, model.OK, now.Add(5*time.Millisecond))
	if r = <-b.results; r.Task.Target != 1 || r.RTT != 5*time.Millisecond {
		t.Fatal(r)
	}
	late := addPending(b, s, 2, now)
	b.match(s, response(b, s, 2, true), late.result.IP, true, model.OK, now.Add(time.Second))
	if r = <-b.results; r.Status != model.Timeout || r.RTT != 0 {
		t.Fatal(r)
	}
	b.match(s, response(b, s, 2, true), late.result.IP, true, model.OK, now.Add(2*time.Second))
	if len(b.results) != 0 || b.Ignored() != 3 {
		t.Fatal("late/duplicate accounting")
	}
}
func TestForeignAndQuotedErrors(t *testing.T) {
	b, s := matcher()
	now := time.Now()
	p := addPending(b, s, 77, now)
	good := response(b, s, 77, true)
	b.match(s, good, netip.MustParseAddr("127.0.0.2"), true, model.OK, now)
	bad := append([]byte{}, good...)
	bad[2]++
	b.match(s, bad, p.result.IP, true, model.OK, now)
	b.match(&packetSocket{ipv4: true, id: s.id}, good, p.result.IP, true, model.OK, now)
	quoted := response(b, s, 77, false)
	b.match(s, quoted[:8], p.result.IP, false, model.Unreachable, now)
	if len(b.results) != 0 || len(b.active) != 1 {
		t.Fatal("untrusted/short data completed request")
	}
	b.match(s, quoted, p.result.IP, false, model.Unreachable, now)
	r := <-b.results
	if r.Status != model.Unreachable || !r.Sent || r.RTT != 0 {
		t.Fatal(r)
	}
	if err := r.Validate(); err != nil {
		t.Fatal(err)
	}
}
func cmsg(t *testing.T, ipv4 bool, origin, kind byte) []byte {
	t.Helper()
	var b bytes.Buffer
	h := syscall.Cmsghdr{Level: syscall.IPPROTO_IPV6, Type: syscall.IPV6_RECVERR}
	if ipv4 {
		h.Level = syscall.IPPROTO_IP
		h.Type = syscall.IP_RECVERR
	}
	h.SetLen(syscall.CmsgLen(16))
	if err := binary.Write(&b, binary.NativeEndian, h); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 16)
	data[4] = origin
	data[5] = kind
	b.Write(data)
	return b.Bytes()
}
func TestExtendedErrors(t *testing.T) {
	for _, tc := range []struct {
		v4           bool
		origin, kind byte
		want         model.Status
		ok           bool
	}{
		{true, 2, 3, model.Unreachable, true}, {false, 3, 1, model.Unreachable, true},
		{false, 3, 2, model.Unreachable, true}, {true, 1, 0, model.LocalError, true},
		{true, 3, 1, 0, false}, {false, 2, 3, 0, false},
	} {
		s, ok := extendedError(cmsg(t, tc.v4, tc.origin, tc.kind), tc.v4)
		if s != tc.want || ok != tc.ok {
			t.Fatal(tc, s, ok)
		}
	}
	if _, ok := extendedError([]byte{0, 1, 2}, true); ok {
		t.Fatal("invalid control message accepted")
	}
}
func backend(t *testing.T, capacity int) *Backend {
	t.Helper()
	mode := os.Getenv("NETPROBE_ICMP_MODE")
	if mode == "" {
		mode = "ping"
	}
	b, err := New(Options{Capacity: capacity, Mode: mode, IPv4: true, IPv6: true})
	if err != nil {
		if os.Getenv("NETPROBE_ICMP_REQUIRED") != "1" && (errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.EACCES) || errors.Is(err, syscall.EAFNOSUPPORT)) {
			t.Skipf("ICMP %s unavailable in this environment: %v", mode, err)
		}
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := b.Close(); err != nil {
			t.Error(err)
		}
	})
	return b
}
func request(ip string) probe.Request {
	now := time.Now().UTC()
	return probe.Request{Task: model.Task{Planned: now, Window: now}, IP: netip.MustParseAddr(ip), Timeout: time.Second, PayloadSize: 56}
}
func receive(t *testing.T, b *Backend) model.Result {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r, err := b.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = r.Validate(); err != nil {
		t.Fatal(err)
	}
	return r
}
func TestLoopbackIPv4IPv6(t *testing.T) {
	if os.Getenv("NETPROBE_ICMP_DROP") == "1" {
		t.Skip("this container deliberately drops IPv4 Echo")
	}
	b := backend(t, 32)
	for _, ip := range []string{"127.0.0.1", "::1", "::ffff:127.0.0.1"} {
		for i := 0; i < 16; i++ {
			q := request(ip)
			q.Task.Sequence = uint64(i)
			if err := b.TrySubmit(q); err != nil {
				t.Fatal(err)
			}
		}
		seen := map[uint64]bool{}
		for i := 0; i < 16; i++ {
			r := receive(t, b)
			if r.Status != model.OK || !r.Sent || r.IP != netip.MustParseAddr(ip).Unmap() || seen[r.Task.Sequence] {
				t.Fatal(r)
			}
			seen[r.Task.Sequence] = true
		}
	}
}
func TestCapacityAndConcurrentClose(t *testing.T) {
	b := backend(t, 1)
	q := request("127.0.0.1")
	if err := b.TrySubmit(q); err != nil {
		t.Fatal(err)
	}
	if err := b.TrySubmit(q); !errors.Is(err, probe.ErrFull) {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := b.Close(); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	r := receive(t, b)
	if r.Status != model.OK && r.Status != model.Cancelled {
		t.Fatal(r)
	}
	if _, err := b.Receive(context.Background()); !errors.Is(err, probe.ErrClosed) {
		t.Fatal(err)
	}
	if err := b.TrySubmit(q); !errors.Is(err, probe.ErrClosed) {
		t.Fatal(err)
	}
}
func TestDroppedEchoTimeoutAndActiveCancellation(t *testing.T) {
	if os.Getenv("NETPROBE_ICMP_DROP") != "1" {
		t.Skip("requires isolated namespace with IPv4 Echo disabled")
	}
	b := backend(t, 2)
	q := request("127.0.0.1")
	q.Timeout = 20 * time.Millisecond
	if err := b.TrySubmit(q); err != nil {
		t.Fatal(err)
	}
	if r := receive(t, b); r.Status != model.Timeout || !r.Sent {
		t.Fatal(r)
	}
	q.Timeout = time.Minute
	q.Task.Target = 1
	if err := b.TrySubmit(q); err != nil {
		t.Fatal(err)
	}
	fast := request("::1")
	fast.Task.Target = 2
	if err := b.TrySubmit(fast); err != nil {
		t.Fatal(err)
	}
	if r := receive(t, b); r.Status != model.OK || r.Task.Target != 2 {
		t.Fatal("blocked target delayed IPv6", r)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if r := receive(t, b); r.Status != model.Cancelled || !r.Sent || r.Task.Target != 1 {
		t.Fatal(r)
	}
}

// Inject real ICMP errors inside a network-disabled container with Echo replies
// disabled. Full quotes must complete the original request; minimal quotes lack
// our nonce and must never be matched on the wrapping sequence alone.
func TestInjectedDestinationUnreachable(t *testing.T) {
	if os.Getenv("NETPROBE_ICMP_INJECT") != "1" {
		t.Skip("requires isolated NET_RAW error-injection container")
	}
	for _, ipv4 := range []bool{true, false} {
		for _, short := range []bool{false, true} {
			family, protocol, ip := syscall.AF_INET6, syscall.IPPROTO_ICMPV6, "::1"
			if ipv4 {
				family, protocol, ip = syscall.AF_INET, syscall.IPPROTO_ICMP, "127.0.0.1"
			}
			fd, err := syscall.Socket(family, syscall.SOCK_RAW|syscall.SOCK_CLOEXEC, protocol)
			if err != nil {
				t.Fatal(err)
			}
			func() {
				defer syscall.Close(fd)
				timeout := syscall.NsecToTimeval((2 * time.Second).Nanoseconds())
				if err := syscall.SetsockoptTimeval(fd, syscall.SOL_SOCKET, syscall.SO_RCVTIMEO, &timeout); err != nil {
					t.Fatal(err)
				}
				b := backend(t, 1)
				q := request(ip)
				if short {
					q.Timeout = 200 * time.Millisecond
				}
				if err := b.TrySubmit(q); err != nil {
					t.Fatal(err)
				}
				var buf [4096]byte
				var quote []byte
				for {
					n, _, err := syscall.Recvfrom(fd, buf[:], 0)
					if err != nil {
						t.Fatal(err)
					}
					original := buf[:n]
					echo := original
					id := b.v6.id
					if ipv4 {
						echo = stripIPv4(original)
						id = b.v4.id
					}
					if _, ok := identity(echo, ipv4, false, id, b.nonce); !ok {
						continue
					}
					if ipv4 {
						quote = append([]byte{}, original...)
					} else {
						// The raw IPv6 receive API omits the IP header. Both endpoints in this
						// controlled test are ::1 and the original packet has no extensions.
						quote = make([]byte, 40+len(echo))
						quote[0] = 0x60
						quote[6] = 58
						quote[7] = 64
						binary.BigEndian.PutUint16(quote[4:6], uint16(len(echo)))
						quote[23] = 1
						quote[39] = 1
						copy(quote[40:], echo)
					}
					break
				}
				header := 40
				if ipv4 {
					header = int(quote[0]&15) * 4
				}
				if short {
					quote = quote[:header+8]
				}
				errorPacket := make([]byte, 8+len(quote))
				copy(errorPacket[8:], quote)
				var destination syscall.Sockaddr = &syscall.SockaddrInet6{Addr: netip.MustParseAddr("::1").As16()}
				if ipv4 {
					errorPacket[0] = 3
					errorPacket[1] = 1
					binary.BigEndian.PutUint16(errorPacket[2:4], checksum(errorPacket))
					destination = &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}
				} else {
					errorPacket[0] = 1
					errorPacket[1] = 3
				}
				if err := syscall.Sendto(fd, errorPacket, 0, destination); err != nil {
					t.Fatal(err)
				}
				r := receive(t, b)
				want := model.Unreachable
				if short {
					want = model.Timeout
				}
				if r.Status != want || !r.Sent {
					t.Fatalf("IPv4=%v short=%v: got %+v, want %v", ipv4, short, r, want)
				}
				if err := b.Close(); err != nil {
					t.Fatal(err)
				}
			}()
		}
	}
}

func TestInvalidOptionsAndSerialExhaustion(t *testing.T) {
	for _, o := range []Options{
		{}, {Capacity: 1, Mode: "ping"}, {Capacity: 1, Mode: "other", IPv4: true},
		{Capacity: 65536, Mode: "raw", IPv6: true},
	} {
		if _, err := New(o); err == nil {
			t.Fatal("invalid options accepted")
		}
	}
	b, s := matcher()
	b.v4 = s
	b.serial = ^uint64(0)
	b.send(queued{request: request("127.0.0.1"), at: time.Now()}, make([]byte, 1408))
	r := <-b.results
	if r.Status != model.LocalError || r.Sent || len(b.active) != 0 {
		t.Fatal("serial exhaustion reused identity", r)
	}
	if err := r.Validate(); err != nil {
		t.Fatal(err)
	}
}
