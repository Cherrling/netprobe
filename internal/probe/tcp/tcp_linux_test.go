package tcp

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"netprobe/internal/model"
	"netprobe/internal/probe"
)

func request(ip netip.Addr, port uint16) probe.Request {
	now := time.Now()
	return probe.Request{Task: model.Task{Planned: now.UTC(), Window: now.UTC()}, IP: ip, Port: port, Timeout: time.Second}
}
func backend(t *testing.T, capacity int) *Backend {
	t.Helper()
	b, err := New(capacity)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := b.Close(); err != nil {
			t.Error(err)
		}
	})
	return b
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
		t.Fatalf("invalid result %+v: %v", r, err)
	}
	return r
}
func TestConnectIPv4IPv6AndNoApplicationData(t *testing.T) {
	for _, address := range []string{"127.0.0.1:0", "[::1]:0"} {
		t.Run(address, func(t *testing.T) {
			listener, err := net.Listen("tcp", address)
			if err != nil {
				if address == "[::1]:0" {
					t.Skipf("IPv6 loopback unavailable: %v", err)
				}
				t.Fatal(err)
			}
			defer listener.Close()
			accepted := make(chan error, 1)
			go func() {
				conn, err := listener.Accept()
				if err != nil {
					accepted <- err
					return
				}
				defer conn.Close()
				if err = conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
					accepted <- err
					return
				}
				var buf [1]byte
				n, err := conn.Read(buf[:])
				if n != 0 || err != io.EOF {
					accepted <- errors.New("probe sent data or left connection open")
					return
				}
				accepted <- nil
			}()
			addr := listener.Addr().(*net.TCPAddr).AddrPort()
			b := backend(t, 4)
			if err = b.TrySubmit(request(addr.Addr(), addr.Port())); err != nil {
				t.Fatal(err)
			}
			r := receive(t, b)
			if r.Status != model.OK || !r.Sent || r.IP != addr.Addr() {
				t.Fatalf("unexpected result %+v", r)
			}
			if err = <-accepted; err != nil {
				t.Fatal(err)
			}
		})
	}
}

// Keep a port bound without listening, preventing another process from taking
// the port between selecting it and testing connection refusal.
func boundSocket(t *testing.T) (int, uint16) {
	t.Helper()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := syscall.Close(fd); err != nil {
			t.Error(err)
		}
	})
	if err = syscall.Bind(fd, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		t.Fatal(err)
	}
	sa, err := syscall.Getsockname(fd)
	if err != nil {
		t.Fatal(err)
	}
	return fd, uint16(sa.(*syscall.SockaddrInet4).Port)
}
func TestRefusedAndBoundedResults(t *testing.T) {
	_, port := boundSocket(t)
	b := backend(t, 1)
	q := request(netip.MustParseAddr("127.0.0.1"), port)
	if err := b.TrySubmit(q); err != nil {
		t.Fatal(err)
	}
	// Capacity remains reserved even if the network operation already completed.
	if err := b.TrySubmit(q); !errors.Is(err, probe.ErrFull) {
		t.Fatalf("expected capacity limit, got %v", err)
	}
	r := receive(t, b)
	if r.Status != model.Refused || !r.Sent || r.RTT != 0 {
		t.Fatalf("refusal collapsed to loss: %+v", r)
	}
	if err := b.TrySubmit(q); err != nil {
		t.Fatal("consuming result did not release capacity", err)
	}
	receive(t, b)
}

// Fill an unaccepted loopback listen queue. Linux then drops further SYNs rather
// than returning RST, providing a local timeout target without external traffic
// or elevated firewall/network-namespace privileges.
func blackhole(t *testing.T) uint16 {
	t.Helper()
	fd, port := boundSocket(t)
	if err := syscall.Listen(fd, 1); err != nil {
		t.Fatal(err)
	}
	address := net.JoinHostPort("127.0.0.1", strconv.Itoa(int(port)))
	for i := 0; i < 8; i++ {
		c, err := net.DialTimeout("tcp4", address, 30*time.Millisecond)
		if err != nil {
			var n net.Error
			if errors.As(err, &n) && n.Timeout() {
				return port
			}
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
	}
	t.Fatal("could not fill controlled loopback listen queue")
	return 0
}
func TestTimeoutAndCancellation(t *testing.T) {
	port := blackhole(t)
	q := request(netip.MustParseAddr("127.0.0.1"), port)
	q.Timeout = 30 * time.Millisecond
	b := backend(t, 2)
	if err := b.TrySubmit(q); err != nil {
		t.Fatal(err)
	}
	r := receive(t, b)
	if r.Status != model.Timeout || !r.Sent || r.RTT != 0 {
		t.Fatalf("timeout result: %+v", r)
	}
	q.Timeout = time.Minute
	if err := b.TrySubmit(q); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if r = receive(t, b); r.Status != model.Cancelled {
		t.Fatalf("close lost accepted request: %+v", r)
	}
	if _, err := b.Receive(context.Background()); !errors.Is(err, probe.ErrClosed) {
		t.Fatal(err)
	}
	if err := b.TrySubmit(q); !errors.Is(err, probe.ErrClosed) {
		t.Fatal(err)
	}
}
func TestCloseWithoutConsumerAndConcurrentSubmission(t *testing.T) {
	_, port := boundSocket(t)
	b := backend(t, 32)
	q := request(netip.MustParseAddr("127.0.0.1"), port)
	var group sync.WaitGroup
	accepted := make(chan int, 8)
	for i := 0; i < 8; i++ {
		group.Add(1)
		go func() {
			defer group.Done()
			n := 0
			for j := 0; j < 32; j++ {
				err := b.TrySubmit(q)
				if err == nil {
					n++
				} else if !errors.Is(err, probe.ErrFull) && !errors.Is(err, probe.ErrClosed) {
					t.Error(err)
				}
			}
			accepted <- n
		}()
	}
	closed := make(chan error, 1)
	go func() { closed <- b.Close() }()
	group.Wait()
	close(accepted)
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown waited for consumer")
	}
	count := 0
	for n := range accepted {
		count += n
	}
	received := 0
	for {
		r, err := b.Receive(context.Background())
		if errors.Is(err, probe.ErrClosed) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if err = r.Validate(); err != nil {
			t.Fatal(err)
		}
		received++
	}
	if received != count {
		t.Fatalf("accepted %d but recovered %d results", count, received)
	}
}
func TestErrnoAndInvalidRequests(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want model.Status
	}{
		{nil, model.OK}, {syscall.ECONNREFUSED, model.Refused}, {syscall.ETIMEDOUT, model.Timeout},
		{syscall.ENETUNREACH, model.Unreachable}, {syscall.EHOSTUNREACH, model.Unreachable},
		{syscall.EACCES, model.LocalError}, {syscall.EMFILE, model.LocalError},
	} {
		if got := classify(tc.err); got != tc.want {
			t.Fatal(tc.err, got)
		}
	}
	if _, err := New(0); err == nil {
		t.Fatal("zero capacity accepted")
	}
	b := backend(t, 1)
	for _, mutate := range []func(*probe.Request){
		func(q *probe.Request) { q.IP = netip.Addr{} }, func(q *probe.Request) { q.IP = netip.MustParseAddr("::ffff:0.0.0.0") },
		func(q *probe.Request) { q.Port = 0 },
		func(q *probe.Request) { q.PayloadSize = 56 },
		func(q *probe.Request) { q.Timeout = 0 }, func(q *probe.Request) { q.Task.Target = -1 },
	} {
		q := request(netip.MustParseAddr("127.0.0.1"), 80)
		mutate(&q)
		if b.TrySubmit(q) == nil {
			t.Fatal("invalid request accepted")
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := b.Receive(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestSlowTargetDoesNotBlockOthersAndActiveCancellation(t *testing.T) {
	port := blackhole(t)
	_, refusedPort := boundSocket(t)
	b := backend(t, 2)
	slow := request(netip.MustParseAddr("127.0.0.1"), port)
	slow.Timeout = time.Minute
	slow.Task.Target = 1
	fast := request(netip.MustParseAddr("127.0.0.1"), refusedPort)
	fast.Task.Target = 2
	if err := b.TrySubmit(slow); err != nil {
		t.Fatal(err)
	}
	if err := b.TrySubmit(fast); err != nil {
		t.Fatal(err)
	}
	r := receive(t, b)
	if r.Task.Target != 2 || r.Status != model.Refused {
		t.Fatalf("slow target blocked fast target: %+v", r)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	r = receive(t, b)
	if r.Task.Target != 1 || r.Status != model.Cancelled || !r.Sent {
		t.Fatalf("active cancellation: %+v", r)
	}
}

func BenchmarkLoopbackConnect(b *testing.B) {
	for _, size := range []int{1, 64, 1024} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			listener, err := net.Listen("tcp4", "127.0.0.1:0")
			if err != nil {
				b.Fatal(err)
			}
			done := make(chan error, 1)
			go func() {
				for {
					c, err := listener.Accept()
					if err != nil {
						done <- err
						return
					}
					if err = c.Close(); err != nil {
						done <- err
						return
					}
				}
			}()
			pool, err := New(size)
			if err != nil {
				listener.Close()
				<-done
				b.Fatal(err)
			}
			defer func() {
				if err := pool.Close(); err != nil {
					b.Error(err)
				}
				listener.Close()
				if err := <-done; !errors.Is(err, net.ErrClosed) {
					b.Error(err)
				}
			}()
			addr := listener.Addr().(*net.TCPAddr).AddrPort()
			q := request(addr.Addr(), addr.Port())
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				for j := 0; j < size; j++ {
					if err := pool.TrySubmit(q); err != nil {
						b.Fatal(err)
					}
				}
				for j := 0; j < size; j++ {
					r, err := pool.Receive(context.Background())
					if err != nil || r.Status != model.OK {
						b.Fatalf("result %v error %v", r.Status, err)
					}
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(b.N*size)/b.Elapsed().Seconds(), "connects/s")
		})
	}
}
