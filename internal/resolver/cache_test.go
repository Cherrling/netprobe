package resolver

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"
)

func waitAddress(t *testing.T, c *Cache, target int, want netip.Addr) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for {
		got, ok := c.Address(target, time.Now())
		if got == want && ok == want.IsValid() {
			return
		}
		select {
		case _, open := <-c.Updates():
			if !open {
				t.Fatal("cache closed")
			}
		case <-ctx.Done():
			t.Fatalf("address %v != %v", got, want)
		}
	}
}
func TestLiteralAndSharedHosts(t *testing.T) {
	var calls atomic.Int64
	lookup := func(context.Context, string, string) ([]netip.Addr, error) {
		calls.Add(1)
		return []netip.Addr{netip.MustParseAddr("192.0.2.2")}, nil
	}
	c, err := newCache([]string{"127.0.0.1", "::ffff:127.0.0.1", "EXAMPLE.test", "example.test"}, time.Hour, time.Second, 2, lookup)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for _, i := range []int{0, 1} {
		ip, ok := c.Address(i, time.Now().Add(48*time.Hour))
		if !ok || ip.String() != "127.0.0.1" {
			t.Fatal("literal expired", ip)
		}
	}
	want := netip.MustParseAddr("192.0.2.2")
	waitAddress(t, c, 2, want)
	waitAddress(t, c, 3, want)
	if calls.Load() != 1 || c.Stats().Hosts != 1 {
		t.Fatal("repeated hostname lookup", calls.Load(), c.Stats())
	}
	if _, ok := c.Address(2, time.Now().Add(2*time.Hour)); ok {
		t.Fatal("stale answer returned")
	}
	if _, ok := c.Address(-1, time.Now()); ok {
		t.Fatal("invalid index accepted")
	}
}
func TestRefreshFailureAndChange(t *testing.T) {
	type response struct {
		ips []netip.Addr
		err error
	}
	queries := make(chan chan response, 1)
	lookup := func(ctx context.Context, network, host string) ([]netip.Addr, error) {
		responseChannel := make(chan response, 1)
		select {
		case queries <- responseChannel:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		select {
		case r := <-responseChannel:
			return r.ips, r.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	c, err := newCache([]string{"example.test"}, 20*time.Millisecond, time.Second, 1, lookup)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	next := func() chan response {
		t.Helper()
		select {
		case q := <-queries:
			return q
		case <-time.After(3 * time.Second):
			t.Fatal("no refresh")
			return nil
		}
	}
	a, b := netip.MustParseAddr("192.0.2.1"), netip.MustParseAddr("2001:db8::1")
	if _, ok := c.Address(0, time.Now()); ok {
		t.Fatal("unresolved hostname has IP")
	}
	next() <- response{ips: []netip.Addr{a}}
	waitAddress(t, c, 0, a)
	pending := next()
	if ip, ok := c.Address(0, time.Now()); !ok || ip != a {
		t.Fatal("answer lost before bounded refresh grace")
	}
	pending <- response{err: errors.New("temporary failure")}
	waitAddress(t, c, 0, netip.Addr{})
	next() <- response{ips: []netip.Addr{b}}
	waitAddress(t, c, 0, b)
	if c.Stats().Success != 2 || c.Stats().Failure != 1 {
		t.Fatal(c.Stats())
	}
}
func TestWorkerBoundAndClose(t *testing.T) {
	entered := make(chan struct{}, 32)
	var active, max atomic.Int64
	lookup := func(ctx context.Context, _, _ string) ([]netip.Addr, error) {
		n := active.Add(1)
		defer active.Add(-1)
		for {
			m := max.Load()
			if n <= m || max.CompareAndSwap(m, n) {
				break
			}
		}
		entered <- struct{}{}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	c, err := newCache([]string{"a.test", "b.test", "c.test", "d.test", "e.test"}, time.Hour, time.Minute, 2, lookup)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		select {
		case <-entered:
		case <-time.After(3 * time.Second):
			t.Fatal("workers did not start")
		}
	}
	done := make(chan struct{})
	go func() { c.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("close did not cancel lookups")
	}
	c.Close()
	if max.Load() > 2 || active.Load() != 0 {
		t.Fatal("unbounded/live workers", max.Load(), active.Load())
	}
}
func TestSelectionAndInvalidAnswers(t *testing.T) {
	a, b, v6 := netip.MustParseAddr("192.0.2.1"), netip.MustParseAddr("192.0.2.2"), netip.MustParseAddr("2001:db8::1")
	if choose([]netip.Addr{v6, b, a}, netip.Addr{}) != a {
		t.Fatal("unstable initial selection")
	}
	if choose([]netip.Addr{a, v6, b}, b) != b {
		t.Fatal("rotation changed existing IP")
	}
	if choose([]netip.Addr{v6}, b) != v6 {
		t.Fatal("removed IP retained")
	}
	invalid := []netip.Addr{{}, netip.MustParseAddr("::ffff:0.0.0.0"), netip.MustParseAddr("ff02::1"), netip.MustParseAddr("fe80::1%eth0")}
	if choose(invalid, netip.Addr{}).IsValid() {
		t.Fatal("invalid DNS addresses accepted")
	}
	c, err := newCache([]string{"empty.test"}, time.Hour, time.Second, 1, func(context.Context, string, string) ([]netip.Addr, error) { return invalid, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	select {
	case <-c.Updates():
	case <-time.After(3 * time.Second):
		t.Fatal("no resolution result")
	}
	if _, ok := c.Address(0, time.Now()); ok || c.Stats().Failure != 1 {
		t.Fatal("empty usable answer accepted")
	}
}
func TestSettings(t *testing.T) {
	for _, hosts := range [][]string{nil, {""}, {"0.0.0.0"}, {"fe80::1%eth0"}} {
		if c, err := New(hosts, time.Second, time.Second, 1); err == nil {
			c.Close()
			t.Fatal("invalid hosts accepted")
		}
	}
	if c, err := New([]string{"localhost"}, 0, time.Second, 1); err == nil {
		c.Close()
		t.Fatal("invalid refresh accepted")
	}
}

func TestRealDNSRefreshAndFailure(t *testing.T) {
	server, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var phase atomic.Uint32
	phase.Store(1)
	done := make(chan error, 1)
	go func() {
		var buf [512]byte
		for {
			n, addr, err := server.ReadFrom(buf[:])
			if err != nil {
				done <- err
				return
			}
			query := buf[:n]
			if len(query) < 12 || binary.BigEndian.Uint16(query[4:6]) != 1 {
				done <- errors.New("unexpected DNS query")
				return
			}
			end := 12
			for end < len(query) && query[end] != 0 {
				end += int(query[end]) + 1
			}
			end++
			if end+4 > len(query) {
				done <- errors.New("truncated DNS question")
				return
			}
			kind := binary.BigEndian.Uint16(query[end : end+2])
			end += 4
			response := append([]byte{}, query[:end]...)
			flags := uint16(0x8180)
			p := phase.Load()
			if p == 0 {
				flags = 0x8182
			}
			binary.BigEndian.PutUint16(response[2:4], flags)
			clear(response[6:12])
			if kind == 1 && p != 0 {
				binary.BigEndian.PutUint16(response[6:8], 1)
				response = append(response, 0xc0, 0x0c, 0, 1, 0, 1, 0, 0, 0, 0, 0, 4, 192, 0, 2, byte(p))
			}
			if _, err = server.WriteTo(response, addr); err != nil {
				done <- err
				return
			}
		}
	}()
	defer func() {
		server.Close()
		if err := <-done; !errors.Is(err, net.ErrClosed) {
			t.Error(err)
		}
	}()
	r := &net.Resolver{PreferGo: true, StrictErrors: true, Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "udp4", server.LocalAddr().String())
	}}
	c, err := newCache([]string{"change.test."}, 20*time.Millisecond, 300*time.Millisecond, 1, r.LookupNetIP)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	waitAddress(t, c, 0, netip.MustParseAddr("192.0.2.1"))
	phase.Store(0)
	waitAddress(t, c, 0, netip.Addr{})
	phase.Store(2)
	waitAddress(t, c, 0, netip.MustParseAddr("192.0.2.2"))
}
