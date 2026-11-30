package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"netprobe/internal/config"
	"netprobe/internal/model"
)

func configuration(t *testing.T, port int) *config.Config {
	t.Helper()
	text := fmt.Sprintf(`node:
  id: test-engine
clickhouse:
  addresses: [localhost:9000]
probe_defaults:
  interval: 20ms
  timeout: 100ms
  window: 100ms
runtime:
  max_inflight: 4
  tcp_max_inflight: 4
  max_buffered_samples: 64
  shutdown_timeout: 2s
  dns_refresh: 1s
targets:
  - id: continuous
    host: 127.0.0.1
    protocol: tcp
    port: %d
  - id: burst
    host: 127.0.0.1
    protocol: tcp
    port: %d
    mode: burst
    interval: 200ms
    count: 3
    packet_interval: 20ms
    timeout: 50ms
`, port, port)
	c, err := config.Parse(strings.NewReader(text), nil)
	if err != nil {
		t.Fatal(err)
	}
	return c
}
func listener(t *testing.T) net.Listener {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				done <- err
				return
			}
			if err := conn.Close(); err != nil {
				done <- err
				return
			}
		}
	}()
	t.Cleanup(func() {
		l.Close()
		if err := <-done; !errors.Is(err, net.ErrClosed) {
			t.Error(err)
		}
	})
	return l
}

type outcome struct {
	stats Stats
	err   error
}

func startEngine(t *testing.T, c *config.Config, out chan model.Record, logs io.Writer) (context.CancelFunc, <-chan outcome) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan outcome, 1)
	go func() {
		stats, err := Run(ctx, c, channelOutput(out), slog.New(slog.NewJSONHandler(logs, nil)))
		done <- outcome{stats, err}
	}()
	t.Cleanup(cancel)
	return cancel, done
}
func finish(t *testing.T, cancel context.CancelFunc, done <-chan outcome) Stats {
	t.Helper()
	cancel()
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatal(r.err)
		}
		return r.stats
	case <-time.After(5 * time.Second):
		t.Fatal("engine did not stop")
		return Stats{}
	}
}
func TestTCPBothModesAndShutdown(t *testing.T) {
	l := listener(t)
	c := configuration(t, l.Addr().(*net.TCPAddr).Port)
	out := make(chan model.Record, 64)
	cancel, done := startEngine(t, c, out, io.Discard)
	var records []model.Record
	modes := map[string]bool{}
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	for len(modes) < 2 {
		select {
		case r := <-out:
			records = append(records, r)
			if r.Window != nil {
				modes[r.Window.Mode] = true
			}
		case <-timer.C:
			t.Fatal("no windows from both modes")
		}
	}
	stats := finish(t, cancel, done)
	for len(out) > 0 {
		records = append(records, <-out)
	}
	var observed uint64
	ids := map[uint64]bool{}
	for _, record := range records {
		_, _, n, err := record.Bounds()
		if err != nil {
			t.Fatal(err)
		}
		observed += n
		if w := record.Window; w != nil {
			if ids[w.ID] {
				t.Fatal("duplicate window")
			}
			ids[w.ID] = true
			for _, r := range w.Results {
				if err := r.Validate(); err != nil {
					t.Fatal(err)
				}
				if r.Status != model.OK && r.Status != model.Cancelled && r.Status != model.NotSent {
					t.Fatalf("unexpected loopback state: %+v", r)
				}
			}
		}
	}
	if stats.Counts.OK == 0 || stats.Submitted == 0 || stats.Counts.Planned != observed || stats.DroppedRecords != 0 || stats.MaxInflight > 4 || stats.MaxBufferedSamples > 64 {
		t.Fatalf("data accounting: %+v, observed=%d", stats, observed)
	}
}
func TestBlockedOutputDoesNotBlockProbing(t *testing.T) {
	l := listener(t)
	c := configuration(t, l.Addr().(*net.TCPAddr).Port)
	out := make(chan model.Record, 1)
	var logs bytes.Buffer
	cancel, done := startEngine(t, c, out, &logs)
	// Deliberately never consume output. Several real windows must be produced.
	timer := time.NewTimer(350 * time.Millisecond)
	defer timer.Stop()
	select {
	case r := <-done:
		t.Fatalf("engine stopped on output congestion: %+v", r)
	case <-timer.C:
	}
	stats := finish(t, cancel, done)
	if stats.Submitted < 4 || stats.DroppedRecords == 0 || stats.DroppedSlots == 0 || stats.Records != 1 || len(out) != 1 {
		t.Fatalf("backpressure stalled scheduling: %+v", stats)
	}
	retained := <-out
	_, _, slots, err := retained.Bounds()
	if err != nil {
		t.Fatal(err)
	}
	if slots+stats.DroppedSlots != stats.Counts.Planned {
		t.Fatal("loss accounting mismatch", slots, stats)
	}
	if !strings.Contains(logs.String(), "output_queue_full") || !strings.Contains(logs.String(), "first_planned") || !strings.Contains(logs.String(), "last_planned") {
		t.Fatal("missing loss diagnostics")
	}
}
func TestCollectorExhaustionBecomesNotSent(t *testing.T) {
	l := listener(t)
	c := configuration(t, l.Addr().(*net.TCPAddr).Port)
	c.Runtime.MaxInflight = 1
	c.Runtime.TCPMaxInflight = 1
	c.Runtime.MaxBufferedSamples = 1
	out := make(chan model.Record, 64)
	cancel, done := startEngine(t, c, out, io.Discard)
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	for {
		select {
		case r := <-out:
			if r.Gap != nil {
				stats := finish(t, cancel, done)
				if stats.Counts.NotSent == 0 || stats.MaxBufferedSamples != 1 || stats.MaxInflight > 1 {
					t.Fatal(stats)
				}
				return
			}
		case <-deadline.C:
			t.Fatal("no bounded collector gap")
		}
	}
}
func TestInvalidOutputAndStartupFailure(t *testing.T) {
	c := configuration(t, 80)
	if _, err := Run(context.Background(), c, nil, nil); err == nil {
		t.Fatal("nil output accepted")
	}
	c.Targets[0].Protocol = "unsupported"
	if _, err := Run(context.Background(), c, channelOutput(make(chan model.Record, 1)), nil); err == nil {
		t.Fatal("unsupported protocol accepted")
	}
}
func TestICMPAndTCPTogether(t *testing.T) {
	if os.Getenv("NETPROBE_ENGINE_ICMP") != "1" {
		t.Skip("requires isolated ICMP-enabled container")
	}
	l := listener(t)
	c := configuration(t, l.Addr().(*net.TCPAddr).Port)
	c.Targets = append(c.Targets, config.Target{ID: "icmp4", Host: "127.0.0.1", Protocol: "icmp", Options: c.Defaults}, config.Target{ID: "icmp6", Host: "::1", Protocol: "icmp", Options: c.Defaults})
	out := make(chan model.Record, 128)
	cancel, done := startEngine(t, c, out, io.Discard)
	protocols := map[string]bool{}
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	for len(protocols) < 3 {
		select {
		case r := <-out:
			if r.Window != nil {
				for _, v := range r.Window.Results {
					if v.Status == model.OK {
						key := r.Window.Protocol
						if key == "icmp" {
							key = v.IP.String()
						}
						protocols[key] = true
					}
				}
			}
		case r := <-done:
			t.Fatalf("mixed engine stopped: %v", r.err)
		case <-timer.C:
			t.Fatal("missing protocol results", protocols)
		}
	}
	stats := finish(t, cancel, done)
	if stats.MaxInflight > c.Runtime.MaxInflight {
		t.Fatal("cross-protocol limit exceeded", stats)
	}
}

func TestActiveCancellationAndTargetIsolation(t *testing.T) {
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(fd)
	if err = syscall.Bind(fd, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		t.Fatal(err)
	}
	if err = syscall.Listen(fd, 1); err != nil {
		t.Fatal(err)
	}
	address, err := syscall.Getsockname(fd)
	if err != nil {
		t.Fatal(err)
	}
	port := address.(*syscall.SockaddrInet4).Port
	filled := false
	for i := 0; i < 8; i++ {
		conn, err := net.DialTimeout("tcp4", fmt.Sprintf("127.0.0.1:%d", port), 30*time.Millisecond)
		if err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				filled = true
				break
			}
			t.Fatal(err)
		}
		defer conn.Close()
	}
	if !filled {
		t.Fatal("could not fill local listen backlog")
	}
	l := listener(t)
	c := configuration(t, l.Addr().(*net.TCPAddr).Port)
	c.Runtime.MaxInflight = 16
	c.Runtime.TCPMaxInflight = 16
	c.Targets[0].Port = uint16(port)
	c.Targets[0].Timeout = 2 * time.Second
	c.Targets[1].ID = "fast"
	c.Targets[1].Mode = "continuous"
	c.Targets[1].Interval = 20 * time.Millisecond
	out := make(chan model.Record, 64)
	cancel, done := startEngine(t, c, out, io.Discard)
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	for {
		select {
		case record := <-out:
			if record.Window != nil && record.Window.Target == "fast" {
				stats := finish(t, cancel, done)
				if stats.Counts.Cancelled == 0 || stats.Counts.OK == 0 {
					t.Fatalf("did not cancel pending connects while fast target worked: %+v", stats)
				}
				sawSentCancellation := false
				for len(out) > 0 {
					record := <-out
					if record.Window != nil {
						for _, r := range record.Window.Results {
							if r.Status == model.Cancelled && r.Sent {
								sawSentCancellation = true
							}
						}
					}
				}
				if !sawSentCancellation {
					t.Fatal("lost sent cancellation result")
				}
				return
			}
		case <-deadline.C:
			t.Fatal("slow target blocked fast target")
		}
	}
}

func channelOutput(out chan<- model.Record) func(model.Record) bool {
	return func(r model.Record) bool {
		select {
		case out <- r:
			return true
		default:
			return false
		}
	}
}
