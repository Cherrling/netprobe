package app

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"netprobe/internal/config"
)

func TestAlignedWindowsUseBoundedInboxWithoutLoss(t *testing.T) {
	target, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			c, e := target.Accept()
			if e != nil {
				return
			}
			c.Close()
		}
	}()
	defer func() { target.Close(); <-done }()
	closed, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadAddress := closed.Addr().String()
	closed.Close()
	text := fmt.Sprintf(`node:
  id: aligned
clickhouse:
  addresses: [%q]
  username: test
  database: test
  connect_timeout: 50ms
writer:
  batch_size: 1000
  buffer_batches: 2
  flush_interval: 20ms
  write_timeout: 50ms
spool:
  directory: %s
  max_size: 4MiB
  segment_size: 64KiB
runtime:
  max_inflight: 128
  tcp_max_inflight: 128
  max_buffered_samples: 4096
  shutdown_timeout: 2s
probe_defaults:
  interval: 20ms
  window: 100ms
  timeout: 50ms
targets:
  - id: first
    host: 127.0.0.1
    protocol: tcp
    port: %d
`, deadAddress, filepath.Join(t.TempDir(), "queue"), target.Addr().(*net.TCPAddr).Port)
	cfg, err := config.Parse(strings.NewReader(text), os.LookupEnv)
	if err != nil {
		t.Fatal(err)
	}
	base := cfg.Targets[0]
	for i := 1; i < 64; i++ {
		next := base
		next.ID = fmt.Sprintf("target-%d", i)
		cfg.Targets = append(cfg.Targets, next)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 350*time.Millisecond)
	defer cancel()
	stats, err := Run(ctx, cfg, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	if stats.Engine.Counts.Planned < 64 || stats.Engine.DroppedSlots != 0 || stats.Storage.DroppedSlots != 0 || stats.UnconsumedSlots != 0 || stats.Storage.EncodedSlots != stats.Engine.Counts.Planned || stats.Storage.RetainedBatches == 0 {
		t.Fatalf("aligned windows lost or miscounted: %+v", stats)
	}
	t.Logf("64 aligned targets: planned=%d persisted_slots=%d retained_batches=%d", stats.Engine.Counts.Planned, stats.Storage.EncodedSlots, stats.Storage.RetainedBatches)
}
