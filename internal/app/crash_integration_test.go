package app

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"netprobe/internal/spool"
	native "netprobe/internal/storage/clickhouse"
)

// Run separately from concurrent database tests. The harness supplies only its
// own disposable container, backed by local disk so stop/start retains tables.
func TestProcessCrashAndDatabaseRestart(t *testing.T) {
	container := os.Getenv("NETPROBE_CH_CONTAINER")
	address, binary := os.Getenv("NETPROBE_CH_ADDR"), os.Getenv("NETPROBE_BIN")
	if container == "" || address == "" || binary == "" {
		t.Skip("requires isolated container restart stage in scripts/test-clickhouse.sh")
	}
	if !strings.HasPrefix(container, "netprobe-native-") {
		t.Fatal("refusing non-harness container")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	docker := func(args ...string) {
		t.Helper()
		commandCtx, stop := context.WithTimeout(ctx, 20*time.Second)
		defer stop()
		if output, err := exec.CommandContext(commandCtx, "docker", args...).CombinedOutput(); err != nil {
			t.Fatalf("docker %v: %v %s", args, err, output)
		}
	}
	admin, err := ch.Open(&ch.Options{Addr: []string{address}, Auth: ch.Auth{Database: "default", Username: "test", Password: "local-test-only"}, DialTimeout: time.Second, ReadTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	ready := func() {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for {
			ping, stop := context.WithTimeout(ctx, time.Second)
			err := admin.Ping(ping)
			stop()
			if err == nil {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("database did not restart: %v", err)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	database := fmt.Sprintf("netprobe_crash_%d", time.Now().UnixNano())
	if err = admin.Exec(ctx, "CREATE DATABASE "+database); err != nil {
		t.Fatal(err)
	}
	// The script always removes its own container, including failures while stopped.
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), time.Second)
		defer stop()
		_ = admin.Exec(cleanup, "DROP DATABASE "+database+" SYNC")
	}()
	ddl, err := native.MigrationSQL(database)
	if err != nil {
		t.Fatal(err)
	}
	if err = admin.Exec(ctx, ddl); err != nil {
		t.Fatal(err)
	}
	target, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	targetDone := make(chan struct{})
	go func() {
		defer close(targetDone)
		for {
			c, err := target.Accept()
			if err != nil {
				return
			}
			c.Close()
		}
	}()
	defer func() { target.Close(); <-targetDone }()
	dir := t.TempDir()
	queueDir := filepath.Join(dir, "spool")
	path := filepath.Join(dir, "config.yaml")
	yaml := fmt.Sprintf(`node:
  id: crash-test
clickhouse:
  addresses: [%q]
  database: %s
  username: test
  password: local-test-only
  connect_timeout: 100ms
writer:
  batch_size: 1
  flush_interval: 20ms
  write_timeout: 2s
spool:
  directory: %s
  max_size: 4MiB
  segment_size: 64KiB
runtime:
  max_inflight: 16
  tcp_max_inflight: 16
  max_buffered_samples: 128
  shutdown_timeout: 5s
targets:
  - id: tcp
    host: 127.0.0.1
    protocol: tcp
    port: %d
    interval: 20ms
    window: 100ms
    timeout: 50ms
`, address, database, queueDir, target.Addr().(*net.TCPAddr).Port)
	if err = os.WriteFile(path, []byte(yaml), 0600); err != nil {
		t.Fatal(err)
	}
	docker("stop", "--time", "10", container)
	crashed := startProcess(t, binary, path)
	eventually(t, func() bool { return segmentCount(queueDir) >= 5 })
	if err = crashed.cmd.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	select {
	case <-crashed.done:
	case <-ctx.Done():
		t.Fatal("SIGKILL did not terminate CLI")
	}
	if crashed.err == nil {
		t.Fatal("crashed process unexpectedly exited normally")
	}
	queue, recovery, err := spool.Open(spool.Options{Directory: queueDir, MaxBytes: 4 << 20, SegmentBytes: 64 << 10, OverflowPolicy: "drop_oldest"})
	if err != nil {
		t.Fatal(err)
	}
	var durableSlots, durableBatches uint64
	err = queue.CheckPayloads(func(batch spool.Batch) error { durableSlots += batch.Slots; durableBatches++; return nil })
	closeErr := queue.Close()
	if err != nil || closeErr != nil || durableSlots == 0 {
		t.Fatalf("recover durable batches: %v %v slots=%d", err, closeErr, durableSlots)
	}
	docker("start", container)
	ready()
	// The original database/table must survive the actual container restart.
	count := func() uint64 {
		t.Helper()
		var n uint64
		if err := admin.QueryRow(ctx, "SELECT sum(length(status))+sum(gap_count) FROM "+database+".events_v1 FINAL").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if count() != 0 {
		t.Fatal("offline process unexpectedly delivered before crash")
	}
	restarted := startProcess(t, binary, path)
	eventually(t, func() bool { return count() > durableSlots })
	// Also stop the actual server while a healthy probe is running, then verify
	// autonomous recovery by the same CLI process without restarting that process.
	docker("stop", "--time", "10", container)
	before := segmentCount(queueDir)
	eventually(t, func() bool { return segmentCount(queueDir) >= before+3 })
	docker("start", container)
	ready()
	// Recovery may be in the configured exponential backoff (up to 16 s).
	deadline := time.Now().Add(25 * time.Second)
	for segmentCount(queueDir) > 1 {
		select {
		case <-restarted.done:
			t.Fatalf("probe exited before recovery: %v\n%s\n%s", restarted.err, restarted.out.String(), restarted.errOut.String())
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("backlog did not drain within retry bound: %d segments", segmentCount(queueDir))
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err = restarted.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	planned, _ := processCounters(t, restarted)
	actual := count()
	if actual != durableSlots+planned {
		t.Fatalf("database slots=%d, pre-crash durable=%d, restarted planned=%d", actual, durableSlots, planned)
	}
	if segmentCount(queueDir) != 0 {
		t.Fatal("successful recovery left backlog")
	}
	var runs uint64
	if err = admin.QueryRow(ctx, "SELECT uniqExact(run_id) FROM "+database+".events_v1 FINAL").Scan(&runs); err != nil {
		t.Fatal(err)
	}
	if runs != 2 {
		t.Fatalf("expected original and restarted identities, got %d", runs)
	}
	t.Logf("SIGKILL recovered %d batches/%d durable slots; discarded temporary bytes=%d (unknown observation count); two database stop/start cycles; restarted process planned=%d; exact database total=%d; spool empty", durableBatches, durableSlots, recovery.DiscardedTemporaryBytes, planned, actual)
}
