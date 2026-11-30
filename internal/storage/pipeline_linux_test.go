package storage

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"netprobe/internal/config"
	"netprobe/internal/model"
	"netprobe/internal/spool"
)

func settings(t *testing.T, durable bool) config.Settings {
	t.Helper()
	c, err := config.Parse(bytes.NewBufferString("node:\n  id: test\nclickhouse:\n  addresses: [127.0.0.1:9000]\n  username: test\n  database: test\ntargets:\n  - id: tcp\n    host: 127.0.0.1\n    protocol: tcp\n    port: 443\n"), os.LookupEnv)
	if err != nil {
		t.Fatal(err)
	}
	c.Spool.Enabled = durable
	c.Spool.Directory = filepath.Join(t.TempDir(), "queue")
	c.Spool.MaxSize = 1 << 20
	c.Spool.SegmentSize = 64 << 10
	c.Writer.BatchSize = 1
	c.Writer.BufferBatches = 2
	c.Writer.FlushInterval = config.Duration(20 * time.Millisecond)
	c.Writer.WriteTimeout = config.Duration(100 * time.Millisecond)
	return c.Settings
}
func newPipeline(t *testing.T, c config.Settings, log io.Writer) *Pipeline {
	t.Helper()
	p, err := New(c, slog.New(slog.NewJSONHandler(log, nil)))
	if err != nil {
		t.Fatal(err)
	}
	return p
}
func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
		time.Sleep(2 * time.Millisecond)
	}
}
func TestOutageContinuesPersistenceThenDrains(t *testing.T) {
	c := settings(t, true)
	p := newPipeline(t, c, io.Discard)
	var available atomic.Bool
	var delivered atomic.Uint64
	p.write = func(ctx context.Context, id string, records []model.Record) error {
		if !available.Load() {
			return errors.New("offline")
		}
		delivered.Add(uint64(len(records)))
		return nil
	}
	input := testInbox(t)
	done := make(chan error, 1)
	go func() { _, err := p.Run(context.Background(), input); done <- err }()
	for i := 1; i <= 50; i++ {
		put(t, input, window(uint64(i), 2))
	}
	waitFor(t, func() bool { return p.Stats().PersistedBatches == 50 })
	if delivered.Load() != 0 {
		t.Fatal("offline delivery")
	}
	available.Store(true)
	waitFor(t, func() bool { return delivered.Load() == 50 })
	input.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	s := p.Stats()
	if s.RetainedBatches != 0 || s.DroppedRecords != 0 || s.DeliveredSlots != 100 || s.Retries == 0 {
		t.Fatalf("%+v", s)
	}
}

func TestRestartReplaysSameBatchIdentity(t *testing.T) {
	c := settings(t, true)
	p := newPipeline(t, c, io.Discard)
	var failedID string
	var mu sync.Mutex
	p.write = func(ctx context.Context, id string, r []model.Record) error {
		mu.Lock()
		failedID = id
		mu.Unlock()
		return errors.New("offline")
	}
	input := testInbox(t)
	for i := 1; i <= 5; i++ {
		put(t, input, window(uint64(i), 1))
	}
	input.Close()
	if s, err := p.Run(context.Background(), input); err != nil || s.RetainedBatches != 5 {
		t.Fatalf("%+v %v", s, err)
	}
	mu.Lock()
	original := failedID
	mu.Unlock()
	if original == "" {
		t.Fatal("no attempted INSERT")
	}
	p = newPipeline(t, c, io.Discard)
	var first string
	p.write = func(ctx context.Context, id string, r []model.Record) error {
		if first == "" {
			first = id
		}
		return nil
	}
	empty := testInbox(t)
	empty.Close()
	if s, err := p.Run(context.Background(), empty); err != nil || s.DeliveredRecords != 5 || s.RetainedBatches != 0 {
		t.Fatalf("%+v %v", s, err)
	}
	if first != original {
		t.Fatal("replay changed batch ID")
	}
}

func TestOverflowAccounting(t *testing.T) {
	for _, policy := range []string{"drop_oldest", "drop_newest"} {
		t.Run(policy, func(t *testing.T) {
			c := settings(t, true)
			c.Spool.OverflowPolicy = policy
			var log bytes.Buffer
			p := newPipeline(t, c, &log)
			p.write = func(context.Context, string, []model.Record) error { return errors.New("offline") }
			input := testInbox(t)
			go func() {
				defer input.Close()
				for i := 1; i <= 270; i++ {
					put(t, input, window(uint64(i), 1))
				}
			}()
			s, err := p.Run(context.Background(), input)
			if err != nil {
				t.Fatal(err)
			}
			if s.DroppedRecords != 14 || s.DroppedSlots != 14 || s.RetainedBatches != 256 || s.RetainedBytes > int64(c.Spool.MaxSize) {
				t.Fatalf("%+v", s)
			}
			if !bytes.Contains(log.Bytes(), []byte("first_planned")) || !bytes.Contains(log.Bytes(), []byte("spool_"+policy)) {
				t.Fatal("missing loss diagnostics")
			}
		})
	}
}

func TestTimerFlushAndVolatileCancellation(t *testing.T) {
	c := settings(t, false)
	c.Writer.BatchSize = 10
	p := newPipeline(t, c, io.Discard)
	var writes atomic.Uint64
	p.write = func(context.Context, string, []model.Record) error { writes.Add(1); return nil }
	input := testInbox(t)
	done := make(chan error, 1)
	go func() { _, err := p.Run(context.Background(), input); done <- err }()
	put(t, input, window(1, 1))
	waitFor(t, func() bool { return writes.Load() == 1 })
	input.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(c.Spool.Directory); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("disabled spool created directory", err)
	}

	p = newPipeline(t, c, io.Discard)
	entered := make(chan struct{})
	p.write = func(ctx context.Context, id string, r []model.Record) error {
		close(entered)
		<-ctx.Done()
		return ctx.Err()
	}
	ctx, cancel := context.WithCancel(context.Background())
	input = testInbox(t)
	put(t, input, window(2, 1))
	input.Close()
	go func() { _, err := p.Run(ctx, input); done <- err }()
	<-entered
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if s := p.Stats(); s.UnconfirmedRecords != 1 || s.UnconfirmedSlots != 1 {
		t.Fatalf("%+v", s)
	}
}

func TestDurableCancellationRetainsUnacknowledged(t *testing.T) {
	c := settings(t, true)
	p := newPipeline(t, c, io.Discard)
	entered := make(chan struct{})
	p.write = func(ctx context.Context, id string, r []model.Record) error {
		close(entered)
		<-ctx.Done()
		return ctx.Err()
	}
	input := testInbox(t)
	put(t, input, window(1, 1))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { _, err := p.Run(ctx, input); done <- err }()
	<-entered
	cancel()
	input.Close()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if s := p.Stats(); s.RetainedBatches != 1 || s.DeliveredRecords != 0 || s.DroppedRecords != 0 {
		t.Fatalf("%+v", s)
	}
}

func testInbox(t *testing.T) *Inbox {
	t.Helper()
	q, err := NewInbox(1024, 1000000)
	if err != nil {
		t.Fatal(err)
	}
	return q
}
func put(t *testing.T, q *Inbox, r model.Record) {
	t.Helper()
	if !q.TryPut(r) {
		t.Fatal("test inbox unexpectedly full")
	}
}

func TestInvalidDurablePayloadIsRetainedAndStopsPipeline(t *testing.T) {
	c := settings(t, true)
	p := newPipeline(t, c, io.Discard)
	r := window(1, 1)
	first, last, slots, err := r.Bounds()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = p.queue.Append(spool.Batch{Payload: []byte("invalid batch version"), Records: 1, Slots: slots, First: first, Last: last}); err != nil {
		t.Fatal(err)
	}
	p.write = func(context.Context, string, []model.Record) error {
		t.Error("invalid batch reached writer")
		return nil
	}
	input := testInbox(t)
	input.Close()
	s, err := p.Run(context.Background(), input)
	if err == nil || s.RetainedBatches != 1 || s.DeliveredRecords != 0 || s.DroppedRecords != 0 {
		t.Fatalf("%+v %v", s, err)
	}
}

func TestStartupRejectsInvalidPayloadWithoutDeleting(t *testing.T) {
	c := settings(t, true)
	p := newPipeline(t, c, io.Discard)
	r := window(1, 1)
	first, last, slots, err := r.Bounds()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = p.queue.Append(spool.Batch{Payload: []byte("old unsupported format"), Records: 1, Slots: slots, First: first, Last: last}); err != nil {
		t.Fatal(err)
	}
	if err = p.Close(); err != nil {
		t.Fatal(err)
	}
	if reopened, err := New(c, slog.New(slog.NewJSONHandler(io.Discard, nil))); err == nil {
		reopened.Close()
		t.Fatal("unsupported data accepted")
	}
	files, err := os.ReadDir(c.Spool.Directory)
	if err != nil {
		t.Fatal(err)
	}
	retained := 0
	for _, f := range files {
		if filepath.Ext(f.Name()) == ".npq" {
			retained++
		}
	}
	if retained != 1 {
		t.Fatal("invalid durable payload deleted")
	}
}

// Closing the producer during retry backoff used to exit without a fresh attempt,
// leaving healthy shutdown dependent on when the previous outage was observed.
func TestShutdownRetriesAfterDatabaseRecovers(t *testing.T) {
	c := settings(t, true)
	p := newPipeline(t, c, io.Discard)
	var available atomic.Bool
	var attempts atomic.Uint64
	p.write = func(context.Context, string, []model.Record) error {
		attempts.Add(1)
		if !available.Load() {
			return errors.New("offline")
		}
		return nil
	}
	input := testInbox(t)
	done := make(chan error, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	go func() { _, err := p.Run(ctx, input); done <- err }()
	put(t, input, window(1, 2))
	waitFor(t, func() bool { return p.Stats().Retries >= 1 })
	available.Store(true)
	input.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if s := p.Stats(); s.RetainedBatches != 0 || s.DeliveredSlots != 2 || attempts.Load() < 2 {
		t.Fatalf("shutdown skipped recovery attempt: %+v", s)
	}
}
