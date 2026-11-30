package storage

import (
	"context"
	"fmt"
	"io"
	"os"
	"testing"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"netprobe/internal/config"
	"netprobe/internal/model"
	"netprobe/internal/spool"
	native "netprobe/internal/storage/clickhouse"
)

// Seed a whole-partition subset, then replay the original immutable disk batch.
// This constructs a partial-commit database state; it does not claim to interrupt
// a real server between partition commits. Never seed a subset within a partition:
// that would violate the single-block/partition atomicity assumed by this fixture.
func TestPartitionSubsetReplay(t *testing.T) {
	address := os.Getenv("NETPROBE_CH_ADDR")
	if address == "" {
		t.Skip("requires scripts/test-clickhouse.sh")
	}
	for _, async := range []bool{false, true} {
		for _, dedup := range []bool{false, true} {
			for _, subset := range []int{0, 1} {
				t.Run(fmt.Sprintf("async_%t_dedup_%t_partition_%d", async, dedup, subset), func(t *testing.T) {
					ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
					defer cancel()
					admin, err := ch.Open(&ch.Options{Addr: []string{address}, Auth: ch.Auth{Database: "default", Username: "test", Password: "local-test-only"}, DialTimeout: time.Second})
					if err != nil {
						t.Fatal(err)
					}
					defer admin.Close()
					db := fmt.Sprintf("netprobe_partial_%d", time.Now().UnixNano())
					execute := func(sql string) {
						t.Helper()
						if err := admin.Exec(ctx, sql); err != nil {
							t.Fatal(err)
						}
					}
					execute("CREATE DATABASE " + db)
					defer func() {
						cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
						defer stop()
						if err := admin.Exec(cleanup, "DROP DATABASE "+db+" SYNC"); err != nil {
							t.Error(err)
						}
					}()
					ddl, err := native.MigrationSQL(db)
					if err != nil {
						t.Fatal(err)
					}
					execute(ddl)
					execute("SYSTEM STOP MERGES " + db + ".events_v1")
					if !dedup {
						execute("ALTER TABLE " + db + ".events_v1 MODIFY SETTING non_replicated_deduplication_window=0")
					}
					cfg := settings(t, true)
					cfg.ClickHouse.Addresses = []string{address}
					cfg.ClickHouse.Database = db
					cfg.ClickHouse.Password = config.Secret("local-test-only")
					cfg.Writer.WriteTimeout = config.Duration(10 * time.Second)
					cfg.Writer.AsyncInsert = async
					cfg.Writer.WaitForAsyncInsert = true
					records := []model.Record{window(1, 3), window(2, 5), window(3, 7), window(4, 9)}
					// Interleave months and preserve that order on full replay. Two records in
					// each partition prevent a one-row fixture from hiding intra-partition loss.
					for i := range records {
						if i%2 == 1 {
							w := records[i].Window
							shift := -31 * 24 * time.Hour
							w.Start = w.Start.Add(shift)
							for j := range w.Results {
								r := &w.Results[j]
								r.Task.Planned = r.Task.Planned.Add(shift)
								r.Task.Window = r.Task.Window.Add(shift)
								r.SentAt = r.SentAt.Add(shift)
							}
						}
					}
					var encoded encodedBatch
					for _, r := range records {
						if err := encodeFrames(r, 65536-spool.HeaderSize, func(f frame) error { encoded.add(f); return nil }); err != nil {
							t.Fatal(err)
						}
					}
					queue, _, err := spool.Open(spool.Options{Directory: cfg.Spool.Directory, MaxBytes: int64(cfg.Spool.MaxSize), SegmentBytes: int64(cfg.Spool.SegmentSize), OverflowPolicy: cfg.Spool.OverflowPolicy})
					if err != nil {
						t.Fatal(err)
					}
					id, _, err := queue.Append(encoded.disk())
					closeErr := queue.Close()
					if err != nil || closeErr != nil {
						t.Fatalf("persist: %v %v", err, closeErr)
					}
					seed, err := native.New(cfg.ClickHouse, cfg.Writer)
					if err != nil {
						t.Fatal(err)
					}
					err = seed.Write(ctx, id, []model.Record{records[subset], records[subset+2]})
					closeErr = seed.Close()
					if err != nil || closeErr != nil {
						t.Fatalf("seed: %v %v", err, closeErr)
					}
					var partialRows, partialPartitions uint64
					if err = admin.QueryRow(ctx, "SELECT count(),uniqExact(toYYYYMM(window_start)) FROM "+db+".events_v1").Scan(&partialRows, &partialPartitions); err != nil {
						t.Fatal(err)
					}
					if partialRows != 2 || partialPartitions != 1 {
						t.Fatalf("partial state: rows=%d partitions=%d", partialRows, partialPartitions)
					}
					pipeline := newPipeline(t, cfg, io.Discard)
					retained, err := pipeline.queue.Peek()
					if err != nil {
						pipeline.Close()
						t.Fatal(err)
					}
					if retained.ID != id || string(retained.Payload) != string(encoded.data) {
						pipeline.Close()
						t.Fatal("original batch changed")
					}
					input := testInbox(t)
					input.Close()
					stats, err := pipeline.Run(ctx, input)
					if err != nil || stats.RetainedBatches != 0 || stats.DeliveredSlots != 24 {
						t.Fatalf("replay: %+v %v", stats, err)
					}
					var rows, samples, sent, rtt, partitions uint64
					if err = admin.QueryRow(ctx, "SELECT count(),sum(length(status)),sum(arraySum(sent)),sum(arraySum(rtt_us)),uniqExact(toYYYYMM(window_start)) FROM "+db+".events_v1 FINAL").Scan(&rows, &samples, &sent, &rtt, &partitions); err != nil {
						t.Fatal(err)
					}
					if rows != 4 || samples != 24 || sent != 24 || rtt != 24 || partitions != 2 {
						t.Fatalf("logical mismatch rows=%d samples=%d sent=%d rtt=%d partitions=%d", rows, samples, sent, rtt, partitions)
					}
					var physical uint64
					if err = admin.QueryRow(ctx, "SELECT count() FROM "+db+".events_v1").Scan(&physical); err != nil {
						t.Fatal(err)
					}
					if physical < 4 || physical > 6 {
						t.Fatalf("physical rows=%d", physical)
					}
					t.Logf("seeded one complete partition (2 rows); original disk batch replay: physical=%d logical=4 samples=24 partitions=2; no missing samples", physical)
				})
			}
		}
	}
}
