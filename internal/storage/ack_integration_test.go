package storage

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"netprobe/internal/config"
	native "netprobe/internal/storage/clickhouse"
)

// Check database visibility before forwarding every server read. The INSERT's
// success response cannot cross this proxy: by then the independently queried
// row exists, so the response is held and the connection is broken. Earlier
// handshake/sample-block replies pass normally. This does not fabricate a writer
// error after Write has succeeded; the real native client never receives its ACK.
func holdCommittedReply(t *testing.T, ctx context.Context, upstream string, committed func() (bool, error)) (string, <-chan error, func()) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	observed := make(chan error, 1)
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { listener.Close(); close(release) }) }
	done := make(chan struct{})
	go func() {
		defer close(done)
		client, err := listener.Accept()
		if err != nil {
			observed <- err
			return
		}
		defer client.Close()
		peer, err := net.DialTimeout("tcp", upstream, time.Second)
		if err != nil {
			observed <- err
			return
		}
		defer peer.Close()
		copyDone := make(chan struct{})
		go func() { io.Copy(peer, client); peer.Close(); close(copyDone) }()
		defer func() { client.Close(); peer.Close(); <-copyDone }()
		buffer := make([]byte, 32<<10)
		for {
			n, readErr := peer.Read(buffer)
			if n > 0 {
				visible, err := committed()
				if err != nil {
					observed <- err
					return
				}
				if visible {
					observed <- nil
					select {
					case <-release:
					case <-ctx.Done():
					}
					return
				}
				if _, err := client.Write(buffer[:n]); err != nil {
					observed <- err
					return
				}
			}
			if readErr != nil {
				observed <- readErr
				return
			}
		}
	}()
	t.Cleanup(func() { unblock(); listener.Close(); <-done })
	return listener.Addr().String(), observed, unblock
}

func TestCommittedInsertLostACKReplaysDurableBatch(t *testing.T) {
	address := os.Getenv("NETPROBE_CH_ADDR")
	if address == "" {
		t.Skip("requires scripts/test-clickhouse.sh")
	}
	for _, async := range []bool{false, true} {
		for _, dedup := range []bool{false, true} {
			t.Run(fmt.Sprintf("async_%t_token_dedup_%t", async, dedup), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				admin, err := ch.Open(&ch.Options{Addr: []string{address}, Auth: ch.Auth{Database: "default", Username: "test", Password: "local-test-only"}, DialTimeout: time.Second})
				if err != nil {
					t.Fatal(err)
				}
				defer admin.Close()
				database := fmt.Sprintf("netprobe_ack_%d", time.Now().UnixNano())
				exec := func(sql string) {
					t.Helper()
					if err := admin.Exec(ctx, sql); err != nil {
						t.Fatal(err)
					}
				}
				exec("CREATE DATABASE " + database)
				defer func() {
					cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
					defer stop()
					if err := admin.Exec(cleanup, "DROP DATABASE "+database+" SYNC"); err != nil {
						t.Error(err)
					}
				}()
				ddl, err := native.MigrationSQL(database)
				if err != nil {
					t.Fatal(err)
				}
				exec(ddl)
				if !dedup {
					exec("ALTER TABLE " + database + ".events_v1 MODIFY SETTING non_replicated_deduplication_window=0")
				}
				exec("SYSTEM STOP MERGES " + database + ".events_v1")
				count := func(final bool) (uint64, error) {
					suffix := ""
					if final {
						suffix = " FINAL"
					}
					var n uint64
					err := admin.QueryRow(ctx, "SELECT count() FROM "+database+".events_v1"+suffix).Scan(&n)
					return n, err
				}
				proxy, observed, release := holdCommittedReply(t, ctx, address, func() (bool, error) { n, err := count(false); return n == 1, err })
				cfg := settings(t, true)
				cfg.ClickHouse.Addresses = []string{proxy}
				cfg.ClickHouse.Database = database
				cfg.ClickHouse.Password = config.Secret("local-test-only")
				cfg.Writer.WriteTimeout = config.Duration(10 * time.Second)
				cfg.Writer.AsyncInsert = async
				cfg.Writer.WaitForAsyncInsert = true
				p := newPipeline(t, cfg, io.Discard)
				input := testInbox(t)
				put(t, input, window(1, 9))
				input.Close()
				done := make(chan error, 1)
				go func() { _, err := p.Run(ctx, input); done <- err }()
				// Always join pipeline before its temporary directory is removed on failure.
				t.Cleanup(func() {
					cancel()
					release()
					select {
					case <-done:
					case <-time.After(12 * time.Second):
						t.Error("pipeline did not stop")
					}
				})
				select {
				case err := <-observed:
					if err != nil {
						t.Fatal(err)
					}
				case <-ctx.Done():
					t.Fatal("no committed response observed")
				}
				original, err := p.queue.Peek()
				if err != nil {
					t.Fatal(err)
				}
				if s := p.Stats(); s.DeliveredBatches != 0 || s.RetainedBatches != 1 {
					t.Fatalf("ACK held but batch not retained: %+v", s)
				}
				release()
				select {
				case err := <-done:
					// Leave a result for the cleanup join above.
					done <- err
					if err != nil {
						t.Fatal(err)
					}
				case <-ctx.Done():
					t.Fatal("pipeline did not retain failed delivery")
				}
				if s := p.Stats(); s.RetainedBatches != 1 || s.DeliveredBatches != 0 || (s.Retries < 1 || s.Retries > 2) {
					t.Fatalf("%+v", s)
				}
				cfg.ClickHouse.Addresses = []string{address}
				recovered := newPipeline(t, cfg, io.Discard)
				restored, err := recovered.queue.Peek()
				if err != nil {
					recovered.Close()
					t.Fatal(err)
				}
				if restored.ID != original.ID || string(restored.Payload) != string(original.Payload) {
					recovered.Close()
					t.Fatal("restart changed immutable batch")
				}
				empty := testInbox(t)
				empty.Close()
				stats, err := recovered.Run(ctx, empty)
				if err != nil || stats.RetainedBatches != 0 || stats.DeliveredSlots != 9 {
					t.Fatalf("replay: %+v %v", stats, err)
				}
				physical, err := count(false)
				if err != nil {
					t.Fatal(err)
				}
				logical, err := count(true)
				if err != nil {
					t.Fatal(err)
				}
				wantPhysical := uint64(2)
				if dedup {
					wantPhysical = 1
				}
				if physical != wantPhysical || logical != 1 {
					t.Fatalf("physical=%d logical=%d, expected physical=%d", physical, logical, wantPhysical)
				}
				verifyACKSamples(t, ctx, admin, database)
				t.Logf("committed response suppressed; disk identity preserved; physical=%d logical=%d samples=9; acknowledged replay removed spool", physical, logical)
			})
		}
	}
}

func verifyACKSamples(t *testing.T, ctx context.Context, admin driver.Conn, database string) {
	t.Helper()
	var samples, sent, ok, rtt uint64
	err := admin.QueryRow(ctx, "SELECT sum(length(status)), sum(arraySum(sent)), sum(arrayCount(x -> x = 0, status)), sum(arraySum(rtt_us)) FROM "+database+".events_v1 FINAL").Scan(&samples, &sent, &ok, &rtt)
	if err != nil {
		t.Fatal(err)
	}
	if samples != 9 || sent != 9 || ok != 9 || rtt != 9 {
		t.Fatalf("sample reference mismatch: %d %d %d %d", samples, sent, ok, rtt)
	}
}
