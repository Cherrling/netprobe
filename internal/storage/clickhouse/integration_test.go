package clickhouse

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"netprobe/internal/model"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"netprobe/internal/config"
)

func TestNativeIntegration(t *testing.T) {
	addr := os.Getenv("NETPROBE_CH_ADDR")
	if addr == "" {
		t.Skip("requires disposable ClickHouse via scripts/test-clickhouse.sh")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	admin, err := ch.Open(&ch.Options{Addr: []string{addr}, Auth: ch.Auth{Database: "default", Username: "test", Password: "local-test-only"}, DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	if err = admin.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	var version string
	if err = admin.QueryRow(ctx, "SELECT version()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Log("ClickHouse", version)
	database := fmt.Sprintf("netprobe_test_%d", time.Now().UnixNano())
	if err = admin.Exec(ctx, "CREATE DATABASE "+database); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := admin.Exec(context.Background(), "DROP DATABASE "+database+" SYNC"); err != nil {
			t.Error(err)
		}
	}()
	ddl, err := MigrationSQL(database)
	if err != nil {
		t.Fatal(err)
	}
	if err = admin.Exec(ctx, ddl); err != nil {
		t.Fatal(err)
	}
	if err = admin.Exec(ctx, "SYSTEM STOP MERGES "+database+".events_v1"); err != nil {
		t.Fatal(err)
	}
	c, w := testConfig()
	c.Database = database
	c.Addresses = []string{addr}
	c.Password = "local-test-only"
	w.WriteTimeout = config.Duration(10 * time.Second)
	writers := make([]*Writer, 3)
	for i := range writers {
		cfg := c
		if i == 2 {
			cfg.Addresses = []string{os.Getenv("NETPROBE_CH_TLS_ADDR")}
			cfg.TLS = true
			cfg.CAFile = os.Getenv("NETPROBE_CH_CA")
			cfg.ServerName = "localhost"
		}
		writers[i], err = New(cfg, w)
		if err != nil {
			t.Fatal(err)
		}
		defer writers[i].Close()
		if err = writers[i].Ping(ctx); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	errs := make(chan error, 3)
	for node := range writers {
		wg.Add(1)
		go func(node int) {
			defer wg.Done()
			errs <- writers[node].Write(ctx, fmt.Sprintf("%032x", 100+node), fixture(node))
		}(node)
	}
	wg.Wait()
	close(errs)
	for err = range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	count := func(final bool) uint64 {
		t.Helper()
		sql := "SELECT count() FROM " + database + ".events_v1"
		if final {
			sql += " FINAL"
		}
		var n uint64
		if err := admin.QueryRow(ctx, sql).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := count(false); n != 15 {
		t.Fatal("three-node count", n)
	}
	// Same durable token, same block: finite native INSERT deduplication.
	if err = writers[0].Write(ctx, fmt.Sprintf("%032x", 100), fixture(0)); err != nil {
		t.Fatal(err)
	}
	if n := count(false); n != 15 {
		t.Fatal("same-token retry duplicated", n)
	}
	// New token but same record identities: queries must deduplicate independently.
	if err = writers[0].Write(ctx, fmt.Sprintf("%032x", 200), fixture(0)); err != nil {
		t.Fatal(err)
	}
	if n := count(false); n != 20 {
		t.Fatal("new token did not create duplicate fixture", n)
	}
	if n := count(true); n != 15 {
		t.Fatal("FINAL inflated observations", n)
	}
	verifyStoredRows(t, ctx, admin, database)
	verifyWeightedCounts(t, ctx, admin, database)
	stopped, stop := context.WithCancel(ctx)
	stop()
	if err = writers[0].Write(stopped, fmt.Sprintf("%032x", 201), fixture(0)); !errors.Is(err, context.Canceled) {
		t.Fatal("cancelled insert", err)
	}
	if n := count(false); n != 20 {
		t.Fatal("cancelled insert changed database", n)
	}
	for _, writer := range writers {
		if err = writer.sockets.closeAll(); err != nil {
			t.Fatal(err)
		}
		if err = writer.Ping(ctx); err != nil {
			t.Fatal("reconnecting closed pooled socket", err)
		}
	}
	// Make an old token fall outside the server's finite retention window.
	if err = admin.Exec(ctx, "ALTER TABLE "+database+".events_v1 MODIFY SETTING non_replicated_deduplication_window=1"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		records := fixture(0)
		records[0].Window.ID = uint64(100 + i)
		if err = writers[0].Write(ctx, fmt.Sprintf("%032x", 300+i), records[:1]); err != nil {
			t.Fatal(err)
		}
	}
	before := count(false)
	if err = writers[0].Write(ctx, fmt.Sprintf("%032x", 100), fixture(0)); err != nil {
		t.Fatal(err)
	}
	if n := count(false); n != before+5 {
		t.Fatalf("expired-token replay: before=%d after=%d", before, n)
	}
	if n := count(true); n != 18 {
		t.Fatal("expired-token logical count", n)
	}
	t.Logf("expired token raw rows=%d, deduplicated rows=%d", count(false), count(true))
	// Reconnect preserves data and token semantics; physical server restart is a
	// separate fault scenario, not claimed by this client reconnection.
	writers[0].Close()
	writers[0], err = New(c, w)
	if err != nil {
		t.Fatal(err)
	}
	defer writers[0].Close()
	if err = writers[0].Write(ctx, fmt.Sprintf("%032x", 100), fixture(0)); err != nil {
		t.Fatal(err)
	}
	if n := count(true); n != 18 {
		t.Fatal("reconnect replay count", n)
	}
	w.AsyncInsert = true
	async, err := New(c, w)
	if err != nil {
		t.Fatal(err)
	}
	defer async.Close()
	records := fixture(1)
	records[0].Window.ID = 900
	if err = async.Write(ctx, fmt.Sprintf("%032x", 900), records[:1]); err != nil {
		t.Fatal(err)
	}
	if n := count(true); n != 19 {
		t.Fatal("async acknowledgement preceded visibility", n)
	}
	if err = async.Write(ctx, fmt.Sprintf("%032x", 900), records[:1]); err != nil {
		t.Fatal(err)
	}
	if n := count(true); n != 19 {
		t.Fatal("async replay logical count", n)
	}
	t.Logf("async replay raw rows=%d, deduplicated rows=%d", count(false), count(true))

	t.Run("window_fragments_survive_replacement", func(t *testing.T) {
		r := fixture(0)[0]
		left, right := *r.Window, *r.Window
		left.ID = 10000
		right.ID = 10000
		right.Fragment = 1
		left.Results = left.Results[:4]
		right.Results = right.Results[4:]
		pieces := []model.Record{{Window: &left}, {Window: &right}}
		for _, token := range []int{5000, 5000, 5001} {
			if err := writers[0].Write(ctx, fmt.Sprintf("%032x", token), pieces); err != nil {
				t.Fatal(err)
			}
		}
		var rows, samples, parts uint64
		if err := admin.QueryRow(ctx, "SELECT count(),sum(length(status)),uniqExact(fragment) FROM "+database+".events_v1 FINAL WHERE record_id=10000").Scan(&rows, &samples, &parts); err != nil {
			t.Fatal(err)
		}
		if rows != 2 || samples != 9 || parts != 2 {
			t.Fatalf("fragments collapsed: rows=%d samples=%d parts=%d", rows, samples, parts)
		}
	})
	t.Run("auth_and_tls_rejection", func(t *testing.T) {
		wrong := c
		wrong.Password = "must-not-appear-in-errors"
		client, e := New(wrong, w)
		if e != nil {
			t.Fatal(e)
		}
		defer client.Close()
		e = client.Ping(ctx)
		if e == nil || strings.Contains(e.Error(), wrong.Password.Value()) {
			t.Fatal("authentication check", e)
		}
		for _, serverName := range []string{"wrong.invalid", "localhost"} {
			wrong = c
			wrong.Addresses = []string{os.Getenv("NETPROBE_CH_TLS_ADDR")}
			wrong.TLS = true
			wrong.ServerName = serverName
			if serverName == "wrong.invalid" {
				wrong.CAFile = os.Getenv("NETPROBE_CH_CA")
			}
			client, e = New(wrong, w)
			if e != nil {
				t.Fatal(e)
			}
			e = client.Ping(ctx)
			client.Close()
			if e == nil {
				t.Fatal("untrusted certificate accepted")
			}
		}
	})
	t.Run("endpoint_failover_and_implicit_tls_name", func(t *testing.T) {
		unused, e := net.Listen("tcp", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		dead := unused.Addr().String()
		if e = unused.Close(); e != nil {
			t.Fatal(e)
		}
		cfg := c
		bad, e := net.Listen("tcp", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		defer bad.Close()
		abandonedClosed := make(chan struct{})
		go func() {
			defer close(abandonedClosed)
			conn, err := bad.Accept()
			if err != nil {
				return
			}
			defer conn.Close()
			conn.SetDeadline(time.Now().Add(3 * time.Second))
			conn.Write([]byte{255})
			io.Copy(io.Discard, conn)
		}()
		cfg.Addresses = []string{bad.Addr().String(), dead, addr}
		client, e := New(cfg, w)
		if e != nil {
			t.Fatal(e)
		}
		e = client.Ping(ctx)
		client.Close()
		if e != nil {
			t.Fatal("refused endpoint prevented failover", e)
		}
		select {
		case <-abandonedClosed:
		case <-time.After(time.Second):
			t.Fatal("failed endpoint socket remained open")
		}
		cfg = c
		cfg.Addresses = []string{os.Getenv("NETPROBE_CH_TLS_ADDR")}
		cfg.TLS = true
		cfg.CAFile = os.Getenv("NETPROBE_CH_CA")
		client, e = New(cfg, w)
		if e != nil {
			t.Fatal(e)
		}
		e = client.Ping(ctx)
		client.Close()
		if e != nil {
			t.Fatal("TLS IP SAN verification", e)
		}
	})
	t.Run("insert_only_account", func(t *testing.T) {
		user := database + "_writer"
		if e := admin.Exec(ctx, "CREATE USER "+user+" IDENTIFIED WITH sha256_password BY 'insert-only-test'"); e != nil {
			t.Fatal(e)
		}
		defer admin.Exec(context.Background(), "DROP USER "+user)
		if e := admin.Exec(ctx, "GRANT INSERT ON "+database+".events_v1 TO "+user); e != nil {
			t.Fatal(e)
		}
		limited := c
		limited.Username = user
		limited.Password = "insert-only-test"
		client, e := New(limited, w)
		if e != nil {
			t.Fatal(e)
		}
		defer client.Close()
		r := fixture(2)
		r[0].Window.ID = 1000
		if e = client.Write(ctx, fmt.Sprintf("%032x", 1000), r[:1]); e != nil {
			t.Fatal(e)
		}
	})
}

func verifyStoredRows(t *testing.T, ctx context.Context, conn driver.Conn, database string) {
	t.Helper()
	for node := 0; node < 3; node++ {
		records := fixture(node)
		for _, record := range records {
			expected, err := makeRow(record)
			if err != nil {
				t.Fatal(err)
			}
			rows, err := conn.Query(ctx, "SELECT * FROM "+database+".events_v1 FINAL WHERE node = ? AND record_id = ?", expected.Node, expected.RecordID)
			if err != nil {
				t.Fatal(err)
			}
			if !rows.Next() {
				rows.Close()
				t.Fatal("missing record")
			}
			var got row
			if err = rows.ScanStruct(&got); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			if rows.Next() {
				rows.Close()
				t.Fatal("duplicate logical row")
			}
			if err = rows.Err(); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			rows.Close()
			// IP representations can differ (IPv4 uses IPv6-mapped storage).
			if !got.IP.Equal(expected.IP) {
				t.Fatalf("IP got=%s want=%s", got.IP, expected.IP)
			}
			got.IP = expected.IP
			compareRows(t, got, expected)
		}
	}
}

func TestDeadlineAgainstUnresponsiveNativeEndpoint(t *testing.T) {
	for _, mode := range []string{"native_timeout", "parent_deadline", "tls_timeout", "bad_handshake"} {
		t.Run(mode, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			ended := make(chan struct{})
			go func() {
				defer close(ended)
				conn, e := listener.Accept()
				if e != nil {
					return
				}
				defer conn.Close()
				conn.SetDeadline(time.Now().Add(3 * time.Second))
				if mode == "bad_handshake" {
					conn.Write([]byte{255})
				}
				io.Copy(io.Discard, conn)
			}()
			c, w := testConfig()
			c.Addresses = []string{listener.Addr().String()}
			w.WriteTimeout = config.Duration(50 * time.Millisecond)
			c.TLS = mode == "tls_timeout"
			ctx := context.Background()
			if mode == "parent_deadline" {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, 20*time.Millisecond)
				defer cancel()
				w.WriteTimeout = config.Duration(2 * time.Second)
			}
			writer, err := New(c, w)
			if err != nil {
				t.Fatal(err)
			}
			defer writer.Close()
			start := time.Now()
			if err = writer.Ping(ctx); err == nil {
				t.Fatal("blackhole answered")
			}
			if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
				t.Fatalf("operation deadline exceeded: %v", elapsed)
			}
			writer.sockets.mu.Lock()
			live := writer.sockets.live
			writer.sockets.mu.Unlock()
			if live != nil {
				t.Fatal("failed handshake retained connection", live)
			}
			select {
			case <-ended:
			case <-time.After(time.Second):
				t.Fatal("server did not observe connection closure")
			}
		})
	}
}

func verifyWeightedCounts(t *testing.T, ctx context.Context, conn driver.Conn, database string) {
	t.Helper()
	var expected model.Counts
	var expectedRTT uint64
	for node := 0; node < 3; node++ {
		for _, record := range fixture(node) {
			if record.Window == nil {
				continue
			}
			for _, r := range record.Window.Results {
				expected.Add(r)
				if r.Status == model.OK {
					us, err := model.Microseconds(r.RTT)
					if err != nil {
						t.Fatal(err)
					}
					expectedRTT += uint64(us)
				}
			}
		}
	}
	sql := `SELECT count(), countIf(b=1), countIf(s=0),
 countIf(b=1 AND s IN (1,2)), countIf(b=1 AND s IN (1,2,3)),
 countIf(s IN (4,5) OR (s=2 AND b=0)), countIf(s=6), countIf(s=7),
 sumIf(r,s=0) FROM ` + database + `.events_v1 FINAL
 ARRAY JOIN status AS s, sent AS b, rtt_us AS r WHERE kind=1`
	var got model.Counts
	var rtt uint64
	if err := conn.QueryRow(ctx, sql).Scan(&got.Planned, &got.Sent, &got.OK, &got.NetworkFailure, &got.ServiceFailure, &got.ProbeError, &got.NotSent, &got.Cancelled, &rtt); err != nil {
		t.Fatal(err)
	}
	if got != expected || rtt != expectedRTT {
		t.Fatalf("weighted totals got=%+v RTT=%d want=%+v RTT=%d", got, rtt, expected, expectedRTT)
	}
	var gaps uint64
	if err := conn.QueryRow(ctx, "SELECT sum(gap_count) FROM "+database+".events_v1 FINAL WHERE kind=2").Scan(&gaps); err != nil {
		t.Fatal(err)
	}
	if gaps != 3000000 {
		t.Fatal("compact missing range count", gaps)
	}
	t.Logf("verified weighted counts=%+v, successful RTT sum=%d us, compact missing slots=%d", got, rtt, gaps)
}
