package queries

import (
	"context"
	"fmt"
	"math"
	"net/netip"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"netprobe/internal/config"
	"netprobe/internal/model"
	native "netprobe/internal/storage/clickhouse"
)

type reference struct {
	planned, sent, success, network, service, probe, notSent, cancelled uint64
	rtts                                                                []float64
}

func TestQueriesAgainstRawReference(t *testing.T) {
	addr := os.Getenv("NETPROBE_CH_ADDR")
	if addr == "" {
		t.Skip("requires scripts/test-clickhouse.sh")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	admin, err := ch.Open(&ch.Options{Addr: []string{addr}, Auth: ch.Auth{Database: "default", Username: "test", Password: "local-test-only"}, DialTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	db := fmt.Sprintf("netprobe_queries_%d", time.Now().UnixNano())
	execute := func(sql string) {
		t.Helper()
		if err := admin.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	execute("CREATE DATABASE " + db)
	defer admin.Exec(context.Background(), "DROP DATABASE "+db+" SYNC")
	ddl, err := native.MigrationSQL(db)
	if err != nil {
		t.Fatal(err)
	}
	execute(ddl)
	execute("SYSTEM STOP MERGES " + db + ".events_v1")
	writer, err := native.New(config.ClickHouse{Addresses: []string{addr}, Database: db, Username: "test", Password: "local-test-only", ConnectTimeout: config.Duration(time.Second)}, config.Writer{WriteTimeout: config.Duration(10 * time.Second), WaitForAsyncInsert: true})
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	end := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	ranges := []time.Duration{15 * time.Minute, time.Hour, 6 * time.Hour, 24 * time.Hour, 7 * 24 * time.Hour, 30 * 24 * time.Hour, 365 * 24 * time.Hour}
	var records []model.Record
	id := uint64(0)
	addWindow := func(target string, start time.Time, statuses []model.Status) {
		id++
		w := &model.Window{RunID: strings.Repeat("a", 32), ID: id, Node: "node-a", Target: target, Host: "::1", Protocol: "tcp", Mode: "continuous", Port: 443, IP: netip.MustParseAddr("::1"), Start: start, Interval: time.Second}
		for i, status := range statuses {
			sent := status != model.DNSError && status != model.NotSent && status != model.Cancelled
			r := model.Result{Task: model.Task{Target: 0, Sequence: uint64(i), Window: start, Planned: start.Add(time.Duration(i) * time.Second)}, IP: w.IP, Status: status, Sent: sent}
			if sent {
				r.SentAt = r.Task.Planned.Add(123 * time.Nanosecond)
			}
			if status == model.OK {
				r.RTT = time.Duration(i) * time.Millisecond
			}
			w.Results = append(w.Results, r)
		}
		records = append(records, model.Record{Window: w})
	}
	for _, span := range ranges {
		// The first slot is just outside the range; the next lies exactly at its start.
		addWindow("mixed", end.Add(-span-time.Second), []model.Status{model.OK, model.OK, model.Timeout, model.Refused, model.LocalError, model.DNSError, model.NotSent, model.Cancelled, model.OK})
		addWindow("failed", end.Add(-span+time.Second), []model.Status{model.Timeout, model.Unreachable, model.DNSError})
	}
	addWindow("mixed", end.Add(-10*time.Second), []model.Status{model.OK}) // valid zero RTT
	addWindow("unsent", end.Add(-5*time.Second), []model.Status{model.DNSError, model.NotSent, model.Cancelled})
	addWindow("zero", end.Add(-5*time.Second), []model.Status{model.OK})
	addWindow("unresolved", end.Add(-5*time.Second), []model.Status{model.DNSError})
	unresolved := records[len(records)-1].Window
	unresolved.IP = netip.Addr{}
	unresolved.Results[0].IP = netip.Addr{}
	addWindow("mixed", end, []model.Status{model.OK}) // excluded right boundary
	addWindow("empty-range", end.Add(time.Hour), []model.Status{model.OK})
	gaps := []*model.Gap{
		{RunID: strings.Repeat("b", 32), ID: 1, Node: "node-a", Target: "gap-only", Task: model.Task{Target: 0, Window: end.Add(-400 * 24 * time.Hour), Planned: end.Add(-400 * 24 * time.Hour)}, Count: 1000000, Mode: "continuous", Interval: time.Hour},
		{RunID: strings.Repeat("b", 32), ID: 2, Node: "node-a", Target: "mixed", Task: model.Task{Target: 0, Sequence: 2, Window: end.Add(-time.Hour), Planned: end.Add(-time.Hour + 2*time.Second)}, Count: 17, Mode: "burst", Interval: 10 * time.Second, PacketInterval: time.Second, CountPerRound: 3},
	}
	for _, g := range gaps {
		records = append(records, model.Record{Gap: g})
	}
	for _, token := range []string{strings.Repeat("1", 32), strings.Repeat("2", 32)} {
		if err := writer.Write(ctx, token, records); err != nil {
			t.Fatal(err)
		}
	}
	for _, span := range ranges {
		t.Run(span.String(), func(t *testing.T) {
			from := end.Add(-span)
			expected := map[string]*reference{}
			for _, record := range records {
				if record.Window == nil {
					continue
				}
				w := record.Window
				for _, r := range w.Results {
					if r.Task.Planned.Before(from) || !r.Task.Planned.Before(end) {
						continue
					}
					x := expected[w.Target]
					if x == nil {
						x = &reference{}
						expected[w.Target] = x
					}
					x.planned++
					if r.Sent {
						x.sent++
					}
					switch r.Status {
					case model.OK:
						x.success++
						x.rtts = append(x.rtts, float64(r.RTT/time.Microsecond)/1000)
					case model.Timeout, model.Unreachable:
						x.network++
						x.service++
					case model.Refused:
						x.service++
					case model.LocalError, model.DNSError:
						x.probe++
					case model.NotSent:
						x.notSent++
					case model.Cancelled:
						x.cancelled++
					}
				}
			}
			query := func(name string) string {
				t.Helper()
				data, err := os.ReadFile(name + ".sql")
				if err != nil {
					t.Fatal(err)
				}
				return strings.ReplaceAll(string(data), "{{database}}", db)
			}
			bucket := uint64(max(int64(1000), span.Milliseconds()/500))
			queryCtx := ch.Context(ctx, ch.WithParameters(ch.Parameters{"from_ns": strconv.FormatInt(from.UnixNano(), 10), "to_ns": strconv.FormatInt(end.UnixNano(), 10), "bucket_ms": strconv.FormatUint(bucket, 10)}))
			rows, err := admin.Query(queryCtx, query("summary"))
			if err != nil {
				t.Fatal(err)
			}
			seen := map[string]bool{}
			for rows.Next() {
				var node, target, protocol, region, ip string
				var x reference
				var loss, service, probe, mean, p50, p95, p99, minRTT, maxRTT, stddev *float64
				var latest time.Time
				if err := rows.Scan(&node, &target, &protocol, &region, &ip, &x.planned, &x.sent, &x.success, &x.network, &x.service, &x.probe, &x.notSent, &x.cancelled, &loss, &service, &probe, &mean, &p50, &p95, &p99, &minRTT, &maxRTT, &stddev, &latest); err != nil {
					t.Fatal(err)
				}
				if target == "unresolved" && ip != "unknown" {
					t.Fatalf("unresolved IP displayed as %s", ip)
				}
				want := expected[target]
				if want == nil {
					t.Fatalf("unexpected group %s", target)
				}
				seen[target] = true
				if x.planned != want.planned || x.sent != want.sent || x.success != want.success || x.network != want.network || x.service != want.service || x.probe != want.probe || x.notSent != want.notSent || x.cancelled != want.cancelled {
					t.Fatalf("%s counts got %+v want %+v", target, x, want)
				}
				checkRatio(t, loss, want.network, want.sent)
				checkRatio(t, service, want.service, want.sent)
				checkRatio(t, probe, want.probe, want.planned)
				if len(want.rtts) == 0 {
					for _, v := range []*float64{mean, p50, p95, p99, minRTT, maxRTT, stddev} {
						if v != nil {
							t.Fatal("all-failure latency must be NULL")
						}
					}
				} else {
					sort.Float64s(want.rtts)
					sum := 0.0
					for _, r := range want.rtts {
						sum += r
					}
					avg := sum / float64(len(want.rtts))
					variance := 0.0
					for _, r := range want.rtts {
						variance += (r - avg) * (r - avg)
					}
					quantile := func(q float64) float64 { return want.rtts[min(len(want.rtts)-1, int(q*float64(len(want.rtts))))] }
					for i, v := range []*float64{mean, p50, p95, p99, minRTT, maxRTT, stddev} {
						values := []float64{avg, quantile(.5), quantile(.95), quantile(.99), want.rtts[0], want.rtts[len(want.rtts)-1], math.Sqrt(variance / float64(len(want.rtts)))}
						if v == nil || math.Abs(*v-values[i]) > 1e-8 {
							t.Fatalf("%s latency metric %d got %v want %v", target, i, v, values[i])
						}
					}
				}
				if latest.Before(from) || !latest.Before(end) {
					t.Fatal("last activity outside selected range")
				}
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
			rows.Close()
			if len(seen) != len(expected) {
				t.Fatal("missing summary groups")
			}
			// Time-series counts must equal whole-range totals despite different window sizes.
			series, err := admin.Query(queryCtx, query("timeseries"))
			if err != nil {
				t.Fatal(err)
			}
			var planned, sent, success uint64
			points := 0
			for series.Next() {
				var stamp time.Time
				var node, target string
				var a, b, c uint64
				var values [7]*float64
				if err := series.Scan(&stamp, &node, &target, &a, &b, &c, &values[0], &values[1], &values[2], &values[3], &values[4], &values[5], &values[6]); err != nil {
					t.Fatal(err)
				}
				planned += a
				sent += b
				success += c
				points++
			}
			if err := series.Err(); err != nil {
				t.Fatal(err)
			}
			series.Close()
			var wp, ws, wo uint64
			for _, x := range expected {
				wp += x.planned
				ws += x.sent
				wo += x.success
			}
			if planned != wp || sent != ws || success != wo || points > 502*len(expected) {
				t.Fatalf("series totals/point bound: %d %d %d points=%d", planned, sent, success, points)
			}
			gapRows, err := admin.Query(queryCtx, query("gaps"))
			if err != nil {
				t.Fatal(err)
			}
			wantGaps := map[string]uint64{}
			for _, g := range gaps {
				var count uint64
				if g.Mode == "continuous" { // reference uses independent timestamp-index clipping, not SQL text.
					lo := max(int64(0), int64(math.Ceil(float64(from.Sub(g.Task.Planned))/float64(g.Interval))))
					hi := max(int64(0), int64(math.Ceil(float64(end.Sub(g.Task.Planned))/float64(g.Interval))))
					count = uint64(max(int64(0), min(int64(g.Count), hi)-min(int64(g.Count), lo)))
				} else {
					for i := uint64(0); i < g.Count; i++ {
						index := g.Task.Sequence%uint64(g.CountPerRound) + i
						stamp := g.Task.Planned.Add(time.Duration(index/uint64(g.CountPerRound))*g.Interval + time.Duration(index%uint64(g.CountPerRound))*g.PacketInterval - time.Duration(g.Task.Sequence%uint64(g.CountPerRound))*g.PacketInterval)
						if !stamp.Before(from) && stamp.Before(end) {
							count++
						}
					}
				}
				if count > 0 {
					wantGaps[g.Target] += count
				}
			}
			seenGaps := map[string]uint64{}
			for gapRows.Next() {
				var node, target string
				var count uint64
				if err := gapRows.Scan(&node, &target, &count); err != nil {
					t.Fatal(err)
				}
				seenGaps[target] = count
			}
			if err := gapRows.Err(); err != nil {
				t.Fatal(err)
			}
			gapRows.Close()
			if fmt.Sprint(seenGaps) != fmt.Sprint(wantGaps) {
				sql := query("gaps")
				sql = sql[:strings.LastIndex(sql, "\nSELECT node, target,")] + "\nSELECT node,target,toString(before) FROM counts"
				debug, e := admin.Query(queryCtx, sql)
				if e == nil {
					for debug.Next() {
						var node, target, bounds string
						if e = debug.Scan(&node, &target, &bounds); e != nil {
							t.Fatal(e)
						}
						t.Logf("gap bounds %s %s %s", node, target, bounds)
					}
					debug.Close()
				}
				t.Fatalf("gap counts got %v want %v", seenGaps, wantGaps)
			}
			t.Logf("range=%s samples=%d sent=%d successes=%d series_points=%d gaps=%v; weighted/raw quantiles and NULL semantics match", span, wp, ws, wo, points, seenGaps)
		})
	}
	t.Run("burst_boundary_slices", func(t *testing.T) {
		data, err := os.ReadFile("gaps.sql")
		if err != nil {
			t.Fatal(err)
		}
		sql := strings.ReplaceAll(string(data), "{{database}}", db)
		g := gaps[1]
		cases := 0
		for _, offset := range []time.Duration{-time.Nanosecond, 0, time.Nanosecond, time.Second, 2 * time.Second, 8 * time.Second, 9 * time.Second, 10 * time.Second, 48 * time.Second, 60 * time.Second} {
			for _, width := range []time.Duration{time.Nanosecond, time.Second, 13 * time.Second} {
				from, to := g.Task.Planned.Add(offset), g.Task.Planned.Add(offset+width)
				var want uint64
				for i := uint64(0); i < g.Count; i++ {
					index := g.Task.Sequence%uint64(g.CountPerRound) + i
					stamp := g.Task.Planned.Add(time.Duration(index/uint64(g.CountPerRound))*g.Interval + time.Duration(index%uint64(g.CountPerRound))*g.PacketInterval - time.Duration(g.Task.Sequence%uint64(g.CountPerRound))*g.PacketInterval)
					if !stamp.Before(from) && stamp.Before(to) {
						want++
					}
				}
				queryCtx := ch.Context(ctx, ch.WithParameters(ch.Parameters{"from_ns": strconv.FormatInt(from.UnixNano(), 10), "to_ns": strconv.FormatInt(to.UnixNano(), 10)}))
				rows, err := admin.Query(queryCtx, sql)
				if err != nil {
					t.Fatal(err)
				}
				var got uint64
				for rows.Next() {
					var node, target string
					var n uint64
					if err := rows.Scan(&node, &target, &n); err != nil {
						t.Fatal(err)
					}
					if target == "mixed" {
						got = n
					}
				}
				if err := rows.Err(); err != nil {
					t.Fatal(err)
				}
				rows.Close()
				if got != want {
					t.Fatalf("offset=%s width=%s got=%d want=%d", offset, width, got, want)
				}
				cases++
			}
		}
		t.Logf("%d burst slices match enumerated slots including nanosecond and round boundaries", cases)
	})

}
func checkRatio(t *testing.T, got *float64, numerator, denominator uint64) {
	t.Helper()
	if denominator == 0 {
		if got != nil {
			t.Fatal("zero denominator must be NULL")
		}
		return
	}
	want := float64(numerator) / float64(denominator)
	if got == nil || math.Abs(*got-want) > 1e-12 {
		t.Fatalf("ratio got %v want %v", got, want)
	}
}
