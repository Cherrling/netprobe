package clickhouse

import (
	"context"
	"encoding/json"
	"fmt"
	"net/netip"
	"strings"
	"testing"
	"time"

	"netprobe/internal/config"
	"netprobe/internal/model"
)

func fixture(node int) []model.Record {
	start := time.Date(2026, 11, 30, 12, 0, 0, 123456789, time.UTC)
	run := fmt.Sprintf("%032x", node+1)
	name := fmt.Sprintf("node-%d", node)
	w := model.Window{RunID: run, ID: 1, Node: name, NodeName: "test node", Region: "local", Provider: "fixture",
		Target: "tcp4", Host: "127.0.0.1", Protocol: "tcp", Mode: "continuous", Port: 443, Interval: time.Second, Start: start, IP: netip.MustParseAddr("127.0.0.1")}
	states := []model.Status{model.OK, model.Timeout, model.Unreachable, model.Refused, model.LocalError, model.Cancelled, model.NotSent, model.LocalError, model.Cancelled}
	for i, status := range states {
		result := model.Result{Task: model.Task{Target: 0, Sequence: uint64(i), Window: start, Planned: start.Add(time.Duration(i) * time.Second)},
			IP: w.IP, Sent: i < 6, Status: status, ScheduleDelay: 123456}
		if result.Sent {
			result.SentAt = result.Task.Planned.Add(100003 * time.Nanosecond)
		}
		if status == model.OK {
			result.RTT = 1234567 * time.Nanosecond
		}
		if i == 5 {
			result.SentAt = start.Add(-2 * time.Second)
		} // actual backward wall clock
		w.Results = append(w.Results, result)
	}
	v6 := model.Window{RunID: run, ID: 2, Node: name, Target: "icmp6", Host: "::1", Protocol: "icmp", Mode: "burst", Interval: 10 * time.Second, Start: start, IP: netip.MustParseAddr("::1")}
	for i := 0; i < 3; i++ {
		planned := start.Add(time.Duration(i) * 100 * time.Millisecond)
		v6.Results = append(v6.Results, model.Result{Task: model.Task{Target: 1, Sequence: uint64(i), Window: start, Planned: planned}, IP: v6.IP, Sent: true, SentAt: planned.Add(11 * time.Nanosecond), Status: model.OK, RTT: time.Duration(i) * time.Microsecond})
	}
	dns := model.Window{RunID: run, ID: 3, Node: name, Target: "dns", Host: "unresolved.invalid", Protocol: "icmp", Mode: "continuous", Interval: time.Second, Start: start}
	dns.Results = []model.Result{{Task: model.Task{Target: 2, Window: start, Planned: start}, Status: model.DNSError}}
	gap := model.Gap{RunID: run, ID: 4, Node: name, Target: "gap", Task: model.Task{Target: 3, Sequence: 1, Window: start, Planned: start.Add(100 * time.Millisecond)}, Count: 1000000, Mode: "burst", Interval: 10 * time.Second, PacketInterval: 100 * time.Millisecond, CountPerRound: 3}
	clock := model.ClockChange{RunID: run, ID: 5, Node: name, Epoch: 1, Previous: start, Current: start.Add(-5 * time.Second)}
	return []model.Record{{Window: &w}, {Window: &v6}, {Window: &dns}, {Gap: &gap}, {Clock: &clock}}
}
func testConfig() (config.ClickHouse, config.Writer) {
	return config.ClickHouse{Addresses: []string{"127.0.0.1:9000"}, Database: "netprobe", Username: "test", ConnectTimeout: config.Duration(time.Second)},
		config.Writer{WriteTimeout: config.Duration(time.Second), WaitForAsyncInsert: true}
}
func TestRowMapping(t *testing.T) {
	records := fixture(0)
	for _, record := range records {
		if _, err := makeRow(record); err != nil {
			t.Fatal(err)
		}
	}
	r, err := makeRow(records[0])
	if err != nil || r.RTTUS[0] != 1234 || r.SendOffsetNS[5] != -int64(2*time.Second) || r.Sent[6] != 0 || r.PlannedOffsetNS[8] != int64(8*time.Second) || r.ScheduleDelayNS[0] != 123456 {
		t.Fatalf("%+v %v", r, err)
	}
	r, err = makeRow(records[2])
	if err != nil || r.IPKnown != 0 || r.IP.String() != "::" || r.Status[0] != uint8(model.DNSError) {
		t.Fatalf("%+v %v", r, err)
	}
	r, err = makeRow(records[3])
	if err != nil || r.GapCount != 1000000 || len(r.Sequence) != 0 || r.CountPerRound != 3 || r.GapSequence != 1 {
		t.Fatalf("%+v %v", r, err)
	}
}

func TestRejectInvalidRecords(t *testing.T) {
	cases := map[string]func([]model.Record){
		"identity":          func(r []model.Record) { r[0].Window.RunID = "not-a-run" },
		"window_id":         func(r []model.Record) { r[0].Window.ID = 0 },
		"node":              func(r []model.Record) { r[0].Window.Node = "invalid node" },
		"wrong_ip":          func(r []model.Record) { r[0].Window.Results[0].IP = netip.MustParseAddr("::1") },
		"order":             func(r []model.Record) { r[0].Window.Results[1].Task.Sequence = 0 },
		"epoch":             func(r []model.Record) { r[0].Window.Results[0].Task.Epoch = 2 },
		"window":            func(r []model.Record) { r[0].Window.Results[0].Task.Window = r[0].Window.Start.Add(-time.Second) },
		"before_epoch":      func(r []model.Record) { r[0].Window.Results[0].SentAt = time.Unix(-1, 0) },
		"far_future":        func(r []model.Record) { r[0].Window.Results[0].SentAt = time.Date(2263, 1, 1, 0, 0, 0, 0, time.UTC) },
		"status":            func(r []model.Record) { r[0].Window.Results[0].Status = 255 },
		"unsent_ok":         func(r []model.Record) { r[0].Window.Results[0].Sent = false },
		"negative_delay":    func(r []model.Record) { r[0].Window.Results[0].ScheduleDelay = -1 },
		"sequence_overflow": func(r []model.Record) { r[3].Gap.Task.Sequence = ^uint64(0) },
		"gap_overlap":       func(r []model.Record) { r[3].Gap.Interval = time.Millisecond },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			r := fixture(0)
			mutate(r)
			ok := true
			for _, record := range r {
				if _, err := makeRow(record); err != nil {
					ok = false
				}
			}
			if ok {
				t.Fatal("invalid records accepted")
			}
		})
	}
}

func TestIdentifierTLSAndErrorRedaction(t *testing.T) {
	for _, name := range []string{"x; DROP DATABASE x", "a.b", "a`b", ""} {
		if _, err := MigrationSQL(name); err == nil {
			t.Fatal("SQL injection accepted")
		}
	}
	c, w := testConfig()
	c.TLS = false
	c.ServerName = "name"
	if writer, err := New(c, w); err == nil {
		writer.Close()
		t.Fatal("TLS options ignored")
	}
	c.ServerName = ""
	c.TLS = true
	c.CAFile = t.TempDir() + "/missing"
	if writer, err := New(c, w); err == nil {
		writer.Close()
		t.Fatal("missing CA accepted")
	}
	secret := "very-sensitive-password"
	err := safeError(context.Background(), "write", fmt.Errorf("server echoed %s", secret))
	if strings.Contains(fmt.Sprintf("%v %+v %#v", err, err, err), secret) {
		t.Fatal("error exposed credential")
	}
}

func TestWriteValidationBeforeConnection(t *testing.T) {
	c, w := testConfig()
	writer, err := New(c, w)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	r := fixture(0)
	if err = writer.Write(context.Background(), "invalid", r); err == nil {
		t.Fatal("invalid batch ID")
	}
	if err = writer.Write(context.Background(), strings.Repeat("a", 32), append(r, r[0])); err == nil || strings.Contains(err.Error(), "clickhouse") {
		t.Fatal("duplicate batch reached connection", err)
	}
}

func compareRows(t *testing.T, got, want row) {
	t.Helper()
	// JSON normalizes IP and UTC wall-time representations; compare arrays with
	// nil normalized because Native empty arrays decode as nonnil empty slices.
	normalize := func(r *row) {
		if len(r.Sequence) == 0 {
			r.Sequence = nil
		}
		if len(r.PlannedOffsetNS) == 0 {
			r.PlannedOffsetNS = nil
		}
		if len(r.SendOffsetNS) == 0 {
			r.SendOffsetNS = nil
		}
		if len(r.RTTUS) == 0 {
			r.RTTUS = nil
		}
		if len(r.Status) == 0 {
			r.Status = nil
		}
		if len(r.Sent) == 0 {
			r.Sent = nil
		}
		if len(r.ScheduleDelayNS) == 0 {
			r.ScheduleDelayNS = nil
		}
	}
	normalize(&got)
	normalize(&want)
	a, _ := json.Marshal(got)
	b, _ := json.Marshal(want)
	if string(a) != string(b) {
		t.Fatalf("stored record mismatch\ngot  %s\nwant %s", a, b)
	}
}
