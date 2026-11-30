package collector

import (
	"encoding/json"
	"errors"
	"math"
	"net/netip"
	"testing"
	"time"

	"netprobe/internal/config"
	"netprobe/internal/model"
	"netprobe/internal/scheduler"
)

var start = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
var ipA = netip.MustParseAddr("192.0.2.1")
var ipB = netip.MustParseAddr("2001:db8::1")

func target() config.Target {
	return config.Target{ID: "target", Host: "example.test", Protocol: "icmp", Options: config.Options{Mode: "continuous", Interval: time.Second, Window: 10 * time.Second}}
}
func collector(t *testing.T, capacity int) *Collector {
	t.Helper()
	c, err := New(config.Node{ID: "node", Region: "test"}, []config.Target{target()}, capacity)
	if err != nil {
		t.Fatal(err)
	}
	return c
}
func task(sequence uint64) model.Task {
	at := start.Add(time.Duration(sequence) * time.Second)
	return model.Task{Sequence: sequence, Planned: at, Window: at.Truncate(10 * time.Second)}
}
func result(task model.Task, ip netip.Addr) model.Result {
	return model.Result{Task: task, IP: ip, Sent: true, SentAt: task.Planned.Add(time.Millisecond), RTT: 2 * time.Millisecond, Status: model.OK}
}
func reserve(t *testing.T, c *Collector, q model.Task, ip netip.Addr) {
	t.Helper()
	if err := c.Reserve(q, ip); err != nil {
		t.Fatal(err)
	}
}
func complete(t *testing.T, c *Collector, r model.Result) {
	t.Helper()
	if err := c.Complete(r); err != nil {
		t.Fatal(err)
	}
}
func TestSealingOutOfOrderAndDuplicate(t *testing.T) {
	c := collector(t, 10)
	a, b := task(0), task(1)
	reserve(t, c, a, ipA)
	reserve(t, c, b, ipA)
	complete(t, c, result(b, ipA))
	c.Advance(start.Add(10 * time.Second))
	if _, ok := c.Take(); ok {
		t.Fatal("window finalized before pending result")
	}
	complete(t, c, result(a, ipA))
	w, ok := c.Take()
	if !ok || len(w.Results) != 2 || w.Results[0].Task.Sequence != 0 || w.Results[1].Task.Sequence != 1 || w.IP != ipA || len(w.RunID) != 32 || w.Node != "node" || w.Region != "test" {
		t.Fatal(w)
	}
	if err := c.Complete(result(a, ipA)); !errors.Is(err, ErrUnknown) {
		t.Fatal("duplicate completion accepted", err)
	}
	if c.Pending() != 0 || c.BufferedSamples() != 0 {
		t.Fatal("collector retained completed state")
	}
}
func TestIPAddressSplittingAndUnknownDNS(t *testing.T) {
	c := collector(t, 4)
	for i, ip := range []netip.Addr{ipA, ipB, ipA, {}} {
		q := task(uint64(i))
		reserve(t, c, q, ip)
		r := result(q, ip)
		if !ip.IsValid() {
			r = model.Result{Task: q, Status: model.DNSError}
		}
		complete(t, c, r)
	}
	c.Close()
	rows := map[netip.Addr]model.Window{}
	for {
		w, ok := c.Take()
		if !ok {
			break
		}
		rows[w.IP] = w
	}
	if len(rows) != 3 || len(rows[ipA].Results) != 2 || len(rows[ipB].Results) != 1 || rows[netip.Addr{}].Results[0].Status != model.DNSError {
		t.Fatal(rows)
	}
	for ip, w := range rows {
		for _, r := range w.Results {
			if r.IP != ip {
				t.Fatal("mixed IP row")
			}
		}
	}
}
func TestBoundsAndCompactGaps(t *testing.T) {
	c := collector(t, 1)
	reserve(t, c, task(0), ipA)
	complete(t, c, result(task(0), ipA))
	if err := c.Reserve(task(1), ipA); !errors.Is(err, ErrFull) {
		t.Fatal(err)
	}
	gap, err := c.Missing(task(1), 1000000)
	if err != nil {
		t.Fatal(err)
	}
	if gap.Count != 1000000 || gap.Task.Sequence != 1 || c.BufferedSamples() != 1 {
		t.Fatal("gap was expanded", gap)
	}
	c.Advance(start.Add(20 * time.Second))
	w, ok := c.Take()
	if !ok {
		t.Fatal("no completed window")
	}
	if gap.RunID != w.RunID || gap.ID == w.ID {
		t.Fatal("unstable/duplicate identity")
	}
	reserve(t, c, task(1000001), ipB)
	if c.BufferedSamples() != 1 {
		t.Fatal("capacity not released")
	}
}
func TestInvalidResultsAndTimeline(t *testing.T) {
	c := collector(t, 10)
	if c.Reserve(task(1), ipA) == nil {
		t.Fatal("unaccounted initial gap")
	}
	reserve(t, c, task(0), ipA)
	for _, r := range []model.Result{result(task(0), ipB), result(task(2), ipA)} {
		if c.Complete(r) == nil {
			t.Fatal("unregistered/wrong-IP result accepted")
		}
	}
	moved := task(0)
	moved.Planned = moved.Planned.Add(time.Millisecond)
	if c.Complete(result(moved, ipA)) == nil {
		t.Fatal("wrong timestamp result accepted")
	}
	bad := task(1)
	bad.Planned = bad.Planned.Add(time.Second)
	if c.Reserve(bad, ipA) == nil {
		t.Fatal("sequence/time mismatch accepted")
	}
	if _, err := c.Missing(task(1), math.MaxUint64); err == nil {
		t.Fatal("overflowing gap accepted")
	}
	if _, err := c.Missing(task(1), uint64(math.MaxInt64)); err == nil {
		t.Fatal("time span overflow accepted")
	}
	if c.Pending() != 1 {
		t.Fatal("invalid input mutated pending state")
	}
	complete(t, c, result(task(0), ipA))
	c.Close()
	if c.Reserve(task(1), ipA) == nil {
		t.Fatal("closed collector accepted reservation")
	}
}
func TestClockResetAndPartialShutdown(t *testing.T) {
	c := collector(t, 4)
	old := task(0)
	reserve(t, c, old, ipA)
	reset, err := c.NewEpoch(1, start, start.Add(-time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	newer := task(0)
	newer.Epoch = 1
	newer.Planned = start.Add(-time.Hour)
	newer.Window = newer.Planned
	reserve(t, c, newer, ipB)
	complete(t, c, result(newer, ipB))
	if _, ok := c.Take(); ok {
		t.Fatal("unsealed new window emitted")
	}
	c.Close()
	w, ok := c.Take()
	if !ok || w.Epoch != 1 {
		t.Fatal("partial shutdown window missing")
	}
	cancelled := model.Result{Task: old, IP: ipA, Sent: true, SentAt: start, Status: model.Cancelled}
	complete(t, c, cancelled)
	previous, ok := c.Take()
	if !ok || previous.Epoch != 0 || previous.Results[0].Status != model.Cancelled {
		t.Fatal("old in-flight window lost")
	}
	if previous.RunID != w.RunID || reset.RunID != w.RunID || previous.ID == w.ID || reset.ID == w.ID {
		t.Fatal("record identity collision")
	}
	if c.Pending() != 0 || c.BufferedSamples() != 0 {
		t.Fatal("shutdown not drained")
	}
}
func TestBurstWindowsAndSerialization(t *testing.T) {
	spec := target()
	spec.Mode = "burst"
	spec.Count = 3
	spec.PacketInterval = 100 * time.Millisecond
	spec.Interval = 10 * time.Second
	c, err := New(config.Node{ID: "n"}, []config.Target{spec}, 4)
	if err != nil {
		t.Fatal(err)
	}
	q := model.Task{Planned: start, Window: start}
	reserve(t, c, q, ipA)
	r := result(q, ipA)
	r.SentAt = start.Add(-time.Millisecond)
	r.RTT = 0
	complete(t, c, r)
	q.Sequence = 1
	q.Planned = start.Add(100 * time.Millisecond)
	gap, err := c.Missing(q, 2)
	if err != nil {
		t.Fatal(err)
	}
	c.Advance(start.Add(300 * time.Millisecond))
	w, ok := c.Take()
	if !ok {
		t.Fatal("burst not sealed")
	}
	data, err := json.Marshal(w)
	if err != nil {
		t.Fatal(err)
	}
	var restored model.Window
	if err = json.Unmarshal(data, &restored); err != nil {
		t.Fatal(err)
	}
	if restored.RunID != w.RunID || restored.ID != w.ID || restored.Results[0].RTT != 0 || !restored.Results[0].SentAt.Equal(r.SentAt) {
		t.Fatal("raw timing/identity lost")
	}
	if gap.CountPerRound != 3 || gap.PacketInterval != 100*time.Millisecond {
		t.Fatal(gap)
	}
	// Taking a window transfers ownership; later collection cannot mutate it.
	q.Sequence = 3
	q.Planned = start.Add(10 * time.Second)
	q.Window = q.Planned
	reserve(t, c, q, ipB)
	complete(t, c, result(q, ipB))
	c.Close()
	c.Take()
	if len(w.Results) != 1 || w.IP != ipA {
		t.Fatal("finalized window changed")
	}
}

func TestPlannerCollectorAcrossPauseAndClockReset(t *testing.T) {
	targets := []config.Target{target(), target()}
	targets[1].ID = "burst"
	targets[1].Mode = "burst"
	targets[1].Count = 3
	targets[1].PacketInterval = 100 * time.Millisecond
	targets[1].Interval = 10 * time.Second
	targets[1].Timeout = time.Second
	c, err := New(config.Node{ID: "n"}, targets, 100)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := scheduler.New(targets, start)
	if err != nil {
		t.Fatal(err)
	}
	ids := map[uint64]bool{}
	mark := func(id uint64) {
		t.Helper()
		if ids[id] {
			t.Fatal("duplicate record ID", id)
		}
		ids[id] = true
	}
	var inflight []model.Result
	dispatched, stored, resets := 0, 0, 0
	drain := func() {
		for {
			w, ok := c.Take()
			if !ok {
				return
			}
			mark(w.ID)
			stored += len(w.Results)
			for _, r := range w.Results {
				if r.IP != w.IP {
					t.Fatal("mixed actual IPs")
				}
			}
		}
	}
	for _, elapsed := range []time.Duration{0, 100 * time.Millisecond, time.Second, 3 * time.Second, 5 * time.Second, 6 * time.Second, 20 * time.Second} {
		wall := start.Add(elapsed)
		if elapsed >= 5*time.Second {
			wall = wall.Add(-time.Hour)
		}
		err := plan.Poll(wall, elapsed, func(e scheduler.Event) {
			switch e.Kind {
			case scheduler.Missed:
				g, err := c.Missing(e.Task, e.Count)
				if err != nil {
					t.Fatal(err)
				}
				mark(g.ID)
			case scheduler.ClockReset:
				change, err := c.NewEpoch(e.Epoch, e.PreviousWall, e.Wall)
				if err != nil {
					t.Fatal(err)
				}
				mark(change.ID)
				resets++
			case scheduler.Dispatch:
				ip := ipA
				if e.Task.Sequence%2 != 0 {
					ip = ipB
				}
				reserve(t, c, e.Task, ip)
				inflight = append(inflight, result(e.Task, ip))
				dispatched++
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		c.Advance(wall)
		if len(inflight) > 2 {
			for i := len(inflight) - 1; i >= 0; i-- {
				complete(t, c, inflight[i])
			}
			inflight = nil
		}
		drain()
	}
	c.Close()
	for i := len(inflight) - 1; i >= 0; i-- {
		complete(t, c, inflight[i])
	}
	drain()
	if stored != dispatched || resets != 1 || c.Pending() != 0 || c.BufferedSamples() != 0 {
		t.Fatal("pipeline lost data", stored, dispatched, resets)
	}
}
