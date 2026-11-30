package scheduler

import (
	"strconv"
	"testing"
	"time"

	"netprobe/internal/config"
)

var start = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func continuous() config.Target {
	return config.Target{Options: config.Options{Mode: "continuous", Interval: time.Second, Window: 10 * time.Second, Timeout: 2 * time.Second}}
}
func burst() config.Target {
	return config.Target{Options: config.Options{Mode: "burst", Interval: 10 * time.Second, Count: 3, PacketInterval: 100 * time.Millisecond, Timeout: time.Second}}
}
func planner(t testing.TB, targets []config.Target, at time.Time) *Planner {
	t.Helper()
	p, err := New(targets, at)
	if err != nil {
		t.Fatal(err)
	}
	return p
}
func poll(t testing.TB, p *Planner, wall time.Time, elapsed time.Duration) []Event {
	t.Helper()
	var events []Event
	if err := p.Poll(wall, elapsed, func(e Event) { events = append(events, e) }); err != nil {
		t.Fatal(err)
	}
	return events
}
func TestFixedRateAndWindows(t *testing.T) {
	p := planner(t, []config.Target{continuous()}, start)
	for i := 0; i < 25; i++ {
		d := time.Duration(i)*time.Second + 7*time.Millisecond
		es := poll(t, p, start.Add(d), d)
		if len(es) != 1 || es[0].Kind != Dispatch || es[0].Task.Sequence != uint64(i) || es[0].Delay != 7*time.Millisecond {
			t.Fatalf("tick %d: %+v", i, es)
		}
		task := es[0].Task
		if !task.Planned.Equal(start.Add(time.Duration(i)*time.Second)) || !task.Window.Equal(start.Add(time.Duration(i/10)*10*time.Second)) {
			t.Fatal("drift or wrong window", task)
		}
		if p.Next() != time.Duration(i+1)*time.Second {
			t.Fatal("deadline drift")
		}
	}
}
func TestStartupDoesNotInventOldSlots(t *testing.T) {
	p := planner(t, []config.Target{continuous()}, start.Add(1500*time.Millisecond))
	if p.Next() != 500*time.Millisecond {
		t.Fatal(p.Next())
	}
	if es := poll(t, p, start.Add(1900*time.Millisecond), 400*time.Millisecond); len(es) != 0 {
		t.Fatal(es)
	}
	es := poll(t, p, start.Add(2*time.Second), 500*time.Millisecond)
	if len(es) != 1 || es[0].Task.Sequence != 0 || !es[0].Task.Planned.Equal(start.Add(2*time.Second)) || !es[0].Task.Window.Equal(start) {
		t.Fatal(es)
	}
}
func TestBurstCadenceAndIdle(t *testing.T) {
	p := planner(t, []config.Target{burst()}, start)
	for _, ms := range []int{0, 100, 200, 10000, 10100, 10200} {
		d := time.Duration(ms) * time.Millisecond
		es := poll(t, p, start.Add(d), d)
		if len(es) != 1 || es[0].Kind != Dispatch {
			t.Fatal(es)
		}
		if !es[0].Task.Window.Equal(start.Add(time.Duration(ms/10000) * 10 * time.Second)) {
			t.Fatal("round window", es)
		}
	}
	if p.Next() != 20*time.Second {
		t.Fatal("wrong next round", p.Next())
	}
}
func TestPauseCompactsMissedSlots(t *testing.T) {
	for _, tc := range []struct {
		target  config.Target
		elapsed time.Duration
		missed  uint64
		send    bool
	}{
		{continuous(), 24 * time.Hour, 86400, true},
		{burst(), 25 * time.Second, 9, false},
		{burst(), 20*time.Second + 150*time.Millisecond, 7, true},
	} {
		p := planner(t, []config.Target{tc.target}, start)
		es := poll(t, p, start.Add(tc.elapsed), tc.elapsed)
		want := 1
		if tc.send {
			want = 2
		}
		if len(es) != want || es[0].Kind != Missed || es[0].Count != tc.missed || es[0].Task.Sequence != 0 {
			t.Fatal(es)
		}
		if tc.send && (es[1].Kind != Dispatch || es[1].Task.Sequence != tc.missed) {
			t.Fatal(es)
		}
		if p.Next() <= tc.elapsed {
			t.Fatal("still replaying expired work")
		}
	}
}
func TestMultipleTargetsAndNoCompletionDependency(t *testing.T) {
	targets := []config.Target{continuous(), burst(), continuous()}
	targets[2].Interval = 100 * time.Millisecond
	p := planner(t, targets, start)
	if es := poll(t, p, start, 0); len(es) != 3 {
		t.Fatal(es)
	}
	// No response or completion is provided between calls; scheduling still advances.
	es := poll(t, p, start.Add(time.Second), time.Second)
	sent, missed := 0, uint64(0)
	for _, e := range es {
		if e.Kind == Dispatch {
			sent++
		} else {
			missed += e.Count
		}
	}
	if sent != 2 || missed != 11 {
		t.Fatalf("sent=%d missed=%d events=%+v", sent, missed, es)
	}
}
func TestClockStepsResetEpoch(t *testing.T) {
	for _, jump := range []time.Duration{-time.Hour, time.Hour} {
		p := planner(t, []config.Target{continuous()}, start)
		poll(t, p, start, 0)
		wall := start.Add(time.Second + jump)
		es := poll(t, p, wall, time.Second)
		if len(es) != 3 || es[0].Kind != Missed || es[0].Count != 1 || es[1].Kind != ClockReset || es[2].Kind != Dispatch {
			t.Fatal(es)
		}
		if es[0].Task.Epoch != 0 || es[2].Task.Epoch != 1 || es[2].Task.Sequence != 0 || !es[2].Task.Planned.Equal(wall) {
			t.Fatal("clock epoch identity", es)
		}
	}
}
func TestClockSlewAndInvalidObservation(t *testing.T) {
	p := planner(t, []config.Target{continuous()}, start)
	poll(t, p, start, 0)
	es := poll(t, p, start.Add(time.Second+time.Millisecond), time.Second)
	if len(es) != 1 || es[0].Task.Epoch != 0 || es[0].Delay != 0 {
		t.Fatal("small slew changed monotonic cadence", es)
	}
	if err := p.Poll(start, 0, func(Event) {}); err == nil {
		t.Fatal("backwards elapsed accepted")
	}
	if err := p.Poll(start, 2*time.Second, nil); err == nil {
		t.Fatal("nil callback accepted")
	}
}
func TestInvalidSettings(t *testing.T) {
	if _, err := New(nil, start); err == nil {
		t.Fatal("empty plan accepted")
	}
	for _, mutate := range []func(*config.Target){
		func(t *config.Target) { t.Interval = 0 }, func(t *config.Target) { t.Mode = "other" },
		func(t *config.Target) { t.Window = 500 * time.Millisecond },
		func(t *config.Target) { t.Mode = "burst"; t.Count = 65535; t.PacketInterval = time.Minute },
	} {
		target := continuous()
		mutate(&target)
		if _, err := New([]config.Target{target}, start); err == nil {
			t.Fatal("bad target accepted")
		}
	}
}
func BenchmarkPlanner(b *testing.B) {
	for _, n := range []int{10, 100, 1000, 10000} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			targets := make([]config.Target, n)
			for i := range targets {
				targets[i] = continuous()
			}
			p := planner(b, targets, start)
			emit := func(Event) {}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				d := time.Duration(i) * time.Second
				if err := p.Poll(start.Add(d), d, emit); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// Compare every planned slot against an independently enumerated reference while
// varying poll delays. This exercises heap interleaving, skipped ranges and idle
// gaps without sleeping or relying on operating-system scheduling.
func TestIrregularPollingConservesEverySlot(t *testing.T) {
	targets := []config.Target{continuous(), burst(), continuous(), burst()}
	targets[2].Interval = 100 * time.Millisecond
	targets[3].Count = 1
	p := planner(t, targets, start)
	planned := make([][]time.Duration, len(targets))
	for i, target := range targets {
		for round := time.Duration(0); round <= time.Minute; round += target.Interval {
			count := 1
			if target.Mode == "burst" {
				count = target.Count
			}
			for sample := 0; sample < count; sample++ {
				planned[i] = append(planned[i], round+time.Duration(sample)*target.PacketInterval)
			}
		}
	}
	seen := make([]uint64, len(targets))
	for elapsed, step := time.Duration(0), 0; elapsed <= time.Minute; step++ {
		events := poll(t, p, start.Add(elapsed), elapsed)
		for _, e := range events {
			if e.Kind == ClockReset {
				t.Fatal("unexpected reset")
			}
			target := e.Task.Target
			if e.Task.Sequence != seen[target] || e.Count == 0 {
				t.Fatal("duplicate or unaccounted slot", e, seen)
			}
			if !e.Task.Planned.Equal(start.Add(planned[target][seen[target]])) {
				t.Fatal("wrong range start", e)
			}
			for j := uint64(0); j < e.Count; j++ {
				at := planned[target][seen[target]+j]
				if at > elapsed {
					t.Fatal("future slot consumed", e)
				}
				if e.Kind == Dispatch {
					if e.Count != 1 || e.Delay != elapsed-at {
						t.Fatal("dispatch timestamp/delay", e)
					}
				}
			}
			seen[target] += e.Count
		}
		for i := range targets {
			if int(seen[i]) < len(planned[i]) && planned[i][seen[i]] <= elapsed {
				t.Fatal("due slot unaccounted", i, elapsed)
			}
		}
		elapsed += time.Duration((step*73)%1300+1) * time.Millisecond
	}
}
