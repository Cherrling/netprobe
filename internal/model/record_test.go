package model

import (
	"math"
	"testing"
	"time"
)

func TestRecordBounds(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	r := Record{Window: &Window{Results: []Result{{Task: Task{Planned: start.Add(time.Second)}}, {Task: Task{Planned: start}}}}}
	first, last, count, err := r.Bounds()
	if err != nil || count != 2 || first != start || last != start.Add(time.Second) {
		t.Fatal(first, last, count, err)
	}
	r = Record{Gap: &Gap{Task: Task{Planned: start}, Count: 1000000, Mode: "continuous", Interval: time.Second}}
	first, last, count, err = r.Bounds()
	if err != nil || count != 1000000 || last.Sub(first) != 999999*time.Second {
		t.Fatal(first, last, count, err)
	}
	r = Record{Gap: &Gap{Task: Task{Planned: start.Add(100 * time.Millisecond), Sequence: 1}, Count: 5, Mode: "burst", Interval: time.Second, PacketInterval: 100 * time.Millisecond, CountPerRound: 3}}
	first, last, count, err = r.Bounds()
	if err != nil || count != 5 || last != start.Add(1200*time.Millisecond) {
		t.Fatal(first, last, count, err)
	}
	r = Record{Clock: &ClockChange{Previous: start, Current: start.Add(-time.Hour)}}
	first, last, count, err = r.Bounds()
	if err != nil || count != 0 || first != start.Add(-time.Hour) || last != start {
		t.Fatal(first, last, count, err)
	}
	for _, r := range []Record{
		{}, {Window: &Window{}}, {Window: &Window{}, Gap: &Gap{}},
		{Gap: &Gap{Mode: "continuous", Count: math.MaxUint64, Interval: time.Second}},
		{Gap: &Gap{Mode: "burst", Count: math.MaxUint64, Interval: time.Second, PacketInterval: time.Second, CountPerRound: 3, Task: Task{Sequence: 2}}},
	} {
		if _, _, _, err := r.Bounds(); err == nil {
			t.Fatal("invalid/overflowing record accepted")
		}
	}
}
