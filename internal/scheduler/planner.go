// Package scheduler implements a fixed-rate plan with one heap entry per target.
// The caller owns the clock/timer and must keep event handling nonblocking.
package scheduler

import (
	"container/heap"
	"errors"
	"math"
	"time"

	"netprobe/internal/config"
	"netprobe/internal/model"
)

const clockStepTolerance = 250 * time.Millisecond

type Kind uint8

const (
	Dispatch Kind = iota
	Missed
	ClockReset
)

// Missed covers Count consecutive sequence numbers starting at Task. This is a
// compact NOT_SENT range, not a network loss. Reconstruct timestamps using the
// target's interval/count/packet_interval; never expand a years-long pause in RAM.
// ClockReset has no task and records the wall-clock discontinuity explicitly.
type Event struct {
	Kind         Kind
	Epoch        uint64 // New epoch on ClockReset; tasks carry their own epoch.
	Task         model.Task
	Count        uint64
	Delay        time.Duration
	PreviousWall time.Time
	Wall         time.Time
}
type entry struct {
	target       int
	options      config.Options
	first        time.Time
	firstElapsed time.Duration
	sequence     uint64
	due          time.Duration
}
type queue []*entry

func (q queue) Len() int { return len(q) }
func (q queue) Less(i, j int) bool {
	if q[i].due == q[j].due {
		return q[i].target < q[j].target
	}
	return q[i].due < q[j].due
}
func (q queue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *queue) Push(v any)   { *q = append(*q, v.(*entry)) }
func (q *queue) Pop() any     { old := *q; v := old[len(old)-1]; *q = old[:len(old)-1]; return v }

type Planner struct {
	entries     queue
	epoch       uint64
	lastWall    time.Time
	lastElapsed time.Duration
}

// New starts at the first UTC interval boundary at or after start. No operation
// is invented for the part of a logical window before process startup.
func New(targets []config.Target, start time.Time) (*Planner, error) {
	if start.IsZero() || len(targets) == 0 {
		return nil, errors.New("scheduler needs start time and targets")
	}
	p := &Planner{lastWall: start.Round(0).UTC()}
	for i, t := range targets {
		o := t.Options
		if o.Interval < 10*time.Millisecond || o.Interval > 24*time.Hour || o.Interval%time.Microsecond != 0 {
			return nil, errors.New("invalid scheduler interval")
		}
		switch o.Mode {
		case "continuous":
			if o.Window < o.Interval || o.Window > time.Hour || o.Window%o.Interval != 0 || o.Window/o.Interval > 65535 {
				return nil, errors.New("invalid continuous window")
			}
		case "burst":
			if o.Count < 1 || o.Count > 65535 || o.PacketInterval < 10*time.Millisecond || o.PacketInterval > time.Minute || o.Timeout <= 0 || o.Timeout > time.Minute {
				return nil, errors.New("invalid burst settings")
			}
			span := time.Duration(o.Count-1)*o.PacketInterval + o.Timeout
			if span > o.Interval || span > time.Hour {
				return nil, errors.New("overlapping burst")
			}
		default:
			return nil, errors.New("invalid scheduler mode")
		}
		e := &entry{target: i, options: o}
		e.reset(p.lastWall, 0)
		p.entries = append(p.entries, e)
	}
	heap.Init(&p.entries)
	return p, nil
}

// Next returns the next deadline on the monotonic elapsed axis passed to Poll.
// The runtime should also wake at least once per second to detect clock steps.
func (p *Planner) Next() time.Duration { return p.entries[0].due }

// Poll takes separate wall and monotonic elapsed clocks so tests can model NTP
// steps and suspend without sleeps. A runtime supplies time.Now() and now.Sub(start).
// At most one current operation per target is dispatched; older slots become a
// compact Missed event. Deadlines advance from the plan, never from completions.
func (p *Planner) Poll(wall time.Time, elapsed time.Duration, emit func(Event)) error {
	if wall.IsZero() || elapsed < p.lastElapsed || elapsed < 0 || elapsed > time.Duration(math.MaxInt64)-48*time.Hour || emit == nil {
		return errors.New("invalid scheduler observation")
	}
	wall = wall.Round(0).UTC()
	wallDelta := wall.Sub(p.lastWall)
	monoDelta := elapsed - p.lastElapsed
	// Compare rather than subtract durations, which could overflow on extreme input.
	stepped := wallDelta < monoDelta-clockStepTolerance || wallDelta > monoDelta+clockStepTolerance
	if stepped {
		// Account for elapsed deadlines on the old axis without transmitting stale work.
		p.drain(elapsed, false, emit)
		p.epoch++
		emit(Event{Kind: ClockReset, Epoch: p.epoch, PreviousWall: p.lastWall, Wall: wall})
		for _, e := range p.entries {
			e.reset(wall, elapsed)
		}
		heap.Init(&p.entries)
	}
	p.lastWall = wall
	p.lastElapsed = elapsed
	p.drain(elapsed, true, emit)
	return nil
}
func (p *Planner) drain(elapsed time.Duration, send bool, emit func(Event)) {
	for p.entries[0].due <= elapsed {
		e := p.entries[0]
		delta := elapsed - e.firstElapsed
		o := e.options
		latest := uint64(delta / o.Interval)
		spacing := o.Interval
		if o.Mode == "burst" {
			index := uint64((delta % o.Interval) / o.PacketInterval)
			if index >= uint64(o.Count) {
				index = uint64(o.Count - 1)
			}
			latest = latest*uint64(o.Count) + index
			spacing = o.PacketInterval
		}
		age := elapsed - e.deadline(latest)
		dispatch := send && age < spacing
		skipped := latest - e.sequence
		if !dispatch {
			skipped++
		}
		first := e.sequence
		e.sequence = latest + 1
		e.due = e.deadline(e.sequence)
		heap.Fix(&p.entries, 0)
		if skipped > 0 {
			emit(Event{Kind: Missed, Task: e.task(first, p.epoch), Count: skipped})
		}
		if dispatch {
			emit(Event{Kind: Dispatch, Task: e.task(latest, p.epoch), Count: 1, Delay: age})
		}
	}
}
func (e *entry) reset(wall time.Time, elapsed time.Duration) {
	first := wall.Truncate(e.options.Interval)
	if first.Before(wall) {
		first = first.Add(e.options.Interval)
	}
	e.first = first
	e.firstElapsed = elapsed + first.Sub(wall)
	e.sequence = 0
	e.due = e.firstElapsed
}
func (e *entry) offset(sequence uint64) time.Duration {
	if e.options.Mode == "continuous" {
		return time.Duration(sequence) * e.options.Interval
	}
	return time.Duration(sequence/uint64(e.options.Count))*e.options.Interval + time.Duration(sequence%uint64(e.options.Count))*e.options.PacketInterval
}
func (e *entry) deadline(sequence uint64) time.Duration { return e.firstElapsed + e.offset(sequence) }
func (e *entry) task(sequence, epoch uint64) model.Task {
	planned := e.first.Add(e.offset(sequence))
	window := planned.Truncate(e.options.Window)
	if e.options.Mode == "burst" {
		window = e.first.Add(time.Duration(sequence/uint64(e.options.Count)) * e.options.Interval)
	}
	return model.Task{Target: e.target, Epoch: epoch, Sequence: sequence, Planned: planned, Window: window}
}
