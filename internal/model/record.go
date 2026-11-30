package model

import (
	"errors"
	"math"
	"time"
)

// Record is the ownership-transfer envelope between the engine and persistence.
// Exactly one payload is populated. The receiving layer must bound its queue and
// retain payload identities for retry. An envelope alone provides no durability.
type Record struct {
	Window *Window      `json:"window,omitempty"`
	Gap    *Gap         `json:"gap,omitempty"`
	Clock  *ClockChange `json:"clock,omitempty"`
}

// Bounds describes the affected planned slots, including compact missing ranges.
// Engine-created gaps have already passed the collector's overflow checks.
func (r Record) Bounds() (first, last time.Time, slots uint64, err error) {
	kinds := 0
	if r.Window != nil {
		kinds++
	}
	if r.Gap != nil {
		kinds++
	}
	if r.Clock != nil {
		kinds++
	}
	if kinds != 1 {
		return first, last, 0, errors.New("record must contain exactly one payload")
	}
	if w := r.Window; w != nil {
		if len(w.Results) == 0 {
			return first, last, 0, errors.New("empty window")
		}
		first = w.Results[0].Task.Planned
		last = first
		for _, s := range w.Results {
			if s.Task.Planned.Before(first) {
				first = s.Task.Planned
			}
			if s.Task.Planned.After(last) {
				last = s.Task.Planned
			}
		}
		return first, last, uint64(len(w.Results)), nil
	}
	if g := r.Gap; g != nil {
		if g.Count == 0 || g.Interval <= 0 || g.Interval > 24*time.Hour {
			return first, last, 0, errors.New("empty gap")
		}
		first = g.Task.Planned
		if g.Mode == "continuous" {
			if g.Count-1 > uint64(math.MaxInt64)/uint64(g.Interval) {
				return first, last, 0, errors.New("gap duration overflows")
			}
			last = first.Add(time.Duration(g.Count-1) * g.Interval)
		} else if g.Mode == "burst" && g.CountPerRound > 0 && g.CountPerRound <= 65535 && g.PacketInterval > 0 && g.PacketInterval <= time.Minute {
			index := g.Task.Sequence % uint64(g.CountPerRound)
			if g.Count-1 > math.MaxUint64-index {
				return first, last, 0, errors.New("gap count overflows")
			}
			end := index + g.Count - 1
			rounds := end / uint64(g.CountPerRound)
			if rounds > uint64(math.MaxInt64)/uint64(g.Interval) {
				return first, last, 0, errors.New("gap duration overflows")
			}
			value := rounds*uint64(g.Interval) + (end%uint64(g.CountPerRound))*uint64(g.PacketInterval)
			initial := index * uint64(g.PacketInterval)
			if value > math.MaxInt64 || value < initial {
				return first, last, 0, errors.New("invalid gap duration")
			}
			delta := time.Duration(value - initial)
			last = first.Add(delta)
		} else {
			return first, last, 0, errors.New("invalid gap mode")
		}
		return first, last, g.Count, nil
	}
	first, last = r.Clock.Previous, r.Clock.Current
	if first.After(last) {
		first, last = last, first
	}
	return first, last, 0, nil
}
