// Package collector reserves planned slots and seals immutable IP-specific windows.
// All methods run on the runtime loop's goroutine; this package owns no goroutines.
package collector

import (
	"container/heap"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"math"
	"net/netip"
	"time"

	"netprobe/internal/config"
	"netprobe/internal/model"
)

var (
	ErrFull     = errors.New("collector sample capacity exhausted")
	ErrSequence = errors.New("task sequence is duplicate, stale or has an unaccounted gap")
	ErrUnknown  = errors.New("result does not match a pending reservation")
)

type taskKey struct {
	target          int
	epoch, sequence uint64
}
type windowKey struct {
	target int
	epoch  uint64
	start  time.Time
	ip     netip.Addr
}
type cursor struct {
	epoch, last uint64
	seen        bool
	origin      time.Time
}
type reservation struct {
	task   model.Task
	window *window
	slot   int
}
type window struct {
	key     windowKey
	value   model.Window
	end     time.Time
	pending int
	sealed  bool
	index   int
}
type deadlines []*window

func (h deadlines) Len() int           { return len(h) }
func (h deadlines) Less(i, j int) bool { return h[i].end.Before(h[j].end) }
func (h deadlines) Swap(i, j int)      { h[i], h[j] = h[j], h[i]; h[i].index = i; h[j].index = j }
func (h *deadlines) Push(v any)        { w := v.(*window); w.index = len(*h); *h = append(*h, w) }
func (h *deadlines) Pop() any {
	old := *h
	w := old[len(old)-1]
	old[len(old)-1] = nil
	*h = old[:len(old)-1]
	w.index = -1
	return w
}

type Collector struct {
	runID          string
	nextID         uint64
	node           config.Node
	targets        []config.Target
	cursors        []cursor
	groups         map[windowKey]*window
	pending        map[taskKey]reservation
	deadlines      deadlines
	ready          []model.Window
	samples, limit int
	minimumEpoch   uint64
	closed         bool
	watermark      time.Time
}

func New(node config.Node, targets []config.Target, maxSamples int) (*Collector, error) {
	if node.ID == "" || len(targets) == 0 || maxSamples < 1 {
		return nil, errors.New("invalid collector settings")
	}
	for _, t := range targets {
		if t.ID == "" || t.Interval <= 0 || t.Interval > 24*time.Hour {
			return nil, errors.New("invalid collector target")
		}
		if (t.Mode != "continuous" && t.Mode != "burst") || (t.Mode == "continuous" && t.Window <= 0) || (t.Mode == "burst" && (t.Count < 1 || t.Count > 65535 || t.PacketInterval <= 0 || t.PacketInterval > time.Minute)) {
			return nil, errors.New("invalid collector window settings")
		}
	}
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	return &Collector{runID: hex.EncodeToString(nonce[:]), node: node, targets: append([]config.Target{}, targets...), cursors: make([]cursor, len(targets)), groups: make(map[windowKey]*window), pending: make(map[taskKey]reservation), limit: maxSamples}, nil
}
func (c *Collector) checkTask(task model.Task, count uint64) error {
	if c.closed || task.Target < 0 || task.Target >= len(c.targets) || task.Planned.IsZero() || task.Window.IsZero() || task.Window.After(task.Planned) || count == 0 || count-1 > math.MaxUint64-task.Sequence || task.Epoch != c.minimumEpoch {
		return ErrSequence
	}
	t := c.targets[task.Target]
	offset, ok := plannedOffset(t, task.Sequence)
	if !ok {
		return ErrSequence
	}
	if _, ok := plannedOffset(t, task.Sequence+count-1); !ok {
		return ErrSequence
	}
	if t.Mode == "continuous" {
		if !task.Planned.Truncate(t.Window).Equal(task.Window) || !task.Planned.Truncate(t.Interval).Equal(task.Planned) {
			return ErrSequence
		}
	} else if !task.Window.Add(time.Duration(task.Sequence%uint64(t.Count)) * t.PacketInterval).Equal(task.Planned) {
		return ErrSequence
	}
	cur := c.cursors[task.Target]
	if cur.seen {
		if task.Epoch < cur.epoch {
			return ErrSequence
		}
		if task.Epoch == cur.epoch && (cur.last == math.MaxUint64 || task.Sequence != cur.last+1 || !cur.origin.Add(offset).Equal(task.Planned)) {
			return ErrSequence
		}
	}
	if (!cur.seen || task.Epoch > cur.epoch) && task.Sequence != 0 {
		return ErrSequence
	}
	return nil
}
func plannedOffset(t config.Target, sequence uint64) (time.Duration, bool) {
	rounds, index := sequence, uint64(0)
	if t.Mode == "burst" {
		rounds = sequence / uint64(t.Count)
		index = sequence % uint64(t.Count)
	}
	if rounds > uint64(math.MaxInt64)/uint64(t.Interval) {
		return 0, false
	}
	value := rounds*uint64(t.Interval) + index*uint64(t.PacketInterval)
	if value > math.MaxInt64 {
		return 0, false
	}
	return time.Duration(value), true
}
func (c *Collector) advanceCursor(task model.Task, count uint64) {
	cur := c.cursors[task.Target]
	origin := cur.origin
	if !cur.seen || cur.epoch != task.Epoch {
		origin = task.Planned
	}
	c.cursors[task.Target] = cursor{epoch: task.Epoch, last: task.Sequence + count - 1, seen: true, origin: origin}
}

// Reserve precedes backend submission. Failure leaves the sequence untouched so
// the caller can record a compact NOT_SENT gap instead of silently losing a slot.
func (c *Collector) Reserve(task model.Task, ip netip.Addr) error {
	if err := c.checkTask(task, 1); err != nil {
		return err
	}
	if c.samples >= c.limit {
		return ErrFull
	}
	if c.nextID == math.MaxUint64 {
		return errors.New("collector record identity exhausted")
	}
	if ip.IsValid() && (ip.Zone() != "" || ip.Unmap().IsUnspecified() || ip.IsMulticast()) {
		return errors.New("invalid collector target IP")
	}
	task.Planned = task.Planned.UTC()
	task.Window = task.Window.UTC()
	ip = ip.Unmap()
	key := windowKey{target: task.Target, epoch: task.Epoch, start: task.Window, ip: ip}
	w := c.groups[key]
	if w != nil && w.sealed {
		return errors.New("cannot reserve in a sealed window")
	}
	if w == nil {
		t := c.targets[task.Target]
		end := task.Window.Add(t.Window)
		if t.Mode == "burst" {
			end = task.Window.Add(time.Duration(t.Count) * t.PacketInterval)
		}
		if !c.watermark.IsZero() && !end.After(c.watermark) {
			return errors.New("cannot reserve a past window")
		}
		c.nextID++
		w = &window{key: key, end: end, index: -1, value: model.Window{RunID: c.runID, ID: c.nextID, Node: c.node.ID, NodeName: c.node.Name, Region: c.node.Region, Provider: c.node.Provider, Target: t.ID, Host: t.Host, Protocol: t.Protocol, Mode: t.Mode, Port: t.Port, Interval: t.Interval, Epoch: task.Epoch, Start: task.Window, IP: ip}}
		c.groups[key] = w
		heap.Push(&c.deadlines, w)
	}
	slot := len(w.value.Results)
	w.value.Results = append(w.value.Results, model.Result{})
	w.pending++
	c.samples++
	c.pending[taskKey{task.Target, task.Epoch, task.Sequence}] = reservation{task: task, window: w, slot: slot}
	c.advanceCursor(task, 1)
	return nil
}
func (c *Collector) Complete(result model.Result) error {
	if err := result.Validate(); err != nil {
		return err
	}
	k := taskKey{result.Task.Target, result.Task.Epoch, result.Task.Sequence}
	slot, ok := c.pending[k]
	if !ok || !result.Task.Planned.Equal(slot.task.Planned) || !result.Task.Window.Equal(slot.task.Window) || result.IP.Unmap() != slot.window.key.ip {
		return ErrUnknown
	}
	result.Task = slot.task
	result.IP = result.IP.Unmap()
	if result.Sent {
		result.SentAt = result.SentAt.UTC()
	}
	slot.window.value.Results[slot.slot] = result
	slot.window.pending--
	delete(c.pending, k)
	if slot.window.sealed && slot.window.pending == 0 {
		c.finalize(slot.window)
	}
	return nil
}
func (c *Collector) finalize(w *window) {
	delete(c.groups, w.key)
	c.ready = append(c.ready, w.value)
}
func (c *Collector) seal(w *window) {
	if w.index >= 0 {
		heap.Remove(&c.deadlines, w.index)
	}
	w.sealed = true
	if w.pending == 0 {
		c.finalize(w)
	}
}

// Advance must follow scheduler event registration for this observation. A
// sealed window waits for all reserved operations, regardless of result order.
func (c *Collector) Advance(now time.Time) {
	now = now.UTC()
	if now.After(c.watermark) {
		c.watermark = now
	}
	for len(c.deadlines) > 0 && !c.deadlines[0].end.After(c.watermark) {
		c.seal(c.deadlines[0])
	}
}

// NewEpoch seals older windows while retaining their in-flight reservations.
// Resetting the wall watermark permits repeated timestamps after a backward step.
func (c *Collector) NewEpoch(epoch uint64, previous, current time.Time) (model.ClockChange, error) {
	if c.closed || epoch <= c.minimumEpoch || previous.IsZero() || current.IsZero() || c.nextID == math.MaxUint64 {
		return model.ClockChange{}, errors.New("invalid clock change")
	}
	c.minimumEpoch = epoch
	c.watermark = time.Time{}
	for _, w := range c.groups {
		if w.value.Epoch < epoch {
			c.seal(w)
		}
	}
	c.nextID++
	return model.ClockChange{RunID: c.runID, ID: c.nextID, Node: c.node.ID, Epoch: epoch, Previous: previous.UTC(), Current: current.UTC()}, nil
}

// Close stops new reservations and seals partial windows. The runtime must still
// deliver cancellation/completion results; the collector cannot guess whether a
// pending backend operation had actually sent a packet.
func (c *Collector) Close() {
	c.closed = true
	for _, w := range c.groups {
		if !w.sealed {
			c.seal(w)
		}
	}
}
func (c *Collector) Take() (model.Window, bool) {
	if len(c.ready) == 0 {
		return model.Window{}, false
	}
	w := c.ready[0]
	c.ready[0] = model.Window{}
	c.ready = c.ready[1:]
	if len(c.ready) == 0 {
		c.ready = nil
	}
	c.samples -= len(w.Results)
	return w, true
}
func (c *Collector) Pending() int         { return len(c.pending) }
func (c *Collector) BufferedSamples() int { return c.samples }

func (c *Collector) Missing(task model.Task, count uint64) (model.Gap, error) {
	if err := c.checkTask(task, count); err != nil {
		return model.Gap{}, err
	}
	if c.nextID == math.MaxUint64 {
		return model.Gap{}, errors.New("collector record identity exhausted")
	}
	t := c.targets[task.Target]
	c.nextID++
	task.Planned = task.Planned.UTC()
	task.Window = task.Window.UTC()
	gap := model.Gap{RunID: c.runID, ID: c.nextID, Node: c.node.ID, Target: t.ID, Task: task, Count: count, Mode: t.Mode, Interval: t.Interval, PacketInterval: t.PacketInterval, CountPerRound: t.Count}
	c.advanceCursor(task, count)
	return gap, nil
}
