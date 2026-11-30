package storage

import (
	"errors"
	"sync"

	"netprobe/internal/model"
)

// Inbox transfers immutable records without making the probe loop wait for disk
// or encoding. Both sample and record limits apply: compact gaps use no samples
// but still consume a record slot. Ownership passes only when TryPut succeeds.
type Inbox struct {
	mu                                sync.Mutex
	slots                             []model.Record
	head, count, samples, sampleLimit int
	closed                            bool
	ready                             chan struct{}
}

func NewInbox(records, samples int) (*Inbox, error) {
	if records < 1 || records > 20000 || samples < 1 || samples > 1000000 {
		return nil, errors.New("invalid storage inbox limits")
	}
	return &Inbox{slots: make([]model.Record, records), sampleLimit: samples, ready: make(chan struct{}, 1)}, nil
}
func (q *Inbox) TryPut(r model.Record) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	n := 0
	if r.Window != nil {
		n = len(r.Window.Results)
	}
	if q.closed || q.count == len(q.slots) || n > q.sampleLimit-q.samples {
		return false
	}
	q.slots[(q.head+q.count)%len(q.slots)] = r
	q.count++
	q.samples += n
	select {
	case q.ready <- struct{}{}:
	default:
	}
	return true
}
func (q *Inbox) Ready() <-chan struct{} { return q.ready }
func (q *Inbox) Take() (record model.Record, ok, closed bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.count == 0 {
		return record, false, q.closed
	}
	record = q.slots[q.head]
	q.slots[q.head] = model.Record{}
	q.head = (q.head + 1) % len(q.slots)
	q.count--
	if record.Window != nil {
		q.samples -= len(record.Window.Results)
	}
	if !q.closed && q.count > 0 {
		select {
		case q.ready <- struct{}{}:
		default:
		}
	}
	return record, true, q.closed
}
func (q *Inbox) Close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.closed {
		q.closed = true
		close(q.ready)
	}
}
func (q *Inbox) Usage() (records, samples int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.count, q.samples
}
