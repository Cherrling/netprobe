package storage

import (
	"sync"
	"testing"

	"netprobe/internal/model"
)

func TestInboxBudgetsAndClose(t *testing.T) {
	q, err := NewInbox(2, 3)
	if err != nil {
		t.Fatal(err)
	}
	if !q.TryPut(window(1, 2)) || q.TryPut(window(2, 2)) {
		t.Fatal("sample budget failed")
	}
	if !q.TryPut(model.Record{Gap: &model.Gap{}}) || q.TryPut(model.Record{Gap: &model.Gap{}}) {
		t.Fatal("record budget failed")
	}
	<-q.Ready()
	r, ok, closed := q.Take()
	if !ok || closed || r.Window.ID != 1 {
		t.Fatal("FIFO failure")
	}
	if !q.TryPut(window(2, 3)) {
		t.Fatal("capacity not released")
	}
	q.Close()
	q.Close()
	if q.TryPut(window(3, 1)) {
		t.Fatal("closed queue accepted input")
	}
	for i := 0; i < 2; i++ {
		<-q.Ready()
		if _, ok, _ := q.Take(); !ok {
			t.Fatal("lost retained item")
		}
	}
	if _, ok, closed := q.Take(); ok || !closed {
		t.Fatal("close not observable")
	}
	if records, samples := q.Usage(); records != 0 || samples != 0 {
		t.Fatal(records, samples)
	}
}
func TestInboxConcurrentProducers(t *testing.T) {
	q, err := NewInbox(1000, 1000)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for producer := 0; producer < 4; producer++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				if !q.TryPut(window(uint64(100*p+i+1), 1)) {
					t.Error("unexpected full inbox")
				}
			}
		}(producer)
	}
	wg.Wait()
	q.Close()
	seen := map[uint64]bool{}
	for {
		<-q.Ready()
		r, ok, closed := q.Take()
		if !ok {
			if !closed {
				t.Fatal("unclosed empty inbox")
			}
			break
		}
		if seen[r.Window.ID] {
			t.Fatal("duplicate")
		}
		seen[r.Window.ID] = true
	}
	if len(seen) != 400 {
		t.Fatal(len(seen))
	}
}
