package main

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestReproducibleAndConsistent(t *testing.T) {
	collect := func() []window {
		var out []window
		if err := generate(3, 12, 40, 42, func(w window) error { out = append(out, w); return nil }); err != nil {
			t.Fatal(err)
		}
		return out
	}
	a, b := collect(), collect()
	if !reflect.DeepEqual(a, b) {
		t.Fatal("fixed seed differs")
	}
	if len(a) != 3*12*40 {
		t.Fatal(len(a))
	}
	statuses := map[uint16]int{}
	ips := map[string]bool{}
	for _, w := range a {
		ips[w.IP] = true
		if len(w.RTT) != 10 || len(w.Offset) != 10 || len(w.Status) != 10 {
			t.Fatal("array mismatch")
		}
		for i, s := range w.Status {
			statuses[s]++
			if s != 0 && w.RTT[i] != 0 {
				t.Fatal("invalid RTT")
			}
		}
		// UInt8 slices need numeric JSON arrays, not encoding/json's base64 encoding.
		raw, err := json.Marshal(w)
		if err != nil {
			t.Fatal(err)
		}
		var fields map[string]any
		if err = json.Unmarshal(raw, &fields); err != nil {
			t.Fatal(err)
		}
		if _, ok := fields["status"].([]any); !ok {
			t.Fatal("status must be JSON numeric array")
		}
	}
	if statuses[0] == 0 || statuses[1] == 0 || statuses[6] == 0 || len(ips) <= 12 {
		t.Fatal("missing scenario")
	}
}
