package storage

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/netip"
	"testing"
	"time"

	"netprobe/internal/model"
	"netprobe/internal/spool"
)

func window(id uint64, n int) model.Record {
	start := time.Date(2026, 11, 30, 0, 0, 0, 123456789, time.UTC)
	w := &model.Window{RunID: "0123456789abcdef0123456789abcdef", ID: id, Node: "test", Target: "tcp", Host: "127.0.0.1", Protocol: "tcp", Mode: "continuous", Port: 443, Interval: time.Millisecond, Start: start, IP: netip.MustParseAddr("127.0.0.1")}
	for i := 0; i < n; i++ {
		planned := start.Add(time.Duration(i) * time.Millisecond)
		w.Results = append(w.Results, model.Result{Task: model.Task{Target: 1, Sequence: uint64(i), Planned: planned, Window: start}, IP: w.IP, Sent: true, SentAt: planned.Add(123 * time.Nanosecond), RTT: 1234 * time.Nanosecond, Status: model.OK, ScheduleDelay: 321})
	}
	return model.Record{Window: w}
}
func TestFragmentedRoundTrip(t *testing.T) {
	r := window(42, 1000)
	r.Window.Results[3].SentAt = r.Window.Start.Add(-time.Second)
	var frames []frame
	if err := encodeFrames(r, 65536, func(f frame) error { frames = append(frames, f); return nil }); err != nil {
		t.Fatal(err)
	}
	if len(frames) < 2 {
		t.Fatal("large record was not fragmented")
	}
	var packets []encodedBatch
	var b encodedBatch
	for _, f := range frames {
		if !b.fits(f, 1000, 65536) {
			packets = append(packets, b)
			b = encodedBatch{}
		}
		b.add(f)
	}
	packets = append(packets, b)
	var restored []model.Result
	fragment := uint32(0)
	for _, packet := range packets {
		if len(packet.data) > 65536 {
			t.Fatal("byte limit exceeded")
		}
		records, err := decodeBatch(packet.disk())
		if err != nil {
			t.Fatal(err)
		}
		for _, record := range records {
			w := record.Window
			if w.ID != 42 || w.Fragment != fragment || w.RunID != r.Window.RunID {
				t.Fatalf("identity changed %+v", w)
			}
			fragment++
			restored = append(restored, w.Results...)
		}
	}
	a, err := json.Marshal(restored)
	if err != nil {
		t.Fatal(err)
	}
	want, err := json.Marshal(r.Window.Results)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(a, want) {
		t.Fatal("raw result or nanosecond timing changed")
	}
	if r.Window.Fragment != 0 || len(r.Window.Results) != 1000 {
		t.Fatal("caller record mutated")
	}
}
func TestOtherRecordKindsAndMalformedBatches(t *testing.T) {
	w := window(1, 2)
	start := w.Window.Start
	records := []model.Record{w,
		{Gap: &model.Gap{RunID: w.Window.RunID, ID: 2, Node: "test", Target: "tcp", Task: model.Task{Target: 1, Window: start, Planned: start}, Count: 1000000, Mode: "continuous", Interval: time.Second}},
		{Clock: &model.ClockChange{RunID: w.Window.RunID, ID: 3, Node: "test", Epoch: 1, Previous: start, Current: start.Add(-time.Hour)}}}
	var encoded encodedBatch
	for _, r := range records {
		if err := encodeFrames(r, 65536, func(f frame) error { encoded.add(f); return nil }); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := decodeBatch(encoded.disk()); err != nil || len(got) != 3 {
		t.Fatalf("%d %v", len(got), err)
	}
	for _, mode := range []string{"magic", "truncated", "records", "samples", "declared_small", "slots", "time", "extra"} {
		t.Run(mode, func(t *testing.T) {
			b := encoded.disk()
			b.Payload = append([]byte(nil), b.Payload...)
			switch mode {
			case "magic":
				b.Payload[0] ^= 1
			case "truncated":
				b.Payload = b.Payload[:len(b.Payload)-1]
			case "records":
				binary.LittleEndian.PutUint32(b.Payload[8:], mathMaxUint32)
			case "samples":
				binary.LittleEndian.PutUint32(b.Payload[16:], mathMaxUint32)
			case "declared_small":
				binary.LittleEndian.PutUint32(b.Payload[16:], 1)
			case "slots":
				b.Slots++
			case "time":
				b.First = b.First.Add(time.Second)
			case "extra":
				b.Payload = append(b.Payload, 0)
			}
			if _, err := decodeBatch(b); err == nil {
				t.Fatal("malformed batch accepted")
			}
		})
	}
}

const mathMaxUint32 = ^uint32(0)

func FuzzDecodeBatch(f *testing.F) {
	f.Add([]byte("NPBATCH1"))
	var b encodedBatch
	encodeFrames(window(1, 1), 65536, func(frame frame) error { b.add(frame); return nil })
	f.Add(b.data)
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 1<<20 {
			return
		}
		_, _ = decodeBatch(spool.Batch{Payload: data, Records: 1, Slots: 1, First: time.Unix(0, 0), Last: time.Unix(0, 0)})
	})
}
func BenchmarkEncodeWindow(b *testing.B) {
	for _, n := range []int{10, 1000, 65535} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			r := window(1, n)
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if err := encodeFrames(r, 4<<20, func(frame) error { return nil }); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestDuplicateStoredIdentityRejected(t *testing.T) {
	var b encodedBatch
	if err := encodeFrames(window(1, 1), 65536, func(f frame) error { b.add(f); b.add(f); return nil }); err != nil {
		t.Fatal(err)
	}
	if _, err := decodeBatch(b.disk()); err == nil {
		t.Fatal("duplicate immutable identity accepted")
	}
}
