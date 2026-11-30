// Package storage connects bounded batch encoding, durable retention and delivery.
package storage

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"math"
	"time"

	"netprobe/internal/model"
	"netprobe/internal/spool"
	native "netprobe/internal/storage/clickhouse"
)

const batchMagic = "NPBATCH1"
const batchHeader = 12
const frameHeader = 8
const maxBatchSamples = 262144

type frame struct {
	data        []byte
	samples     int
	first, last time.Time
	slots       uint64
}
type encodedBatch struct {
	data             []byte
	records, samples int
	first, last      time.Time
	slots            uint64
}

func (b *encodedBatch) add(f frame) {
	if b.records == 0 {
		b.data = append([]byte(batchMagic), 0, 0, 0, 0)
		b.first = f.first
		b.last = f.last
	}
	b.data = binary.LittleEndian.AppendUint32(b.data, uint32(len(f.data)))
	b.data = binary.LittleEndian.AppendUint32(b.data, uint32(f.samples))
	b.data = append(b.data, f.data...)
	b.records++
	b.samples += f.samples
	b.slots += f.slots
	if f.first.Before(b.first) {
		b.first = f.first
	}
	if f.last.After(b.last) {
		b.last = f.last
	}
	binary.LittleEndian.PutUint32(b.data[8:], uint32(b.records))
}
func (b encodedBatch) disk() spool.Batch {
	return spool.Batch{Payload: b.data, First: b.first, Last: b.last, Records: uint64(b.records), Slots: b.slots}
}
func (b encodedBatch) fits(f frame, records, limit int) bool {
	return b.records < records && b.samples+f.samples <= maxBatchSamples &&
		b.slots <= math.MaxUint64-f.slots && max(batchHeader, len(b.data))+frameHeader+len(f.data) <= limit
}

// Split only before durability. Fragment ordinals become part of the immutable
// observation key. Replay decodes existing fragments and never repartitions them.
func encodeFrames(record model.Record, limit int, emit func(frame) error) error {
	if limit < batchHeader+frameHeader+1 {
		return errors.New("invalid batch byte limit")
	}
	if err := native.ValidateRecord(record); err != nil {
		return err
	}
	if record.Window != nil && record.Window.Fragment != 0 {
		return errors.New("input window already fragmented")
	}
	position := 0
	fragment := uint32(0)
	for {
		current := record
		count := 0
		if record.Window != nil {
			w := *record.Window
			// Conservative first guess bounds marshaling scratch; halve if metadata or
			// escaping makes it larger. No unchecked full-window JSON allocation.
			count = min(len(w.Results)-position, max(1, (limit-batchHeader-frameHeader-8192)/512))
			w.Fragment = fragment
			w.Results = w.Results[position : position+count]
			current.Window = &w
		}
		var data []byte
		for {
			var err error
			data, err = json.Marshal(current)
			if err != nil {
				return errors.New("cannot encode probe record")
			}
			if len(data)+batchHeader+frameHeader <= limit {
				break
			}
			if current.Window == nil || count <= 1 {
				return errors.New("record metadata exceeds batch byte limit")
			}
			count /= 2
			current.Window.Results = record.Window.Results[position : position+count]
		}
		first, last, slots, err := current.Bounds()
		if err != nil {
			return err
		}
		if err = emit(frame{data: data, samples: count, first: first, last: last, slots: slots}); err != nil {
			return err
		}
		if record.Window == nil {
			return nil
		}
		position += count
		fragment++
		if position == len(record.Window.Results) {
			return nil
		}
	}
}

func strictJSON(data []byte, dst any) error {
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(dst); err != nil {
		return errors.New("invalid stored JSON record")
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		return errors.New("trailing stored JSON")
	}
	return nil
}

// Decode bounds both byte input and element counts before allocating result
// arrays. JSON alone would allow millions of tiny empty objects in a segment.
func decodeBatch(batch spool.Batch) ([]model.Record, error) {
	data := batch.Payload
	if len(data) < batchHeader || len(data) > 64<<20 || string(data[:8]) != batchMagic {
		return nil, errors.New("invalid batch format")
	}
	count := int(binary.LittleEndian.Uint32(data[8:]))
	if count < 1 || count > 10000 || batch.Records != uint64(count) {
		return nil, errors.New("invalid batch record count")
	}
	data = data[batchHeader:]
	records := make([]model.Record, 0, count)
	type identity struct {
		node, run string
		id        uint64
		fragment  uint32
	}
	seen := make(map[identity]bool, count)
	var summary encodedBatch
	for i := 0; i < count; i++ {
		if len(data) < frameHeader {
			return nil, errors.New("truncated batch frame")
		}
		length := uint64(binary.LittleEndian.Uint32(data))
		samples := int(binary.LittleEndian.Uint32(data[4:]))
		data = data[frameHeader:]
		if length == 0 || length > uint64(len(data)) || samples > 65535 || summary.samples+samples > maxBatchSamples {
			return nil, errors.New("invalid frame bounds")
		}
		raw := data[:int(length)]
		data = data[int(length):]
		var wire struct {
			Window json.RawMessage `json:"window"`
			Gap    json.RawMessage `json:"gap"`
			Clock  json.RawMessage `json:"clock"`
		}
		if err := strictJSON(raw, &wire); err != nil {
			return nil, err
		}
		var record model.Record
		kinds := 0
		if len(wire.Window) > 0 {
			kinds++
			type fields model.Window
			w := new(model.Window)
			aux := struct {
				*fields
				Results json.RawMessage
			}{fields: (*fields)(w)}
			if err := strictJSON(wire.Window, &aux); err != nil {
				return nil, err
			}
			d := json.NewDecoder(bytes.NewReader(aux.Results))
			d.DisallowUnknownFields()
			token, err := d.Token()
			if err != nil || token != json.Delim('[') {
				return nil, errors.New("invalid stored results array")
			}
			w.Results = make([]model.Result, 0, samples)
			for d.More() {
				if len(w.Results) >= samples {
					return nil, errors.New("stored sample count exceeded")
				}
				var r model.Result
				if err = d.Decode(&r); err != nil {
					return nil, errors.New("invalid stored result")
				}
				w.Results = append(w.Results, r)
			}
			if _, err = d.Token(); err != nil || len(w.Results) != samples {
				return nil, errors.New("stored sample count mismatch")
			}
			var extra any
			if err = d.Decode(&extra); err != io.EOF {
				return nil, errors.New("trailing results array")
			}
			record.Window = w
		}
		if len(wire.Gap) > 0 {
			kinds++
			record.Gap = new(model.Gap)
			if err := strictJSON(wire.Gap, record.Gap); err != nil {
				return nil, err
			}
		}
		if len(wire.Clock) > 0 {
			kinds++
			record.Clock = new(model.ClockChange)
			if err := strictJSON(wire.Clock, record.Clock); err != nil {
				return nil, err
			}
		}
		if kinds != 1 || (record.Window == nil && samples != 0) {
			return nil, errors.New("invalid stored record kind")
		}
		if err := native.ValidateRecord(record); err != nil {
			return nil, err
		}
		var key identity
		switch {
		case record.Window != nil:
			w := record.Window
			key = identity{w.Node, w.RunID, w.ID, w.Fragment}
		case record.Gap != nil:
			g := record.Gap
			key = identity{node: g.Node, run: g.RunID, id: g.ID}
		default:
			c := record.Clock
			key = identity{node: c.Node, run: c.RunID, id: c.ID}
		}
		if seen[key] {
			return nil, errors.New("duplicate stored observation identity")
		}
		seen[key] = true
		first, last, slots, err := record.Bounds()
		if err != nil {
			return nil, err
		}
		if summary.records == 0 {
			summary.first = first
			summary.last = last
		}
		if first.Before(summary.first) {
			summary.first = first
		}
		if last.After(summary.last) {
			summary.last = last
		}
		if summary.slots > math.MaxUint64-slots {
			return nil, errors.New("stored slot count overflow")
		}
		summary.records++
		summary.samples += samples
		summary.slots += slots
		records = append(records, record)
	}
	if len(data) != 0 || summary.slots != batch.Slots || !summary.first.Equal(batch.First) || !summary.last.Equal(batch.Last) {
		return nil, errors.New("batch metadata mismatch")
	}
	return records, nil
}
