package clickhouse

import (
	"encoding/hex"
	"errors"
	"math"
	"net"
	"net/netip"
	"regexp"
	"strings"
	"time"

	"netprobe/internal/model"
)

var identifier = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`)

// Arrays share indices. A false Sent flag, not a zero offset or RTT, marks
// missing send time. Signed offsets preserve backwards wall-clock changes.
type row struct {
	Kind             uint8     `ch:"kind"`
	RunID            string    `ch:"run_id"`
	RecordID         uint64    `ch:"record_id"`
	Fragment         uint32    `ch:"fragment"`
	Node             string    `ch:"node"`
	NodeName         string    `ch:"node_name"`
	Region           string    `ch:"region"`
	Provider         string    `ch:"provider"`
	Target           string    `ch:"target"`
	Host             string    `ch:"host"`
	Protocol         string    `ch:"protocol"`
	Mode             string    `ch:"mode"`
	Port             uint16    `ch:"port"`
	IPKnown          uint8     `ch:"ip_known"`
	IP               net.IP    `ch:"target_ip"`
	Epoch            uint64    `ch:"epoch"`
	Start            time.Time `ch:"window_start"`
	IntervalNS       uint64    `ch:"interval_ns"`
	Sequence         []uint64  `ch:"sequence"`
	PlannedOffsetNS  []int64   `ch:"planned_offset_ns"`
	SendOffsetNS     []int64   `ch:"send_offset_ns"`
	RTTUS            []uint32  `ch:"rtt_us"`
	Status           []uint8   `ch:"status"`
	Sent             []uint8   `ch:"sent"`
	ScheduleDelayNS  []uint64  `ch:"schedule_delay_ns"`
	GapSequence      uint64    `ch:"gap_sequence"`
	GapCount         uint64    `ch:"gap_count"`
	GapPlanned       time.Time `ch:"gap_planned"`
	PacketIntervalNS uint64    `ch:"packet_interval_ns"`
	CountPerRound    uint16    `ch:"count_per_round"`
	ClockPrevious    time.Time `ch:"clock_previous"`
	ClockCurrent     time.Time `ch:"clock_current"`
}

func validIdentity(s string) bool {
	raw, err := hex.DecodeString(s)
	return err == nil && len(raw) == 16 && strings.ToLower(s) == s
}
func validTime(t time.Time) bool {
	// Explicit supported range for DateTime64(9), without relying on overflowing
	// UnixNano conversions or server-side date clamping.
	return !t.Before(time.Unix(0, 0)) && t.Before(time.Date(2262, 1, 1, 0, 0, 0, 0, time.UTC))
}
func validIP(ip netip.Addr) bool {
	return ip.IsValid() && ip.Zone() == "" && !ip.Unmap().IsUnspecified() && !ip.IsMulticast()
}

func makeRow(record model.Record) (row, error) {
	zero := time.Unix(0, 0).UTC()
	out := row{IP: net.IPv6zero, Protocol: "none", Mode: "none", GapPlanned: zero, ClockPrevious: zero, ClockCurrent: zero}
	first, last, _, err := record.Bounds()
	if err != nil || !validTime(first) || !validTime(last) {
		return out, errors.New("invalid record time bounds")
	}
	if w := record.Window; w != nil {
		if len(w.Results) > 65535 || !validTime(w.Start) || !identifier.MatchString(w.Target) ||
			len(w.NodeName) > 256 || len(w.Region) > 128 || len(w.Provider) > 128 || len(w.Host) == 0 || len(w.Host) > 253 ||
			(w.Mode != "continuous" && w.Mode != "burst") || w.Interval <= 0 || w.Interval > 24*time.Hour ||
			(w.Protocol != "icmp" && w.Protocol != "tcp") || (w.Protocol == "icmp" && w.Port != 0) || (w.Protocol == "tcp" && w.Port == 0) {
			return out, errors.New("invalid window metadata")
		}
		out.Kind = 1
		out.RunID = w.RunID
		out.RecordID = w.ID
		out.Fragment = w.Fragment
		out.Node = w.Node
		out.NodeName = w.NodeName
		out.Region = w.Region
		out.Provider = w.Provider
		out.Target = w.Target
		out.Host = w.Host
		out.Protocol = w.Protocol
		out.Mode = w.Mode
		out.Port = w.Port
		out.Epoch = w.Epoch
		out.Start = w.Start.UTC()
		out.IntervalNS = uint64(w.Interval)
		if w.IP.IsValid() {
			if !validIP(w.IP) {
				return out, errors.New("invalid window IP")
			}
			out.IPKnown = 1
			out.IP = net.IP(w.IP.AsSlice())
		}
		n := len(w.Results)
		out.Sequence = make([]uint64, n)
		out.PlannedOffsetNS = make([]int64, n)
		out.SendOffsetNS = make([]int64, n)
		out.RTTUS = make([]uint32, n)
		out.Status = make([]uint8, n)
		out.Sent = make([]uint8, n)
		out.ScheduleDelayNS = make([]uint64, n)
		for i, result := range w.Results {
			if err = result.Validate(); err != nil {
				return out, err
			}
			if result.Task.Epoch != w.Epoch || !result.Task.Window.Equal(w.Start) || result.IP != w.IP ||
				result.Task.Target != w.Results[0].Task.Target || (i > 0 && (result.Task.Sequence <= w.Results[i-1].Task.Sequence || !result.Task.Planned.After(w.Results[i-1].Task.Planned))) {
				return out, errors.New("result does not match immutable window")
			}
			if !validTime(result.Task.Planned) || result.Task.Planned.Sub(w.Start) > time.Hour {
				return out, errors.New("planned offset exceeds supported window")
			}
			out.Sequence[i] = result.Task.Sequence
			out.PlannedOffsetNS[i] = int64(result.Task.Planned.Sub(w.Start))
			out.Status[i] = uint8(result.Status)
			out.ScheduleDelayNS[i] = uint64(result.ScheduleDelay)
			if result.Sent {
				if !validTime(result.SentAt) {
					return out, errors.New("send time outside supported range")
				}
				out.Sent[i] = 1
				out.SendOffsetNS[i] = int64(result.SentAt.Sub(w.Start))
			}
			out.RTTUS[i], err = model.Microseconds(result.RTT)
			if err != nil {
				return out, err
			}
		}
	} else if g := record.Gap; g != nil {
		if !identifier.MatchString(g.Target) || !validTime(g.Task.Window) || g.Task.Target < 0 ||
			g.Task.Window.After(g.Task.Planned) || g.Count-1 > math.MaxUint64-g.Task.Sequence ||
			(g.Mode == "burst" && ((time.Duration(g.CountPerRound-1) * g.PacketInterval) >= g.Interval)) {
			return out, errors.New("invalid gap metadata")
		}
		out.Kind = 2
		out.RunID = g.RunID
		out.RecordID = g.ID
		out.Node = g.Node
		out.Target = g.Target
		out.Epoch = g.Task.Epoch
		out.Start = g.Task.Window.UTC()
		out.Mode = g.Mode
		out.IntervalNS = uint64(g.Interval)
		out.GapSequence = g.Task.Sequence
		out.GapCount = g.Count
		out.GapPlanned = g.Task.Planned.UTC()
		if g.Mode == "burst" {
			out.PacketIntervalNS = uint64(g.PacketInterval)
			out.CountPerRound = uint16(g.CountPerRound)
		}
	} else {
		c := record.Clock
		out.Kind = 3
		out.RunID = c.RunID
		out.RecordID = c.ID
		out.Node = c.Node
		out.Epoch = c.Epoch
		out.Start = first.UTC()
		out.ClockPrevious = c.Previous.UTC()
		out.ClockCurrent = c.Current.UTC()
	}
	if !validIdentity(out.RunID) || out.RecordID == 0 || !identifier.MatchString(out.Node) {
		return out, errors.New("invalid stable record identity")
	}
	return out, nil
}
