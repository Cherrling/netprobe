// Package model defines protocol-independent probe results.
package model

import (
	"errors"
	"math"
	"net/netip"
	"time"
)

// Status values are persisted and must never be renumbered.
type Status uint8

const (
	OK Status = iota
	Timeout
	Unreachable
	Refused
	LocalError
	DNSError
	NotSent
	Cancelled
)

// Task identifies one planned operation within a process-local scheduling era.
// A process identity is added by the collector/persistent batch layer.
type Task struct {
	Target   int
	Epoch    uint64
	Sequence uint64
	Planned  time.Time
	Window   time.Time
}

// Result separates actual transmission from outcome. In particular cancellation
// and local failures can occur on either side of sending. RTT is meaningful only
// for OK; a successful sub-microsecond RTT is valid and rounds down to zero.
type Result struct {
	Task          Task
	IP            netip.Addr
	Sent          bool
	SentAt        time.Time
	RTT           time.Duration
	Status        Status
	ScheduleDelay time.Duration
}

func (r Result) Validate() error {
	if r.Task.Target < 0 || r.Task.Planned.IsZero() || r.Task.Window.IsZero() {
		return errors.New("invalid task identity or time")
	}
	if r.Task.Window.After(r.Task.Planned) {
		return errors.New("window starts after planned probe")
	}
	if r.Status > Cancelled {
		return errors.New("unknown result status")
	}
	if r.ScheduleDelay < 0 {
		return errors.New("negative scheduling delay")
	}
	if r.Sent {
		if r.SentAt.IsZero() || !r.IP.IsValid() || r.IP.Zone() != "" {
			return errors.New("sent result requires actual time and unscoped IP")
		}
		if r.Status == DNSError || r.Status == NotSent {
			return errors.New("unsent status marked sent")
		}
	} else {
		if !r.SentAt.IsZero() {
			return errors.New("unsent result has send time")
		}
		if r.Status == OK || r.Status == Timeout || r.Status == Refused {
			return errors.New("network result was not sent")
		}
	}
	if r.Status == OK {
		if _, err := Microseconds(r.RTT); err != nil {
			return err
		}
	} else if r.RTT != 0 {
		return errors.New("failed result has RTT")
	}
	return nil
}

// Microseconds checks the duration before conversion, rejecting negative values
// and any value beyond the largest exactly representable UInt32 microsecond RTT.
func Microseconds(d time.Duration) (uint32, error) {
	if d < 0 || d > time.Duration(math.MaxUint32)*time.Microsecond {
		return 0, errors.New("duration outside UInt32 microseconds")
	}
	return uint32(d / time.Microsecond), nil
}

// Counts are additive across windows; rates must be computed from these totals,
// never by averaging percentages. Refusal is a service failure, not packet loss.
type Counts struct {
	Planned        uint64
	Sent           uint64
	OK             uint64
	NetworkFailure uint64
	ServiceFailure uint64
	ProbeError     uint64
	NotSent        uint64
	Cancelled      uint64
}

func (c *Counts) Add(r Result) {
	c.Planned++
	if r.Sent {
		c.Sent++
	}
	switch r.Status {
	case OK:
		c.OK++
	case Timeout, Unreachable:
		if r.Sent {
			c.NetworkFailure++
			c.ServiceFailure++
		} else {
			c.ProbeError++
		}
	case Refused:
		c.ServiceFailure++
	case LocalError, DNSError:
		c.ProbeError++
	case NotSent:
		c.NotSent++
	case Cancelled:
		c.Cancelled++
	}
}
