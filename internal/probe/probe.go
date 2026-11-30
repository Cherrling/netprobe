// Package probe contains the transport-independent backend request contract.
package probe

import (
	"errors"
	"net/netip"
	"time"

	"netprobe/internal/model"
)

var (
	ErrFull   = errors.New("probe backend capacity exhausted")
	ErrClosed = errors.New("probe backend closed")
)

type Request struct {
	Task          model.Task
	IP            netip.Addr
	Port          uint16
	PayloadSize   int
	Timeout       time.Duration
	ScheduleDelay time.Duration
}

func (r Request) Validate() error {
	if r.Task.Target < 0 || r.Task.Planned.IsZero() || r.Task.Window.IsZero() || r.Task.Window.After(r.Task.Planned) {
		return errors.New("invalid probe task")
	}
	if !r.IP.IsValid() || r.IP.Zone() != "" || r.IP.Unmap().IsUnspecified() || r.IP.IsMulticast() {
		return errors.New("probe needs a unicast unscoped IP")
	}
	if r.Timeout < time.Microsecond || r.Timeout > time.Minute || r.ScheduleDelay < 0 {
		return errors.New("invalid probe timing")
	}
	return nil
}
