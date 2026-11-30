package model

import (
	"net/netip"
	"time"
)

// Window owns Results after collection completes. Its run/record identity must
// be preserved verbatim by spool replay; retries do not create new identities.
// Actual and planned wall times remain separate (including negative clock steps).
type Window struct {
	RunID string
	ID    uint64
	// Fragment distinguishes size-bounded pieces of the same immutable window.
	Fragment                         uint32
	Node, NodeName, Region, Provider string
	Target, Host, Protocol, Mode     string
	Port                             uint16
	Interval                         time.Duration
	Epoch                            uint64
	Start                            time.Time
	IP                               netip.Addr
	Results                          []Result
}

// Gap compactly represents unsent planned slots across arbitrarily many windows.
// It must be persisted independently, not expanded or treated as network loss.
// For burst mode, Task.Sequence/CountPerRound locates the first round and the
// remainder locates its packet; subsequent rounds are separated by Interval.
type Gap struct {
	RunID                    string
	ID                       uint64
	Node, Target             string
	Task                     Task
	Count                    uint64
	Mode                     string
	Interval, PacketInterval time.Duration
	CountPerRound            int
}

type ClockChange struct {
	RunID             string
	ID                uint64
	Node              string
	Epoch             uint64
	Previous, Current time.Time
}
