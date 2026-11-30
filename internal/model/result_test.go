package model

import (
	"math"
	"net/netip"
	"testing"
	"time"
)

func good() Result {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	return Result{Task: Task{Target: 0, Planned: now, Window: now}, IP: netip.MustParseAddr("::1"), Sent: true, SentAt: now, RTT: time.Millisecond, Status: OK}
}
func TestMicroseconds(t *testing.T) {
	for _, tc := range []struct {
		d    time.Duration
		want uint32
		ok   bool
	}{
		{0, 0, true}, {999 * time.Nanosecond, 0, true}, {1001 * time.Nanosecond, 1, true},
		{time.Duration(math.MaxUint32) * time.Microsecond, math.MaxUint32, true},
		{-time.Nanosecond, 0, false}, {time.Duration(math.MaxUint32)*time.Microsecond + time.Nanosecond, 0, false},
	} {
		got, err := Microseconds(tc.d)
		if (err == nil) != tc.ok || got != tc.want {
			t.Fatalf("%s: %d %v", tc.d, got, err)
		}
	}
}
func TestStatusSemantics(t *testing.T) {
	if OK != 0 || Timeout != 1 || Unreachable != 2 || Refused != 3 || LocalError != 4 || DNSError != 5 || NotSent != 6 || Cancelled != 7 {
		t.Fatal("persisted codes changed")
	}
	var counts Counts
	for _, status := range []Status{OK, Timeout, Unreachable, Refused, LocalError, DNSError, NotSent, Cancelled} {
		r := good()
		r.Status = status
		if status != OK {
			r.RTT = 0
		}
		if status == DNSError || status == NotSent {
			r.Sent = false
			r.SentAt = time.Time{}
		}
		if err := r.Validate(); err != nil {
			t.Fatal(status, err)
		}
		counts.Add(r)
	}
	if counts != (Counts{Planned: 8, Sent: 6, OK: 1, NetworkFailure: 2, ServiceFailure: 3, ProbeError: 2, NotSent: 1, Cancelled: 1}) {
		t.Fatalf("%+v", counts)
	}
	r := good()
	r.Status = Unreachable
	r.RTT = 0
	r.Sent = false
	r.SentAt = time.Time{}
	if err := r.Validate(); err != nil {
		t.Fatal(err)
	}
	counts.Add(r)
	if counts.NetworkFailure != 2 || counts.ProbeError != 3 {
		t.Fatal("unsent routing failure counted as packet loss")
	}
}
func TestResultInvariants(t *testing.T) {
	tests := []func(*Result){
		func(r *Result) { r.Task.Target = -1 }, func(r *Result) { r.Task.Planned = time.Time{} },
		func(r *Result) { r.Status = 8 }, func(r *Result) { r.ScheduleDelay = -time.Nanosecond },
		func(r *Result) { r.SentAt = time.Time{} }, func(r *Result) { r.IP = netip.Addr{} },
		func(r *Result) { r.Sent = false }, func(r *Result) { r.Status = NotSent },
		func(r *Result) { r.Status = Timeout }, func(r *Result) { r.RTT = -time.Nanosecond },
	}
	for i, mutate := range tests {
		r := good()
		mutate(&r)
		if r.Validate() == nil {
			t.Fatalf("invalid case %d accepted", i)
		}
	}
	r := good()
	r.RTT = 0
	if err := r.Validate(); err != nil {
		t.Fatal("zero successful RTT", err)
	}
}
