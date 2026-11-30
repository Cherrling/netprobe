# Probe timing and result semantics

Status: the deterministic planner and result model are implemented and tested.
The timer loop, socket backends, collector and persistence are still required;
this document does not claim end-to-end probe execution.

## Planning

`internal/scheduler.Planner` maintains one heap entry per target. `Next` exposes
its next monotonic deadline; a future runtime loop will use a single timer and
wake at least once per second to observe clock changes. `Poll(wall, elapsed, emit)`
uses UTC wall time and monotonic elapsed time supplied by the caller. Production
callers must derive elapsed from `now.Sub(start)` with monotonic `time.Time`s.
No database connection, goroutine, per-packet timer or completion callback is
required by the planner. Callback processing must remain nonblocking.

The first deadline is the next absolute UTC interval boundary, including now
if already aligned. Boundaries use Go `time.Time.Truncate` (the absolute zero-time
origin), consistently for starts and continuous windows. No samples are invented
for the part of a window before startup. Consecutive continuous slots advance
by interval; burst rounds advance by interval and their internal slots by
packet_interval. Burst windows are keyed to the planned round start. Continuous
windows are keyed to the planned UTC window, even if actual transmission is late.

Every dispatch carries target index, scheduling epoch, per-target sequence,
planned UTC time, logical window start and monotonic scheduling delay. A packet's
completion or timeout cannot move a future deadline. A current slot can dispatch
if late by less than one packet spacing (interval for continuous, packet_interval
for burst). Overdue older slots are emitted as one `Missed` range per target per
poll. Such a range has NOT_SENT semantics and a sequence count. Burst ranges can
span rounds; sequence divided by count identifies the round. They must not be
expanded into millions of individual records after a long pause. The downstream
collector/storage must retain this missing-data range explicitly.

A poll can emit at most one current dispatch per target; it never catches up by
sending all expired packets. Heap update cost is O(log targets), while skipped
slot arithmetic is constant-time, independent of pause length. The caller still
needs an in-flight limit; rejection by that limit becomes NOT_SENT, not TIMEOUT.

## Clock changes

RTT calculation belongs to the backend and uses Go monotonic subtraction.
Historical planned and actual send timestamps remain distinct wall-clock values.
A discrepancy greater than 250 ms between successive wall and monotonic deltas
is a clock step. Before reanchoring, all old monotonic deadlines already due are
reported as missed without sending. A `ClockReset` event records the old and new
wall observations. Pending future deadlines in the old era are superseded. The
new era starts at the next UTC boundary and increments the epoch; repeated wall
timestamps after a backward jump therefore do not reuse task identities.

A pause during which both clocks advance skips overdue slots directly. Suspension
that stops the monotonic clock but advances wall time triggers the clock-reset
path. Small NTP slews retain monotonic cadence; planned wall time remains anchored
to the current era. Actual send time must be retained independently, including
when it predates planned time following a small backward adjustment. Do not cast
that difference blindly to unsigned offsets. Offset schema selection and clock
reset/missing-range persistence are still open integration requirements.

Epoch and sequence are process-local. Persistent identity must additionally
include a boot/process identifier, and must survive spool retry unchanged.

## Result accounting

`internal/model.Result` distinguishes sent operations from outcomes, stores
planned and actual send timestamps, monotonic RTT and scheduling delay, and
records the actual IP. Stable status values are:

| Value | Status | Accounting |
|---|---|---|
| 0 | OK | Successful observation; RTT may legitimately round down to 0 µs |
| 1 | TIMEOUT | Sent operation: network and service failure |
| 2 | UNREACHABLE | If sent: network and service failure; if unsent: local routing/probe error |
| 3 | REFUSED | Sent operation: service failure, not network packet loss |
| 4 | LOCAL_ERROR | Probe error, potentially before or after sending |
| 5 | DNS_ERROR | Unsent probe error |
| 6 | NOT_SENT | Missed/rejected work; not a network failure |
| 7 | CANCELLED | Explicit cancellation, potentially before or after sending |

`Counts` holds additive totals, so rates can be calculated from total numerators
and denominators across differently sized windows. Cancellation must remain
visible rather than becoming loss. No record is a separate missing-data condition.
Call `Result.Validate` before accepting results across a component boundary.
Failed samples have no valid RTT; consumers must filter by status. The UInt32
microsecond conversion rejects negative/overflowing durations before truncation.

## Verification and measured scope

Deterministic tests use supplied clocks with no sleeps. They cover continuous
and burst cadence, UTC boundaries, startup within a window, independent targets,
no completion dependency, burst idle time, multi-hour pauses, clock jumps in both
directions, small slews and invalid observations. An independently enumerated
minute of planned slots is checked against irregular polls to detect omissions
or duplicate accounting. Model tests cover fixed codes, state invariants, weighted
counts and microsecond boundaries.

[Raw planner measurements](../benchmark/evidence/scheduler/benchmark.txt) were
collected with Go 1.27.0, Linux amd64, Intel Xeon 6966P-C on the shared host, default
GOMAXPROCS 192. Each operation processes one second's due work for **all** targets
at a one-second interval, with an empty callback. Three 500 ms repetitions gave:

| Targets | Time per full poll | Allocations per poll |
|---:|---:|---:|
| 10 | 506–507 ns | 0 |
| 100 | 10.14–10.29 µs | 0 |
| 1,000 | 134.9–136.2 µs | 0 |
| 10,000 | 1.545–1.592 ms | 0 |

These are planner-only measurements, not achieved network throughput, process CPU
usage, real timer jitter, collector cost or database performance. Initialization
allocates heap entries; zero allocations applies only to steady-state polling.
CPU/heap/mutex/block profiles were captured for the 10,000-target benchmark;
CPU and allocated-heap summaries are retained under `benchmark/evidence/scheduler/`.
The heap profile also includes benchmark harness and profiler allocations. No
performance optimization has been justified solely from a synthetic throughput
number.

Reproduce from a local copy of the repository (not its NFS-backed checkout):

```sh
go test ./internal/scheduler -run '^$' -bench BenchmarkPlanner -benchmem -benchtime 500ms -count 3
go test ./internal/scheduler -run '^$' -bench 'BenchmarkPlanner/10000$' -benchtime 2s \
  -cpuprofile /tmp/netprobe-scheduler-cpu.pprof \
  -memprofile /tmp/netprobe-scheduler-heap.pprof \
  -mutexprofile /tmp/netprobe-scheduler-mutex.pprof \
  -blockprofile /tmp/netprobe-scheduler-block.pprof
```
