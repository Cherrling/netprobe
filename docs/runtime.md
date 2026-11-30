# Runtime engine

`internal/engine.Run` now executes the scheduler, DNS cache, TCP/ICMP backends and
collector together. It accepts a validated configuration, context, structured
logger and a buffered `model.Record` output channel. The caller owns channel
closure after Run returns. The native writer and disk queue have separate
integration tests. The CLI remains `check`/`version` until those components are
connected; this component is not yet a deployable standalone monitoring service.

## Scheduling and admission

One timer drives fixed-rate scheduling, waking at least once per second for
clock-step detection and loss reporting. No database call occurs in the loop.
Each enabled transport has one result receiver; transport implementations retain
their bounded event loops. A shared in-flight counter covers both protocols,
including completed results waiting in the engine's bounded completion channel.
The TCP backend additionally enforces `tcp_max_inflight`.

A dispatch reads the current DNS snapshot and reserves a collector slot before
submission. The request pins that IP. An unresolved name becomes an unsent
DNS_ERROR. Capacity rejection becomes NOT_SENT; global admission and collector
exhaustion can be recorded as compact missing ranges. Other submission failures
become LOCAL_ERROR. Backend results are checked against reservations and unexpected
backend termination stops the engine visibly.

DNS refresh uses `dns_workers` (default 4, 1–64), `dns_lookup_timeout` (default 5 s,
1 ms–1 min) and `dns_refresh`. For many unique slow-resolving names, provision
sufficient DNS concurrency for the requested refresh rate. The cache bounds stale
answers even if demand exceeds its lookup capacity. Literal IPs bypass DNS.

The collector is limited by `max_buffered_samples`, default 262,144, validated
between `max_inflight` and 1,000,000. It includes reserved and completed samples
until the window is transferred. This is a sample-count bound, not a measured
byte/RSS guarantee. The persistence layer must separately bound retained output
and INSERT batches by their memory cost; that integration remains outstanding.

## Output pressure and data loss

An output channel can contain windows, compact missing ranges and clock changes.
Every record keeps its run/record identity for eventual durable retry. Channel
sends are nonblocking. If full, the engine drops the newest record, counts the
lost records and affected planned slots, and accumulates their planned time range.
Warnings are aggregated to at most once per second during operation and flushed
on exit. No per-success INFO log is written. Clock records have zero probe slots
but still count as lost records if discarded.

This in-memory overflow rule is separate from the disk spool overflow
policy (see [queue recovery](reliability.md)); the queue is not yet connected.
Output-channel acceptance is **not** database acknowledgement or durability.
The engine cannot preserve unbounded data when its consumer stops. Tests verify
that retained plus explicitly dropped slot counts equal generated slots while
probing continues against a real local TCP service.

## Shutdown and observability

Cancellation first stops dispatch, seals partial windows, then closes transport
backends and the DNS cache. Result receivers continue draining accepted operations,
including cancellations with their actual sent flag. Collector windows become
available only after all their reservations terminate. One configured shutdown
timer covers sealing/collection and backend/cache cleanup. Expiration returns an
error and logs outstanding/unconfirmed counts and an enclosing time range; it
does not claim unconfirmed observations were retained.

The engine reports startup, periodic status, loss summaries and shutdown. Status
includes in-flight operations, buffered samples, successful/sent outcomes, network
and probe failures, maximum scheduling delay and DNS counters. Returned stats also
include submitted operations, emitted/dropped records and high-water marks.
Writer latency, spool occupancy and confirmed database delivery require the next
pipeline stage; emitted-record counters must not be read as INSERT success.

## Verification

Current-source `go fmt ./...`, `go vet ./...`, `go test ./...` and
`go test -race ./...` passed from a local source copy. Real loopback tests cover
continuous and burst TCP, complete shutdown accounting, a stalled output consumer,
collector exhaustion, a slow target alongside a successful target, and preserving
sent cancellation results. Envelope range tests check continuous/burst arithmetic
and overflow handling. Linux arm64 test compilation was checked, not executed.

The container workflow `NETPROBE_RACE=1 bash scripts/test-icmp.sh` also exercises
the full engine with TCP, ICMP IPv4 and ICMP IPv6 together as a non-root user,
without network access beyond loopback. It retains test logs and environment
metadata in the printed temporary directory. Recorded evidence is in
`benchmark/evidence/engine/`. These tests establish pipeline
behavior up to the output channel; they do not establish ClickHouse outage
recovery, spool durability, high-scale fairness or long-duration stability.
