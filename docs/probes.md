# Probe backends

Status: the Linux TCP Connect backend is implemented. ICMP, periodic DNS refresh
and the runtime dispatch/collection loop are not yet implemented. The CLI still
supports configuration checking and version output only.

## TCP Connect

`internal/probe/tcp` uses nonblocking Linux sockets and one epoll event loop per
backend. It supports IPv4 and IPv6, configured destination ports and individual
connection timeouts. Requests contain resolved IP literals; DNS does not occur
inside the socket loop. IPv4-mapped IPv6 addresses are normalized to IPv4 before
connecting. A connection is closed immediately on success or failure, with no
application data written. No root privilege or raw-socket capability is needed.

`runtime.tcp_max_inflight` defaults to 64 and cannot exceed `runtime.max_inflight`.
It replaces the earlier design's `tcp_workers`: the implementation has one event
loop, so a worker count would not control anything. The backend reserves a slot
for each accepted request until its result is consumed. Thus queued requests,
active sockets and completed-but-unconsumed results together cannot exceed its
configured capacity. A stalled consumer cannot cause unbounded growth. The
caller must also enforce the cross-protocol `max_inflight` limit.

`TrySubmit` validates and enqueues without waiting on the network. `ErrFull` means
no operation was accepted and the dispatcher must record NOT_SENT. Invalid
requests similarly produce no backend result. Accepted requests each produce
exactly one terminal result, even during shutdown. `Receive` releases the slot.
`Close` prevents further submissions, cancels pending connects, retains all
accepted results in the bounded buffer, closes sockets and wakes waiting
receivers. It completes without needing a concurrent result consumer.

A nonblocking pipe wakes epoll on submissions and shutdown. A heap holds active
connection deadlines; no high-frequency scan of all targets, per-connection
Go goroutine or per-connection Go timer is used. Command handling is limited to
128 submissions per iteration to avoid starving timeouts and completions.
The loop processes all returned readiness events before creating new sockets,
preventing reuse of a closed descriptor from misattributing an event from the
same epoll batch. Closed sockets are removed from the deadline heap and cannot
produce duplicate terminal results.

## Timing and sending semantics

The send timestamp is captured immediately before the `connect` syscall, after
socket creation. A successful connect or `EINPROGRESS` means the kernel accepted
the connection operation; refusal or timeout returned directly by connect also
represents an attempted connection. Immediate routing/permission/resource errors
are recorded as unsent. An error reported after EINPROGRESS retains sent=true.

For TCP, sent=true counts a kernel-accepted connection attempt, **not** the number
of wire packets or SYN retransmissions. Neither TCP connect nor ICMP socket
submission can prove physical transmission on the wire. This distinction must
remain in Grafana descriptions and rate definitions. Network unreachable before
submission is a local/probe problem; unreachable after submission is a network
failure. Refused connections are service failures, separately from timeout/loss.

RTT uses monotonic time from connect invocation to observing completed handshake.
It includes local syscall and event-loop observation overhead; it is not a packet
capture timestamp. Schedule delay includes the supplied planner delay plus time
spent in the backend queue/socket setup. UTC send timestamps are stored separately.
A completion first observed at/after its deadline is a timeout. Failed samples
retain no valid RTT. Cancellation before submission has no send timestamp;
cancellation of a pending connect preserves its actual submission timestamp.

## Validation

Real local tests cover successful IPv4 and IPv6 handshakes, no application bytes,
prompt close, refused connections, timeout, queued/active cancellation, concurrent
submission/close, shutdown without a consumer, capacity release, and malformed
requests. A bound but non-listening socket reserves a refusal-test port. A filled,
unaccepted loopback listen queue provides a controlled timeout destination without
contacting any third-party address. A separate fast target completes while that
queue's target remains pending, checking target isolation. Errno classification
is unit-tested; full routing/firewall fault injection remains required.

Current-source formatting, vet, ordinary tests and race tests passed from a local
`/tmp/netprobe-work` copy. Linux arm64 test-binary cross-compilation passed; it was
not run on an arm64 host. These results do not yet prove complete application
shutdown, persistence, DNS change handling or high-scale long-term stability.

## Local performance sample

[Raw benchmark output](../benchmark/evidence/tcp/benchmark.txt) uses Go 1.27.0,
Linux amd64, Intel Xeon 6966P-C and default GOMAXPROCS 192 on the shared host.
The server accepts and closes connections in one goroutine. The benchmark submits
one batch, consumes every result, then submits the next batch. One 300 ms run per
batch size measured approximately:

| Outstanding capacity / batch | Connections per second | Wall time per batch |
|---:|---:|---:|
| 1 | 17,725 | 56.4 µs |
| 64 | 25,955 | 2.47 ms |
| 1,024 | 26,929 | 38.0 ms |

Allocations in the raw output are per **batch** and include the Go loopback server.
These short local observations are not a production throughput guarantee or WAN
latency measurement. No kernel tuning or external-host load was used. No
optimization claim is made from one run.

Reproduce from a local source copy:

```sh
go test ./internal/probe/tcp -v
go test -race ./internal/probe/tcp
go test ./internal/probe/tcp -run '^$' -bench BenchmarkLoopbackConnect -benchmem -benchtime 300ms
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go test -c -o /tmp/netprobe-tcp-arm64.test ./internal/probe/tcp
```
