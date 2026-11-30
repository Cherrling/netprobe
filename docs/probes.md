# Probe backends

Status: the Linux TCP Connect and ICMP backends are implemented, along with DNS
cache and collector components, integrated by the [runtime engine](runtime.md).
The experimental Linux `run` CLI connects them to durable ClickHouse delivery.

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

## Shared ICMP sockets

The Linux backend now supports ICMP Echo over IPv4 and IPv6 with `ping` (datagram)
and `raw` sockets. It opens at most one socket per enabled address family and uses
one epoll goroutine, a deadline heap, bounded request/result buffers, and a reused
send buffer. No external ping process, per-target socket, per-packet goroutine or
per-packet Go timer is used. Accepted capacity remains reserved until results are
consumed, matching the TCP contract. A successful `sendto` sets sent=true; a failed
submission is a local error with no send timestamp. Shutdown cancels and retains
all accepted operations without waiting for a result consumer.

Every payload starts with a random 128-bit backend nonce and a non-reused 64-bit
serial. The ICMP sequence is the serial's low 16 bits. Replies must match socket,
actual source IP, identifier, sequence, nonce, serial and expected length. Ping
mode obtains the kernel-assigned identifier from `getsockname`; raw mode uses an
identifier selected from the nonce. Out-of-order replies use the serial map;
completed/expired entries are removed, so duplicates and late packets cannot
complete another task. Exhaustion of the 64-bit serial refuses further sends
rather than reusing identities. IPv4 checksums are generated and verified;
Linux ICMPv6 sockets handle the IPv6 pseudo-header checksum.

The backend enables `IP_RECVERR`/`IPV6_RECVERR` and reads `MSG_ERRQUEUE`. It matches
quoted Echo requests using the same nonce, serial and destination checks, with
errors classified from Linux `sock_extended_err`. Destination Unreachable,
Time Exceeded and IPv6 Packet Too Big map to UNREACHABLE when attributable to a
sent request; local error-queue origins map to LOCAL_ERROR. Error queues are
drained before new sends and stale socket errors cleared, so a socket error from
another target is not charged as this target's network loss.

**Short-quote limitation:** routers may quote only the original IP header and
8-byte ICMP header. That contains no payload nonce. Such an error cannot be
safely associated after sequence reuse or distinguished from a foreign request,
so it is ignored diagnostically and the original probe can time out. This favors
avoiding false attribution over reporting a guessed failure reason. The `Ignored`
counter includes short quotes, foreign packets, malformed data, duplicates and
late responses; raw mode also sees irrelevant Echo requests. It is not a loss
counter. Full quoted requests have been verified through real kernel error queues
in both modes and both families. Namespace routing/netem fault coverage is still
incomplete.

Direct Go `syscall` socket access was selected instead of adding x/net/icmp:
the backend needs nonblocking epoll integration and Linux error-queue ancillary
data to attribute errors on shared sockets. This is deliberately Linux-specific,
with arm64 cross-compilation checked. The code does not open arbitrary protocols
or provide a platform compatibility stub.

## ICMP permissions and validation

Prefer `runtime.icmp_mode: ping`. It needs the process group permitted by Linux
`net.ipv4.ping_group_range`; it does not require root or `CAP_NET_RAW`. Raw mode
requires `CAP_NET_RAW`, which can be assigned to a non-root service through
systemd capabilities. The program never changes host sysctls, elevates itself,
or silently falls back to raw mode. Select only the required address families;
opening an unavailable requested family fails startup visibly.

On this host, ping socket creation returned EACCES and raw creation returned
EPERM. Host-only integration tests therefore explicitly skip. Actual network
validation ran in disposable containers with `--network none`, exercising only
loopback. The ping suite ran as UID/GID 65534 with all capabilities dropped and
that container's ping group range set to 65534. Raw suites had only NET_RAW added.
Sysctl changes were confined to each container network namespace.

`NETPROBE_RACE=1 bash scripts/test-icmp.sh` passed six scenarios:

- Non-root ping: IPv4, IPv6, IPv4-mapped addresses, concurrent requests and close.
- Raw: the same basic socket tests.
- Ping and raw with IPv4 Echo responses disabled: real timeout, cancellation of
  a sent packet, and a simultaneous successful IPv6 target.
- Ping and raw with both Echo families disabled: real injected IPv4/IPv6
  Destination Unreachable errors, covering full and minimal quotes.

The script sets `NETPROBE_ICMP_REQUIRED=1`, turning unavailable permissions into
failures rather than silently skipping its selected network scenarios. Tests for
mutually exclusive scenarios still show explicit skips; the complete matrix
covers each scenario. The injector itself requires NET_RAW even when the backend
under test uses a ping socket. All test containers are removed automatically.

Raw logs, exact image ID and toolchain/kernel information are retained in
[`benchmark/evidence/icmp/`](../benchmark/evidence/icmp/). Host unit tests validate
sequence wrap, out-of-order/duplicate/late responses, wrong source/socket/ID/nonce,
checksums, control-message parsing and malformed/short packets. Packet parsing
fuzzing passed 1,122,395 executions in a 10-second requested run. Formatting, vet,
ordinary tests and host race tests passed; Linux arm64 cross-compilation passed
without execution. These checks do not establish high-rate/long-duration ICMP
performance or complete the application runtime.

Primary API references: [Linux IP error queues](https://man7.org/linux/man-pages/man7/ip.7.html),
[ICMP sockets](https://man7.org/linux/man-pages/man7/icmp.7.html), and
[raw socket behavior and capabilities](https://man7.org/linux/man-pages/man7/raw.7.html).
