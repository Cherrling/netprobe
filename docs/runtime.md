# Runtime and delivery lifecycle

The experimental Linux `netprobe run --config config.example.yaml` command
connects scheduling, DNS, TCP/ICMP, window collection, bounded encoding, disk spool
and native ClickHouse delivery. First print and review the candidate schema with
`netprobe migrate --config config.example.yaml`; an administrator must apply it.
The runtime account needs INSERT, not DDL. The spool parent directory must exist
and be writable by the service user. See [configuration](configuration.md) and
[database compatibility](database.md) before using existing experimental tables.

Startup opens the native writer without requiring a reachable database, locks the
spool, checks checksums and validates every retained payload before starting
probes. Invalid committed data is preserved and startup fails visibly. Recovery
can take time proportional to retained bytes. Database unavailability alone does
not prevent probing or local persistence.

## Scheduling and admission

One timer drives fixed-rate scheduling, waking at least once per second for
clock-step detection and loss reporting. No database call occurs in the loop.
Each enabled transport has one result receiver and bounded event loops. A shared
in-flight counter covers both protocols, including completed results waiting in
the engine's bounded completion channel. TCP additionally enforces
`tcp_max_inflight`.

Dispatch reads a DNS snapshot and reserves a collector slot before submission.
Each request pins that IP. An unresolved name becomes unsent DNS_ERROR. Capacity
rejection becomes NOT_SENT; admission or collector exhaustion can become compact
missing ranges. Other submission failures become LOCAL_ERROR. Unexpected backend
termination stops the engine visibly. DNS workers, refresh, expiry and lookup
timeouts are bounded; literal IPs bypass DNS.

## Stage bounds and pressure

`engine.Run` accepts a nonblocking `func(model.Record) bool` sink. The application
uses `storage.Inbox.TryPut`, transferring ownership of immutable records on true.
False drops the newest record with explicit record/slot counts and planned range.
This callback must never perform I/O or block the scheduler.

| Stage | Bound |
|---|---|
| Collector, including pending reservations | `runtime.max_buffered_samples` |
| Output inbox | A separate `max_buffered_samples` sample budget and `max(1024, 2*target_count)` record slots |
| Assembler | One source record, at most 64 MiB of encoded frames, and one pending batch |
| Encoded queue | `writer.buffer_batches`; capacity × segment size ≤ 256 MiB |
| Each batch | Segment size minus 84-byte disk header, configured record count, ≤ 262,144 samples |
| Disk queue | Configured allocated-byte cap and 4,096 files |
| Delivery | One decoded batch and one serialized native operation |

The assembler, persistence and delivery workers run independently. Database
outages do not block fsync of newly encoded batches. Full upstream buffers can
still cause explicit loss while probes continue. Gaps have zero raw samples but
consume record slots; arbitrarily long missed ranges stay compact.

These are stage bounds, not a measured total RSS guarantee. Slice capacity,
encoder scratch space, native driver buffers, sockets and runtime overhead add
memory. Collector and inbox budgets are separate. See [reliability](reliability.md)
for durable overflow, retry identity and disk-disabled semantics. Inbox acceptance
and encoded-record counts do not mean durable persistence or database success.

## Shutdown and observability

SIGINT/SIGTERM first stops dispatch. The engine seals partial windows, closes
transports and DNS, and drains actual accepted outcomes, preserving their sent
flags. After engine completion the application closes the inbox. Encoding and
persistence drain it before storage exits. Healthy delivery drains disk backlog;
after persistence finishes, a final write attempt interrupts retry backoff. If
the database remains unavailable, files may remain
for restart without claiming successful delivery.

One overall application shutdown deadline covers producer and storage cleanup.
The CLI also starts a signal watchdog, covering startup/recovery before the
application loop is available. A second signal uses the default process behavior.
At deadline the CLI exits with failure and reports known retained/queued counters
plus explicitly unknown unconfirmed probe counts. In-memory records are not
crash durable. A blocked kernel I/O operation may outlive the library return;
process exit is the CLI's final boundary, not a real-time disk/power guarantee.

Structured logs include engine outcomes, scheduling delay, DNS counters, bounded
loss summaries, storage retries, delivered counts, maximum write latency and disk
occupancy. Loss warnings aggregate once per second and flush at exit; status is
periodic rather than per-success. Eviction, volatile loss and uncertain I/O are
reported separately. There is no HTTP management listener.

## Verification

Full fmt/vet/unit/race checks pass from local storage; Linux arm64 is
cross-compiled, not executed. Loopback tests cover burst/continuous TCP, output
pressure, capacity exhaustion, cancellation and target isolation. The isolated
`NETPROBE_RACE=1 bash scripts/test-icmp.sh` workflow checks mixed TCP/ICMP IPv4/v6
and the six ICMP privilege/error scenarios without public probe targets.

`bash scripts/test-clickhouse.sh` additionally builds and runs three real CLI
processes against ClickHouse 26.8.51.4 through a controlled TCP outage, recovery,
graceful offline restart and disk replay. Their exact planned/sent totals match
logical database samples. A 64-target aligned-window test checks the inbox avoids
normal synchronized-output loss. Evidence is in `benchmark/evidence/pipeline/`.
The subsequent delivery-fault suite verifies actual ACK suppression, database
container stop/start and offline CLI SIGKILL/restart; see
`benchmark/evidence/delivery-faults/`. The isolated CLI disk fixture additionally
checks actual ENOSPC, recovery after space is freed, and corrupt/unsupported-spool
startup rejection (`benchmark/evidence/app-disk/`). Sustained scale and soak tests
remain required before production acceptance.
