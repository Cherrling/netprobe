# Persistence and delivery

The Linux `run` command connects the engine, bounded batch encoder, durable
`internal/spool` queue and native ClickHouse writer. Queue component fault tests
and real process recovery tests cover different boundaries; neither establishes
exactly-once ingestion. See [runtime](runtime.md) for lifecycle and stage budgets.

## Durable boundary

Each segment is one immutable batch. The caller encodes observations and passes
the payload, record/slot counts and enclosing planned time range. The queue
generates a cryptographically random 128-bit batch ID, retained with the payload.
Observation identities inside the payload must also survive retries unchanged.
The queue treats payload bytes as opaque; the writer must validate their schema.

An append writes a private temporary file, syncs the file, renames it to its final
sequence-and-ID filename, then syncs the directory. Only then does Append return
success and a batch ID. The parent directory is synced on Open so creation of the
queue directory is durable. Its parent must already exist.

A versioned 84-byte binary header contains the sequence, batch ID, UTC time bounds
(seconds and nanoseconds), record/slot counts, payload length and CRC32C over the
header and payload. Full timestamps preserve nanosecond precision and backward
clock ranges supplied in sorted order. CRC32C detects accidental damage; it does
not authenticate data against someone who can modify the private directory.

The writer order is persist → INSERT → acknowledged success → Ack.
Ack removes only the oldest identified batch and syncs the directory. An old
acknowledgement cannot remove a different batch. If overflow evicted an in-flight
batch, its later Ack returns ErrNotFound. A successful INSERT whose acknowledgement
is lost must replay the same batch ID. Native token-window and logical record deduplication are tested separately in
[database.md](database.md); this queue alone does not establish exactly-once
delivery or an end-to-end replay protocol.

## Bounds and overflow

Both total allocation and file count are bounded. The byte budget charges each
segment rounded up to the filesystem's block size, or the actual allocated blocks
on recovery if greater. Append reserves this charge before creating its temporary
file. After file sync it verifies allocation did not exceed its reservation;
unexpected filesystem over-allocation produces an explicit uncertain error.
Filesystem directory/inode/journal overhead is additional to this data budget.
There are at most 4,096 retained segments, one temporary file and one empty lock
file. The file limit may be reached before the byte budget for small batches.

A segment cannot exceed the configured segment size including its header, with
a hard maximum of 64 MiB to bound each replay allocation.
An oversized batch is rejected before eviction; the batching layer must
split batches by encoded bytes as well as record count. No record is silently
split by the queue.

With drop_newest, a full queue returns ErrFull with the rejected batch's loss
counts and time range. With drop_oldest, complete oldest batches are deleted until
the new batch fits. The returned loss summary is significant even if a subsequent
append fails. Loss bytes count encoded bytes; Usage counts allocated data bytes.
Counter overflow saturates and sets an explicit flag rather than wrapping.
The integration layer must log these summaries; a queue method does not log on
its own. Logging and persistence of a loss report across a crash are not promised.

Queue memory contains bounded metadata, not retained payload copies. Recovery
streams checksums; Peek allocates at most one configured segment. Callers must
bound their own input and outstanding Peek/INSERT buffers. Methods serialize file
operations with a mutex and are intended for a storage worker, never the probe
timer loop. Local filesystem stalls can block these methods.

## Recovery and failure handling

An exclusive flock prevents simultaneous queue owners. The directory must be
private (0700); files are created with 0600. The queue refuses symlink segments,
hard-linked segments, nonregular files, insecure segment permissions, unknown
filenames/formats and duplicate sequence numbers. Parent directories must be
trusted; this is not a sandbox for hostile paths. Use local storage with reliable
file and directory fsync and atomic rename semantics, not NFS.

Open verifies all committed headers, lengths and checksums before serving data.
It preserves and rejects corrupt committed files instead of silently skipping
them. Operator recovery must preserve evidence and explicitly account for any
removed observations; automatic quarantine/repair is not implemented. Lowering
limits below existing usage fails visibly instead of deleting old data at startup.

An abandoned temporary file was never acknowledged by Append. After all committed
files validate, Open removes that temporary file and reports its byte count.
Its observation count is unknown and is not guessed. A rename completed before a
failed directory sync can instead reappear as a committed batch on restart.

Any uncertain write, rename, deletion or sync result stops further operations
until Close/Open. ErrUncertain may mean the batch exists even though Append
returned no ID, or an acknowledged deletion already happened. Recovery reconciles
actual files and syncs the directory before allowing replay. Callers must avoid
manufacturing a new batch identity for an uncertain existing append.

Unflushed engine windows and output-inbox entries are still volatile. Explicit
overflow, disk failure, corrupt storage and machine/storage loss limit retention.
Crash guarantees depend on the filesystem and hardware honoring fsync. SIGKILL
tests establish process-crash behavior; they do not simulate power loss.

## Durability strategies

The chosen queue uses per-batch fsync plus directory sync, amortized over a
batched payload. This persists before sending but incurs filesystem latency.
Periodic fsync could improve throughput at the cost of a defined crash-loss
interval; it is not implemented as an implicit weaker mode. Persisting only after
an INSERT failure would lose in-memory batches on process crash and is not the
intended reliable mode.

## Verification

Run from a local source copy:

```sh
go fmt ./...
go vet ./...
go test ./...
go test -race ./...
go test -run '^$' -bench BenchmarkDurableBatch -benchmem -benchtime=1s -count=3 ./internal/spool
```

`bash scripts/test-spool.sh` builds a race-instrumented test binary in /tmp and
runs all spool tests in a non-root container with no network and all capabilities
dropped. A dedicated 1 MiB tmpfs enables actual ENOSPC without filling the host.
The disk-full test explicitly skips outside that opt-in environment.

Evidence is in `benchmark/evidence/spool/`. Tests cover restart identity/order,
acknowledgements, both overflow policies, accounting, concurrent producer/consumer,
SIGKILL after acknowledged append, real partial writes under RLIMIT_FSIZE, actual
ENOSPC, injected directory-sync descriptor failure, truncation, checksum/header
damage, unexpected files, symlinks, FIFOs and hard links. Linux arm64 test
compilation passed but was not executed. Native writer TLS and concurrent clients
are tested separately in database.md.
Queue-only tests do not prove INSERT recovery or power-cut behavior. Integrated
network, ACK and process-restart evidence is described below; power-cut recovery
remains unverified.

A short ext4-backed local-disk benchmark ran three repetitions per payload size,
including one file sync, two directory syncs and acknowledged deletion per
operation. 1 KiB batches took 1.00–1.64 ms, 64 KiB took 1.59–1.91 ms, and 1 MiB
took 12.18–14.29 ms. Allocation was approximately 1,758 bytes and 19 allocations
per operation, excluding the caller-owned payload allocated before timing.
Raw results are in `benchmark/evidence/spool/benchmark.txt`. This is a local
Append/Ack measurement, not INSERT throughput, replay decoding, worst-case disk
latency or a power-loss durability test. The spread and fsync cost support
batching observations rather than persisting each probe individually.

## Integrated encoding and delivery

Payload format `NPBATCH1` contains a bounded record count and length/sample-count
framed JSON records. It preserves nanosecond source timing and raw RTT before the
native writer's documented microsecond conversion. Oversized windows split into
stable fragment ordinals before persistence. Decoding rejects unknown fields,
invalid counts, duplicate identities and inconsistent metadata; sample limits
are enforced before allocating result arrays. Startup validates every retained
payload one segment at a time before probing, preserving unsupported or invalid
committed files for recovery. Such files cannot be silently evicted by new data.

An assembler feeds a bounded encoded queue. A separate persistence worker fsyncs
batches while the delivery worker retries the oldest durable batch. No database
availability check gates probe startup. Delivery retries retain the exact batch
ID and ordering, with jittered exponential delays from roughly 125–250 ms up to
8–16 s. Only successful acknowledged writes allow disk deletion. Uncertain disk
I/O stops the pipeline visibly; it does not assign a new identity and continue.

Overflow follows the configured oldest/newest policy and reports records, slots
and planned ranges. An evicted in-flight batch may still reach ClickHouse; its
retention-loss report is conservative, not proof of database absence. Memory
pressure upstream drops newest records with separate accounting. Warnings are
aggregated once per second and flushed on exit. Disk-disabled mode keeps a stable
retry identity only within the process and reports volatile data left at shutdown.

After all input is persisted, retry backoff is interrupted for a final database
attempt. A failed attempt from before input closure does not skip this step.
An unsuccessful final attempt can end a
normal offline shutdown with files retained for restart. This differs from an
unconfirmed disk write or volatile-buffer loss. Physical INSERT duplication is
possible after an ambiguous database result; queries must logically deduplicate.

## Pipeline evidence

`benchmark/evidence/pipeline/` records three real CLI processes, each with its own
node identity and spool, through a controlled native TCP outage, recovery,
offline graceful restart and subsequent disk replay on ClickHouse 26.8.51.4.
All nine process runs reconcile their planned/sent counters with FINAL database
samples and leave empty spools after recovery. A separate 64-target aligned-window
test confirms no normal burst loss through the bounded inbox. Unit/race tests
cover 50-batch recovery, both overflow policies, flush timing, cancellation,
volatile mode and rejection of invalid durable payloads.

That initial network switch does not emulate a lost server ACK or restart the
database process. The subsequent delivery-fault tests below cover those cases
and offline CLI SIGKILL. The CLI disk fault fixture below adds ENOSPC and
corruption startup tests. Long outage and soak tests remain open.
The 10-second framing fuzz run completed 5,230 executions without failure.
Encoding-only benchmarks include validation: 10 samples took 14.7–18.2 µs,
1,000 took 1.24–1.31 ms, and 65,535 took 77.3–86.4 ms across three runs.
They measure neither fsync nor database throughput or sustained process RSS.

## Committed INSERT, lost ACK and process restart

The same ClickHouse script now runs a response-suppressing TCP proxy in four
cases: synchronous and acknowledged asynchronous INSERT, each with token
deduplication enabled and disabled. Before forwarding every server read, the
proxy checks for the inserted row through an independent database connection.
Once committed data is visible, it holds the response, verifies the original
batch is still retained, and breaks the native connection. The real client
receives no success; no artificial error is substituted after Write succeeds.
Restarted delivery preserves the disk batch ID and payload. With merges stopped,
replay leaves one physical row with token deduplication, or two without it; FINAL
returns the same nine samples, sent/success counts and RTT sum in all four cases.

A separate stage stops/starts the actual database container using local disk
storage and stable published ports. It SIGKILLs a real offline probe, counts only
its retained durable slots after reopening the queue, then restarts both sides.
The new probe process also survives another database stop/start without itself
restarting. In the recorded run, 24 pre-crash durable slots plus 1,435 newly planned
slots equal 1,459 database slots after logical deduplication, with an empty spool.
This does not count or promise recovery of in-memory observations at SIGKILL.

The fault tests exposed an exit race: closing input during retry backoff could
retain backlog even after connectivity returned. Delivery now makes a final
attempt after persistence finishes. A focused regression fails on the old code
and passes on the fix; failed and successful raw evidence is retained in
`benchmark/evidence/delivery-faults/`. The fixture also corrected Docker port
changes and a wait shorter than the configured retry bound. These are harness
corrections, not changes to runtime retry delays.

Remaining delivery gates include actual interruption between partition commits,
long outage/overflow under sustained load and power-loss behavior. The current results establish the tested failure
boundaries, not exactly-once delivery or production-scale stability.

## CLI disk exhaustion and corrupt recovery

`bash scripts/test-app-disk.sh` builds the real CLI and a race-instrumented test
harness on local storage. The container is non-root, has no capabilities or
external network, and mounts a dedicated 1 MiB tmpfs. The test checks filesystem
type/size before filling it; it never fills the host disk. The configured spool
cap is 4 MiB, so the fault is actual filesystem ENOSPC, not configured eviction.

After three retained segments, the fixture pauses the CLI, snapshots segment
bytes, fills the mount until ENOSPC, and resumes probing. The CLI reports an
uncertain spool write and fatal error, exits with status 1 within the test bound,
and preserves the original segments. Removing the filler allows queue reopening
and a new CLI run. Its graceful offline shutdown retains recovered plus new slots
exactly (12 + 14 = 26 in the recorded run). The database remains unavailable here;
this test checks local preservation, not an INSERT acknowledgement.

Checksum damage and an unsupported application format with a valid outer checksum
both reject CLI startup before probing. Every committed file remains unchanged.
The checksum fixture explicitly restores the original bytes; no automatic repair
or silent discard is performed by the service. Raw evidence and reproduction
instructions are in `benchmark/evidence/app-disk/`. These short tests do not
establish power-loss behavior, all possible filesystem failures or sustained
throughput under disk pressure.

## Partial partition-state replay

`TestPartitionSubsetReplay` in the ClickHouse harness constructs a database with
one complete monthly partition already written and the original full batch still
on disk. Reopening the queue and replaying that unchanged batch preserves all
24 samples in four logical records across two months in eight sync/async,
deduplication and subset-order cases. Physical duplicates with token deduplication
disabled are removed logically by FINAL with merges stopped.

This is a controlled partial-state test, not an injected interruption inside a
single server INSERT. That stronger fault remains open. See
[database semantics](database.md#cross-partition-replay-scope) and
`benchmark/evidence/partition-replay/` for the exact fixture and limitations.
