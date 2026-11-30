# Persistence and delivery

The Linux `internal/spool` queue is implemented and tested independently.
The native ClickHouse writer is also tested independently; batch encoding and
engine-to-spool integration are not implemented yet. The CLI still cannot run a
durable monitoring pipeline.
This document distinguishes the queue's verified behavior from intended delivery.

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

The intended writer order is persist → INSERT → acknowledged success → Ack.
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
An oversized batch is rejected before eviction; the future batching layer must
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

Unflushed engine windows and output-channel entries are still volatile. Explicit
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
INSERT outages, lost database ACK, spool-backed multi-node replay and power-cut
recovery remain unverified.

A short ext4-backed local-disk benchmark ran three repetitions per payload size,
including one file sync, two directory syncs and acknowledged deletion per
operation. 1 KiB batches took 1.00–1.64 ms, 64 KiB took 1.59–1.91 ms, and 1 MiB
took 12.18–14.29 ms. Allocation was approximately 1,758 bytes and 19 allocations
per operation, excluding the caller-owned payload allocated before timing.
Raw results are in `benchmark/evidence/spool/benchmark.txt`. This is a local
Append/Ack measurement, not INSERT throughput, replay decoding, worst-case disk
latency or a power-loss durability test. The spread and fsync cost support
batching observations rather than persisting each probe individually.
