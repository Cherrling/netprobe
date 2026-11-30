# Native writer and candidate event table

The native writer is connected to the engine through bounded batching and the
durable disk queue. The Linux CLI implements `run` and SQL-printing `migrate`;
Grafana and production deployment remain outstanding. The table in
`internal/storage/clickhouse/schema.sql` is a tested **candidate**, not a final
production schema selection or a migration guarantee for deployed data.

## Driver and connection behavior

The module pins `github.com/ClickHouse/clickhouse-go/v2 v2.51.0`, using the native
API, TCP transport, LZ4 transport compression and one pooled connection per writer.
It does not use database/sql or HTTP. A batch contains at most 10,000 records and
262,144 samples; each window contains at most 65,535 samples. The pipeline also limits encoded bytes to the configured segment
size and splits oversized windows into stable fragments before persistence.

Operations are serialized with cancellable admission. The write timeout covers
waiting for admission, conversion and the database operation. Cancellation closes
tracked sockets, including a stalled initial Native/TLS handshake. Conversion is
bounded but not a hard real-time deadline for CPU starvation or a suspended
process. A failed handshake also closes the socket explicitly, including abandoned
endpoints when a later address succeeds. The wrapper
preserves the driver's raw socket health check so closed pooled sockets reconnect.

This handling is necessary for the pinned driver: its initial Native handshake
sets its own dial deadline independently of the query context, and a handshake
failure can return before closing the socket. A real loopback test first observed
a 50 ms operation taking 1 second; after the fix, 20 ms parent deadlines and
50 ms operation timeouts close both plain and TLS blackholes within the test's
500 ms tolerance. Unexpected handshake packets also close the connection.
This is a measured behavior of this pinned driver, not a claim about all versions.

TLS requires certificate and hostname verification, TLS 1.2 or newer, and either
system roots or an explicit CA file (at most 1 MiB). The server name defaults to
the endpoint host/IP; an explicit name supports certificate identities behind
an alternate endpoint. There is no skip-verification switch. Wrong CA, wrong
hostname, missing CA and wrong database credentials fail visibly.

Errors preserve operation/category and ClickHouse exception code but omit raw
server/transport messages, which could echo credentials, SQL or data. Driver
debug logging is disabled. Runtime accounts need INSERT on the target table,
not CREATE/ALTER. This does not restrict an INSERT account to its own node ID;
strong database-enforced node isolation is not established here.

The official [Go driver documentation](https://clickhouse.com/docs/integrations/language-clients/go/index)
and pinned driver source were consulted for connection and batch APIs. Original
dependency notices are retained in `third_party/`.

## Logical records and timing

All event kinds share one INSERT destination, avoiding a client batch split across
window, missing-range and clock tables:

| Kind | Payload | Intended query treatment |
|---|---|---|
| 1 | IP-specific window and parallel raw arrays | Probe outcomes and latency |
| 2 | Missing sequence range, count and cadence | Planned-but-not-sent coverage |
| 3 | Clock epoch, previous and current wall times | Clock discontinuity diagnostics |

Windows retain node metadata, target/host/protocol/mode/port, actual IP, epoch,
run/record identity and cadence. Parallel arrays retain sequence, planned offset,
actual send offset, RTT, status, sent flag and scheduling delay. Every array index
represents one original observation, including failures and successful zero RTT.

Window/send/planned wall times use nanosecond precision. Signed send offsets allow
a send time before the window start after a wall-clock step. Unsent entries use a
zero offset with sent=0; zero offset by itself is not a missing-value marker.
RTT uses checked UInt32 microseconds, rounding down sub-microsecond fractions as
defined in the result model. Timing offsets and scheduling delays do not undergo
that RTT quantization. Supported database wall times are 1970 through 2261;
out-of-range values are rejected before INSERT instead of silently clamped.

An unresolved IP is encoded as ip_known=0 and IPv6 ::. IPv4 uses IPv6-mapped
storage and is compared semantically on readback. Missing ranges stay compact;
a million skipped slots do not become a million rows or array elements. For burst
ranges, sequence/count-per-round plus round and packet intervals reconstruct each
planned time. Gap ranges can span windows and partitions; coverage queries must
use cadence/range overlap, not assume the event start lies in the selected range.
Clock records retain both sides of a backwards change.

## Candidate layout and duplicate semantics

The candidate uses ReplacingMergeTree, monthly partitions and sorting by
`(node, target, window_start, run_id, record_id, fragment)`. Immutable record identity
survives retries, rebatching and process restart. A repeated observation must keep
the same sort-key fields and payload. Reusing an identity for different content
violates this contract; database accounts are not treated as adversarial writers.

The `fragment UInt32` column distinguishes immutable pieces of one window.
Fragmentation preserves all sample sequences and the original window start.
Queries aggregate sample counts and raw successful RTTs across fragments, rather
than averaging per-fragment means. Tests retry two fragments under the same and
new batch tokens and retain exactly nine samples in two logical rows.

`migrate` uses initial `CREATE ... IF NOT EXISTS` statements. It will not add
`fragment` or change the sorting key of an older experimental table. Such tables
require an administrator-planned migration before this revision can write them;
no automatic destructive replacement is performed.

Replacement during background merges is eventual. Correctness queries must use
FINAL or equivalent logical deduplication **before** expanding arrays or summing
rates. Direct aggregation over the physical table can count retries twice.
Tests stop merges to prove logical correctness does not depend on a merge having
happened. ReplacingMergeTree is not being claimed as exactly-once ingestion.
See the official [ReplacingMergeTree reference](https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree).

Each INSERT also carries the caller's stable 128-bit batch token. Synchronous
writes explicitly enable insert deduplication. The candidate retains 1,000
non-replicated deduplication entries. Tests lower that to one and demonstrate
that old-token replay creates physical duplicates while FINAL remains correct.
Token deduplication is an optimization with a finite window, not the long-term
correctness boundary. See [retry deduplication](https://clickhouse.com/docs/guides/developer/deduplicating-inserts-on-retries).

Synchronous client batching is the default. Optional asynchronous INSERT uses
wait_for_async_insert=1; the test reads the new observation immediately after
Write returns and repeats the batch. The measured logical result is unchanged.
This proves the tested combination, not every async/dedup/server configuration.

Codec choices begin with ZSTD(1) arrays and DoubleDelta time columns, informed by
the initial D1 experiment. This candidate adds identity, nanosecond offsets,
sent flags and diagnostic events absent from that experiment. Its compression
cost, FINAL query overhead, sort key, granularity, partitions and physical disk
behavior still need full comparative measurement. Do not reuse old bytes/sample
figures as storage estimates for this new table.

## Verification

`bash scripts/test-clickhouse.sh` creates a disposable database container,
throwaway CA/server certificates and local validation copy under /tmp. All
published ports bind to loopback. It runs race-instrumented integration tests,
retains evidence and removes only its own randomly named container.

The default image is ClickHouse 26.8.51.4, pinned by manifest digest in the script.
26.8 is listed as supported in the upstream
[security support policy](https://github.com/ClickHouse/ClickHouse/blob/master/SECURITY.md)
checked on 2026-11-30. A second run against 24.8.14.39 checks the original
experiment baseline; that old version is outside the pinned driver's declared
support range and is not a production recommendation.

The tests verify:

- Three independent clients writing distinct node records concurrently, including
  native TLS writes, authenticated access and an INSERT-only account.
- Every persisted field of the fixture, IPv4/IPv6/unknown IP, exact signed timing,
  sequence, all statuses, compact gaps and backward clock events.
- Same-token retry, new-token duplicate records, expired-token replay, client
  reconnection and async acknowledgement visibility.
- Additive success/sent/network/service/probe/missing/cancellation counters and
  successful RTT sums against the Go reference after duplicate insertion.
- Cancellation before INSERT, malformed batches/SQL identifiers, socket closure
  on timeout and failed handshake, endpoint failover, and pooled reconnection.

The reference after three nodes is 39 window samples, 27 sent, 12 successful,
6 network failures, 9 service failures, 9 probe errors, 3 NOT_SENT and
6 cancellations; successful RTT sum is 3,711 µs. Compact gaps add 3,000,000
planned-but-not-sent slots, independently of those window samples.
Raw duplicate rows increase from 23 to 28 after the expired-token replay, while
the logical count remains 18. After the async test it is 29 physical versus 19
logical records. These are fixture correctness counts, not throughput results.

Raw evidence is in `benchmark/evidence/native/`. Full fmt/vet/test/race checks
run from local storage; Linux arm64 cross-compilation is checked without execution.
The newer end-to-end pipeline evidence is in `benchmark/evidence/pipeline/`
and covers disk-spool replay against 26.8.51.4 only. The earlier 24.8 run predates
fragmentation and pipeline integration. New delivery-fault evidence covers
committed INSERT with its response suppressed, synchronous/asynchronous replay
with token deduplication enabled/disabled, real container stop/start and CLI
SIGKILL recovery. See [reliability](reliability.md) and
`benchmark/evidence/delivery-faults/`. Long outages, partial multi-partition INSERT
recovery, large-scale concurrency and Grafana compatibility remain open.

## Cross-partition replay scope

The candidate partitions by UTC month. ClickHouse documents atomicity per
partition for a multi-partition INSERT, rather than a transaction spanning the
entire batch. Its retry guidance also requires preserving block contents/order
and relevant settings. See [transaction boundaries](https://clickhouse.com/docs/concepts/features/operations/insert/transactions)
and [retry deduplication](https://clickhouse.com/docs/guides/developer/deduplicating-inserts-on-retries).

`TestPartitionSubsetReplay` persists an interleaved four-record batch containing
two records in each of two months, writes one complete month's subset with the
original token, then reopens and replays the unchanged disk batch through the
pipeline. Eight cases cover both months as the existing subset, sync/acknowledged
async INSERT, and token deduplication enabled/disabled. Every case returns four
logical records and 24 samples across two partitions. Token deduplication leaves
four physical rows; disabling it leaves six, while FINAL remains correct.
Merges are stopped throughout the correctness check.

This deliberately seeds a partial-commit state. It does not interrupt one real
INSERT between partition commits, and does not establish behavior for arbitrary
partial blocks, changed server block sizing or concurrent async batch coalescing.
Actual mid-INSERT server interruption remains a fault-injection gate. The test
never seeds a subset within one partition: reusing a token for altered content
violates the writer's immutable-batch contract.

A database acknowledgement is also not automatically a hardware-flush guarantee.
The transaction reference describes `fsync_after_insert`/quorum requirements for
stronger durability. The current fixture does not establish power-loss survival;
production durability settings and their cost must be included in deployment and
performance decisions, independently of the probe's local fsync boundary.
