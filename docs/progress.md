# Implementation ledger

The full scope is `GOAL.md`. Checked items require recorded evidence.

- [x] Inspect initial repository: only user-supplied GOAL.md, no commits or remotes.
- [x] Consult primary ClickHouse, Go ICMP and Grafana documentation.
- [x] Define initial architecture and semantics in architecture.md.
- [ ] Phase 1: deterministic generator; model/codec/layout/query/merge experiments;
  storage report; production schema decision.
- [x] Phase 2: strict configuration, scheduler, ICMP/TCP, collector, unit tests.
- [ ] Phase 3: native writer, durable bounded spool, deduplication and recovery.
- [ ] Phase 4: four provisioned Grafana dashboards and verified queries.
- [ ] Phase 5: scale tests, network fault injection, soak and profiles.
- [ ] Phase 6: deployment, CI, multiarch, engineering report and full audit.

Every acceptance item in GOAL.md sections 19, 23 and 24 remains unverified until
linked to a test/result. In particular a database compression experiment alone
does not establish deployability, reliability, or real probe performance.

## Current evidence and next action

Initial experiment: `docs/benchmark.md` and `benchmark/evidence/initial/`.
The deterministic Go generator and local Docker harness run successfully; twenty
DDL/data variants completed on real ClickHouse 24.8.14.39 with 216,000 samples.
Generator formatting, vet, unit tests and race tests passed from local storage.
Phase 1 remains open: expand timing roundtrip/query checks, add long-duration data,
concurrent inserts/replay, engine/dedup experiments and merge resource analysis.
Do not select a production schema from the small initial experiment alone.

Runtime work directories are `/tmp/netprobe-work` (Go validation),
`/tmp/netprobe-bench-first` (original results), and `/tmp/netprobe-windows.jsonl`
(reproducible generated input). None is needed to reproduce committed evidence.
The scratch container `netprobe-benchmark` was removed after capturing results.
Shared-memory writes require
sandbox escalation, so build work used local `/tmp` instead of the NFS checkout.

## Configuration milestone

Implemented strict YAML parsing, default/target inheritance, environment password
expansion and redaction, IDs/address/port validation, scheduling bounds, bounded
resource settings, and `netprobe check`/`version`. See `docs/configuration.md` and
`config.example.yaml`. Dependency pinned: go.yaml.in/yaml/v3 v3.0.6, original
MIT/Apache notices retained in `third_party/`.

Validation from `/tmp/netprobe-work`: `go fmt ./...`, `go vet ./...`,
`go test ./...`, `go test -race ./...` passed. A 10-second, four-worker config
fuzz run passed after 180,982 executions. Source tests cover inheritance,
explicit-zero rejection, unknown/duplicate fields, YAML injection resistance,
password redaction, malformed input, mode/port/time/resource bounds and the CLI.
This completes the config/CLI-check subset of Phase 2, not probe execution.
Linux amd64 and arm64 CLI builds passed with `CGO_ENABLED=0` and
`-buildvcs=false` (the local validation copy has no Git metadata). The amd64
binary printed `configuration valid: 4 targets` for the example and
`netprobe dev` for version. arm64 was cross-compiled, not executed.

## Result model and scheduler milestone

Implemented `internal/model` with fixed status codes, sent/unsent validation,
RTT microsecond bounds and additive error counters. Implemented
`internal/scheduler` with a heap, UTC-aligned continuous windows, burst rounds,
monotonic cadence, compact missed ranges, and clock-step epochs. No goroutine or
timer is allocated by the planner. Deterministic tests cover irregular polling,
missing/duplicate slot accounting, pauses and both clock-step directions.

`go fmt ./...`, `go vet ./...`, `go test ./...` and `go test -race ./...` passed
from the local validation copy. Planner benchmarks ran at 10/100/1000/10000
targets with three repetitions; CPU/heap/mutex/block profiles were captured.
Scope, results and reproducible commands are in `docs/scheduling.md`; raw timing
and profile summaries are in `benchmark/evidence/scheduler/`.

Next implementation work: runtime timer loop and persistence. Compact missing ranges and clock-reset events
must be durably represented; current planner events alone do not meet storage
acceptance. A process identity must augment epoch/sequence before persistence.
Database experiments remain open as described above.

## TCP backend milestone

Implemented the Linux TCP Connect backend with one epoll loop, nonblocking
IPv4/IPv6 sockets, a deadline heap, and capacity retained through result
consumption. Success closes immediately without application data. Refusal,
timeout, routing failures, local errors and pre/post-submission cancellation have
separate outcomes. Shutdown preserves every accepted result and does not wait on
its consumer. `runtime.tcp_max_inflight` replaces the unused planned worker count.
Validation also rejects IPv4-mapped unspecified addresses before connecting.

Current-source fmt, vet, ordinary tests and race tests passed in the local copy.
Real loopback tests cover IPv4/IPv6, no application bytes, refusal, timeout,
capacity/backpressure, concurrent submit/close, active cancellation and target
isolation. Linux arm64 test-binary cross-compilation passed (not executed).
Short loopback benchmarks at capacities 1/64/1024 are retained in
`benchmark/evidence/tcp/`, with reproduction commands and limits in
`docs/probes.md`. No external targets or privileged network changes were used.

This is a backend component, not a runnable end-to-end probe. Runtime orchestration
and all storage/Grafana work remain open.

## Shared ICMP backend milestone

Implemented ping/raw IPv4/IPv6 with two shared sockets at most, one epoll loop,
bounded outstanding requests/results and a deadline heap. Random backend nonce
plus monotonic serial identifies each payload across sequence wrap. Matching
validates socket, target address, identifier, sequence and payload; duplicate and
late replies cannot complete a second operation. Linux error queues attribute
quoted ICMP errors using the same identity. Short quotes lacking the nonce remain
unattributed and may lead to timeout; this limitation is explicit in probes.md.

Real network tests passed in six isolated container scenarios, all with Go race
instrumentation: non-root ping, raw with NET_RAW, IPv4 Echo suppression in each
mode, and IPv4/IPv6 Destination Unreachable injection in each mode. Full and
minimal quotations were tested through actual kernel error queues. The host
denies ICMP socket creation, so host-only socket tests explicitly skip; container
tests require socket availability and fail rather than skipping on permission.
Raw logs and image/kernel/toolchain evidence are in `benchmark/evidence/icmp/`.
Reproduce with `NETPROBE_RACE=1 bash scripts/test-icmp.sh`.

Formatting, vet, unit tests and host race tests passed. Packet parsing fuzzing
passed 1,122,395 executions. Linux arm64 ICMP test-binary cross-compilation passed
(not executed). Normal host tests also cover malformed packets, sequence wrap,
out-of-order responses, duplication, timeout boundaries, foreign packets and
serial exhaustion. High-rate ICMP/long-duration/netem tests remain open.

Next: runtime orchestration, then native writing/spool integration. Database schema/dedup experiments and all
remaining acceptance requirements still apply; no end-to-end run claim is made.

## DNS cache milestone

Implemented a bounded asynchronous resolver with shared hostname entries, literal
IP bypass, periodic refresh, stable address selection, explicit expiration and
immediate invalidation on lookup failure. Lookup workers are bounded and cancelled
on close. Probe dispatch reads snapshots rather than performing DNS inline.
Unit tests and a real loopback UDP DNS fixture cover successful resolution,
SERVFAIL, changing addresses, shared names, expiry and worker limits. Formatting,
vet, tests and race checks passed in the local validation copy. See
`docs/resolution.md`; runtime wiring remains outstanding.

## Window collector milestone

Implemented bounded reservation/completion collection with IP-specific logical
windows, ordered raw results, explicit sealing and pending-result tracking.
Partial shutdown waits for real backend outcomes; it does not invent sent state.
Completed records receive a process/run identity plus a stable record counter.
Compact missing ranges and clock-change records retain timing and cadence metadata
without expanding long pauses into per-slot allocations. Replay must preserve
these identities; actual durability and the final database representation remain
unimplemented.

Tests verify out-of-order completion, duplicates, wrong IP/time rejection, DNS
A→B→A splits, unknown-IP DNS failures, capacity exhaustion/release, million-slot
gaps, arithmetic overflow, clock reset, partial shutdown and JSON raw-data
roundtrips. A direct planner/collector test crosses pauses and a backward clock
step and checks every dispatched result survives once. All current modules passed
fmt, vet, tests and race checks in `/tmp/netprobe-work`; new collector integration
tests passed race checks after addition. See `docs/scheduling.md`.

Next required work is the runtime loop and native ClickHouse/spool pipeline, with
the remaining database experiments, dashboards, deployment and acceptance audit
still open. The CLI is still check/version only.

## Runtime integration milestone

Implemented `internal/engine.Run`: one scheduling timer, bounded transport
result receivers, global admission, DNS snapshots, collector reservations,
nonblocking record output, aggregated loss diagnostics and graceful cancellation
with real sent/unsent outcomes. Runtime configuration now bounds collector samples
and DNS workers/timeouts. The record envelope carries windows, missing ranges and
clock changes, with checked time bounds for loss accounting.

Current-source formatting, vet, unit and race checks passed in the local copy.
Six engine tests passed with race instrumentation in an isolated non-root
container, including mixed TCP/ICMP IPv4/IPv6, blocked output, sample exhaustion,
active cancellation and target isolation. The same script reran the existing six
ICMP scenarios successfully. Raw engine logs and environment metadata are retained
in `benchmark/evidence/engine/`; reproduce with
`NETPROBE_RACE=1 bash scripts/test-icmp.sh`. Linux arm64 engine test compilation
passed; that binary was not executed. See `docs/runtime.md`.

Next required work is native ClickHouse writing and durable spool integration.
Queued output is not durable, and overflow currently drops the newest in-memory
record with explicit accounting. Storage experiments, Grafana, scale/soak tests,
deployment and the full acceptance audit remain open. CLI remains check/version.

## Durable queue milestone

Implemented a Linux immutable-segment queue with stable random batch identities,
CRC32C covering header and payload, file fsync, atomic rename, directory fsync,
exclusive ownership, ordered acknowledgements and restart recovery. Byte accounting
uses filesystem allocation blocks; a separate 4,096-segment limit bounds metadata
and filesystem overhead. Both overflow policies return explicit counts/time
ranges. Segments are capped at 64 MiB in both queue and configuration to bound
replay allocation. Uncertain I/O requires reopening; corrupt committed segments
are preserved and rejected. No automatic repair or exactly-once claim is made.

Local fmt, vet, ordinary/race tests passed; Linux arm64 cross-compilation passed
without execution. The isolated non-root race-test container exercised actual
ENOSPC on a dedicated tiny tmpfs, partial writes via RLIMIT_FSIZE, SIGKILL,
directory-sync failures, checksum/truncation/header damage, concurrent queue
access and overflow. File-count retention is tested with 4,096 actual persisted
segments and recovery. Evidence and short per-batch fsync measurements are in
`benchmark/evidence/spool/`; reproduce with `bash scripts/test-spool.sh`.
See `docs/reliability.md` for precise boundaries and measured costs.

The queue is not connected to the runtime yet. Next work remains native
ClickHouse batch encoding/writing, durable retry and schema/dedup experiments.
Database outages, lost INSERT ACK, multi-node replay and TLS are not verified.
Grafana, deployment, scale/soak and the full GOAL acceptance audit remain open.

## Native writer and logical replay milestone

Implemented the pinned official native Go driver, authenticated/TLS connections,
bounded serialized batch writing, strict record-to-column validation, stable
INSERT tokens, opt-in acknowledged async INSERT and explicit migration SQL output
as a library function. Normal writing issues no DDL. The candidate event table
retains window arrays, compact missing ranges and clock events, with stable
record identity for logical deduplication. It is not the final schema selection.

Real ClickHouse 26.8.51.4 and baseline 24.8.14.39 tests passed with race
instrumentation: three concurrent clients, complete fixture roundtrip including
IPv4/IPv6, nanosecond timing and all statuses, wrong credentials/certificates,
INSERT-only privileges, sync/async replay, expired token windows, endpoint
failover and pooled reconnection. Weighted counts and RTT sums match Go reference
totals even with physical duplicates and stopped merges. Raw evidence is in
`benchmark/evidence/native/`; reproduce with `bash scripts/test-clickhouse.sh`.

A blackhole test exposed the driver's initial handshake timeout/cleanup behavior.
A cancellable tracked transport now enforces operation/parent deadlines and closes
failed handshakes while preserving the driver's pooled socket health check.
Unit/race tests verify 20–50 ms cancellation cases and server-observed closure.
Full fmt, vet, ordinary/race checks and Linux arm64 cross-compilation passed from
local storage; arm64 was not executed. Runtime dependency notices are retained.

Native writing and the durable queue remain separate components. Next work is
bounded batch encoding, engine/queue/writer integration and automatic recovery,
followed by lost-ACK/server-restart fault tests. No end-to-end durability,
exactly-once, production schema/compression, throughput, Grafana or deployment
completion is claimed. All remaining GOAL acceptance gates still apply.

## End-to-end pipeline milestone

The Linux CLI now implements `run` and SQL-printing `migrate`. Bounded record/sample
inbox, versioned framed encoding, stable large-window fragments, fsync persistence
and independent retry delivery connect the engine to ClickHouse. Startup validates
retained payloads before probing; offline startup and graceful offline shutdown
preserve disk data. Stage bounds, overflow, volatile mode and shutdown limits are
specified in runtime.md and reliability.md. Candidate schema adds `fragment` to
the replacement key; old experimental tables require manual migration.

Full fmt, vet, unit/race checks and Linux arm64 CLI cross-compilation passed from
local storage (arm64 not executed). Three real CLI processes completed nine runs
through a controlled native TCP outage, recovery, graceful restart and disk replay
on ClickHouse 26.8.51.4, with exact planned/sent SQL reconciliation. The 64 aligned
target test retained every planned slot. The six isolated ICMP scenarios and
mixed-protocol engine tests passed again. Framing fuzzing passed 5,230 executions;
three encoding benchmark repetitions record costs up to 65,535 samples/window.
Raw evidence is in `benchmark/evidence/pipeline/`; reproduce with the ClickHouse
and ICMP scripts. The network-switch fixture is not a lost-ACK or server-restart
fault, and its short runs do not prove sustained throughput or RSS bounds.

Phase 2's core modules and unit tests are implemented. Phase 3 remains open for
lost ACK, server restart and full-pipeline crash/disk failure validation. Final
schema experiments, Grafana, scale/soak/profiles, deployment/CI and the full
engineering acceptance report remain open. Earlier ledger entries are historical
milestones, not the current CLI availability statement.

## Delivery fault and shutdown correction milestone

Added actual native response suppression after independent confirmation that
INSERT data is visible. Four sync/async × token-deduplication cases preserve the
unacknowledged disk batch through reopening and replay; physical duplicates when
deduplication is disabled still yield the exact logical sample totals under FINAL.
A real offline CLI is SIGKILLed and restarted; the database container is stopped
and started twice with persistent local data. Recovered durable slots plus the
new process's planned slots exactly match the final database count (24 + 1,435 =
1,459 in the retained run), and the spool drains. Unflushed crash data is excluded.

Fixed an observed shutdown/backoff race that skipped a final attempt after input
closed. The regression fails on the preceding code and passes ten race repeats
on the fix. Full vet/unit/race checks, native/TLS/process integration and arm64
CLI cross-compilation pass (arm64 not executed). Raw successes and failures,
harness corrections and reproduction instructions are in
`benchmark/evidence/delivery-faults/`.

Phase 3 still requires full-pipeline disk exhaustion/corruption and partial INSERT
faults. All final-schema, Grafana, scale/soak, deployment and report gates remain.

## CLI disk-fault milestone

Added `scripts/test-app-disk.sh` and a full CLI subprocess fixture in a non-root,
capability-free, network-isolated container. A dedicated 1 MiB tmpfs produces
actual ENOSPC below the configured spool limit. The CLI exits with a fatal,
uncertain-write diagnostic while preserving previously retained bytes. After
freeing space, reopening and running again, old plus new planned slots reconcile
exactly (12 + 14 = 26 in the retained run). Checksum corruption and valid-checksum
unsupported payloads reject startup before probing without changing committed
files. No production code change was needed.

Full vet/unit/race checks passed from local storage; the isolated CLI fixture
passed with raw evidence in `benchmark/evidence/app-disk/`. Database recovery
remains covered by the separate delivery-fault suite. Phase 3 still needs partial
multi-partition INSERT validation; sustained faults/overflow, all database design
experiments, Grafana, scale/soak and deployment/report gates remain open.

## Cross-partition replay experiment

Added a real ClickHouse/durable-pipeline fixture for a seeded whole-partition
partial state. The persisted full batch interleaves two records per month across
two months. Either month's complete subset is written with the original token,
then the unchanged durable batch is reopened and replayed. All eight combinations
of subset, sync/async and token deduplication pass: four logical rows, 24 samples,
two partitions; physical rows are four with token deduplication and six without.
Merges remain stopped so the result depends on query-time correctness.

This advances partial-state recovery evidence but does not close the actual
mid-INSERT server-interruption gate. Official transaction and retry references,
immutable-block requirements and server power-loss limitations are recorded in
database.md. Raw evidence is in `benchmark/evidence/partition-replay/`. Full
vet/unit/race checks pass from local storage. The broader schema experiments,
Grafana, sustained faults/soak and deployment/report requirements remain open.

## Grafana query foundation

Added native parameterized SQL for array-based summaries, planned-time buckets
and algebraic compact-gap counting. Real ClickHouse tests apply physical duplicate
INSERTs with merges stopped and compare all seven required time ranges to a Go
raw-data reference. Counts, weighted rates, exact raw quantiles, zero RTT,
all-failure/unsent NULL handling, unknown IP and empty-range absence match.
Thirty additional burst slices verify nanosecond and round-boundary clipping.
A burst prefix-count bug in the initial SQL was found and fixed by these tests.

Full vet/unit/race checks and the real database harness pass. Evidence is in
`benchmark/evidence/queries/`; semantics and limitations are in docs/grafana.md
and grafana/queries/README.md. The fixture spans a year but is small, so it gives
no production long-history performance evidence. Phase 4 remains open: no
provisioned/importable dashboard or verified Grafana datasource integration yet.
The broader database, fault, scale/soak and deployment/report gates also remain.

## Provisioned Grafana dashboards

Implemented four generated dashboard JSON files, native datasource/dashboard
provisioning and a deterministic Python builder. Overview includes weighted
statistics, retained activity/status and separately labeled missing slots;
Latency Detail includes raw quantiles, rates, heatmap, dispersion and actual-IP
transitions; Distribution uses native heatmap/time-series panels; Matrix preserves
source-to-target direction and no-data cells. All five dimension variables and
time ranges are wired. Return-row, execution-time and memory limits fail visibly.

A disposable Grafana 13.0.2 + plugin 4.24.0 + ClickHouse 26.8.51.4 harness passes
162 backend queries across all seven ranges and selected/absent/quoted values.
It checks exact fixture counts, empty denominators, histogram totals, stale paths,
IP changes, matrix absence, result-limit failure and SELECT-only privileges.
Playwright loads every panel, verifies selected-node/quoted-region interpolation
and captures screenshots with no page/query errors. Test feedback corrected a
misleading heatmap count unit, narrow matrix columns and lazy browser-test loading.
Raw evidence is in `benchmark/evidence/grafana/`; reproduction and operational
limits are in docs/grafana.md. Full Go vet/unit/race checks remain passing.

Phase 4's initial dashboards and provisioning are implemented. Production-scale
query optimization and large-cardinality UI behavior remain open, as do the
broader final-schema experiments, faults, scale/soak, deployment and final report.
