# Initial ClickHouse experiment

Status: preliminary measurement; Phase 1 and production selection remain incomplete.

## Environment and reproduction

Measured 2026-11-30 using ClickHouse 24.8.14.39 (`clickhouse/clickhouse-server:24.8-alpine`), Go 1.27.0, Linux amd64, Intel Xeon 6966P-C host. Container: 4 CPU quota, 4 GiB memory; 3 GiB data tmpfs. The shared host is not an isolated performance machine. tmpfs results cannot establish physical-disk write amplification or durability performance.

Input: 21,600 ten-second windows / 216,000 raw samples, three nodes, twenty targets, one hour, seed 20261130. SHA256 `7da973432fe4539bbbdd9490a3dc03e4382a1b24b7a3a3470529a1c55f4cff0d`.

Reproduce with `bash benchmark/scripts/local.sh`. Exact first-run command:

```sh
go run ./benchmark/generator > /tmp/netprobe-windows.jsonl
CH_PASSWORD=local-benchmark-only python3 benchmark/scripts/compare.py /tmp/netprobe-windows.jsonl --out /tmp/netprobe-bench-first
```

Run Go commands from a local copy when the repository is NFS-backed. The supplied local.sh handles this. [Raw evidence](../benchmark/evidence/initial/) includes DDL, environment, per-query timings, part snapshots and gzip-compressed unmodified system logs. No generated input dataset is committed.

## Measurements

All twenty variants created and inserted successfully. Successful-result counts and successful RTT sums matched the generator reference in every variant. This is not yet a full per-sample timing roundtrip or comprehensive query correctness test. C2 is the B2 representation.

| Variant | During writes B/sample | After 1s B/sample | FINAL B/sample | FINAL compressed column B/sample | Client samples/s | All-query p50 ms |
|---|---:|---:|---:|---:|---:|---:|
| A1_node_target | 6.133 | 6.133 | 6.276 | 6.269 | 127471 | 7.52 |
| A2_node_target | 3.439 | 3.439 | 3.487 | 3.481 | 131972 | 11.17 |
| A3_node_target | 2.028 | 1.965 | 1.951 | 1.945 | 126754 | 11.08 |
| B1_node_target | 3.228 | 3.147 | 3.130 | 3.127 | 855471 | 7.65 |
| B2_node_target | 2.385 | 2.354 | 2.348 | 2.345 | 771645 | 7.17 |
| B3_node_target | 2.181 | 2.160 | 2.149 | 2.147 | 740047 | 8.58 |
| B4_node_target | 2.147 | 2.113 | 2.100 | 2.098 | 787318 | 6.55 |
| B5_node_target | 1.797 | 1.767 | 1.757 | 1.755 | 773273 | 6.83 |
| C1_node_target | 2.379 | 2.353 | 2.340 | 2.337 | 722870 | 8.38 |
| D1_node_target | 2.585 | 2.532 | 2.523 | 2.520 | 482674 | 7.65 |
| D1_target_node | 2.563 | 2.509 | 2.499 | 2.497 | 693311 | 7.19 |
| D1_time_node | 2.597 | 2.551 | 2.540 | 2.538 | 684190 | 6.63 |
| D1_granule_1024 | 2.675 | 2.642 | 2.632 | 2.627 | 675477 | 9.48 |
| D1_granule_2048 | 2.655 | 2.612 | 2.602 | 2.599 | 717449 | 9.17 |
| D1_granule_4096 | 2.617 | 2.560 | 2.546 | 2.543 | 729991 | 10.21 |
| D1_unpartitioned | 2.584 | 2.532 | 2.523 | 2.520 | 691266 | 7.42 |
| D1_daily | 2.584 | 2.532 | 2.523 | 2.520 | 686163 | 9.33 |
| D2_node_target | 2.378 | 2.330 | 2.322 | 2.319 | 742736 | 7.27 |
| D3_node_target | 2.568 | 2.516 | 2.506 | 2.504 | 637774 | 7.79 |
| D_delta_node_target | 2.502 | 2.458 | 2.447 | 2.445 | 684951 | 7.71 |

Full raw files include uncompressed bytes, marks, part types, INSERT latency and query p50/p95/p99 for four workloads. Client throughput includes JSON serialization, protocol and request overhead; it is not native Go writer throughput. Seven query repeats cannot support reliable tail-latency claims. “After 1s” is merely a timed observation; FINAL is a controlled idealized merge.

## Interpretation and remaining gates

- Lossless timing candidates D1 and D3 are close at this scale. D2 discards actual timing; B/C omit it entirely. Their smaller sizes do not justify adopting them.
- T64/Delta/DoubleDelta combinations used here were accepted by this server, including numeric arrays. Do not generalize compatibility to other types or versions.
- Smaller index granularity increased disk overhead here. The dataset is too small to establish query benefit or a production default.
- Daily/monthly/unpartitioned inputs each occupy one partition in this one-hour run; these results do not compare retention or cross-month merge behavior.
- Need longer-duration and larger cardinality inputs, actual network data, native writer tests, concurrent node/user async inserts, historical replay, engine/dedup tests and query ranges from 15 minutes to 365 days.
- Need merge CPU/time and write amplification analysis, Wide versus Compact parts, adaptive index granularity, steady-state part growth, and physical-disk measurements. Raw system logs are retained for analysis; no zero-overhead claim is made.
- Need pinned newer ClickHouse validation before selecting a supported production version.
- Production schema, storage estimates and release performance claims remain deferred until these experiments provide sufficient evidence.

## Verification

`go fmt ./...`, `go vet ./...`, `go test ./...`, and `go test -race ./...` passed for the current generator-only Go module in a local `/tmp/netprobe-work` copy. This does not establish tests for the not-yet-implemented probe, writer or spool.

The self-contained Docker script also completed all twenty variants with
`bash benchmark/scripts/local.sh -nodes 1 -targets 2 -windows 4`, retained its
results under `/tmp/netprobe-benchmark.HzKlEJ`, and removed its own container.
This tiny run checks the reproduction workflow, not compression performance.

## Native candidate follow-up

The newer native writer now has fixture-level correctness tests on ClickHouse
26.8.51.4 and the original 24.8.14.39 baseline. See `docs/database.md` and
`benchmark/evidence/native/`. Those tests cover exact timing/identity arrays,
TLS, weighted counters, concurrent clients, token-window expiration and
ReplacingMergeTree FINAL semantics with merges stopped. The expanded table
includes fields missing from the original compression experiment; its storage
cost and query overhead must be remeasured before production selection.
