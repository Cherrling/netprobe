# Verified query building blocks

These SQL files target the candidate `events_v1` schema. They are native
ClickHouse parameterized queries. `grafana/build.py` renders them into the four
committed dashboards, using the datasource default database and Grafana variables.
The native reference tests substitute a validated database identifier for
`{{database}}`; see docs/grafana.md for the real datasource/browser verification.

| Query | Purpose | Expansion |
|---|---|---|
| `summary.sql` | Node/target/protocol/region/actual-IP counts, weighted rates, raw RTT statistics, latest planned time | Array functions; no ARRAY JOIN |
| `timeseries.sql` | Planned-time buckets with additive counts, weighted rates and raw quantiles | Only samples within the selected range are expanded |
| `gaps.sql` | Compact missing-slot counts by node/target | Algebraic cadence arithmetic; no per-slot expansion |

Parameters:

- `from_ns`, `to_ns`: Int64 UTC Unix nanoseconds defining `[from, to)`; require
  `from < to` within the supported database time domain.
- `bucket_ms`: positive UInt64 milliseconds, used only by timeseries. A caller
  can choose `max(1000, range_ms / 500)` for about 500 buckets per node/target.
  This is not a global point cap: dashboard selection and the generated query limits additionally bound returned
  groups and per-query resources.

All queries apply FINAL before statistics. Physical replay duplicates cannot
inflate denominators or quantiles. Array masks use each sample's planned time;
actual send offsets retain separate semantics and are not substituted for it.
The one-hour window lookback follows the writer's enforced maximum planned offset
and includes windows starting before the left boundary. No synthetic zero rows
are emitted for absent node/target pairs or empty ranges.

Network failures are sent TIMEOUT/UNREACHABLE; service failures additionally
include REFUSED. Each divides by actual sent samples. Probe errors are
LOCAL_ERROR/DNS_ERROR divided by planned raw observations. Compact gaps are
reported separately and must not be mistaken for network loss. The schema does
not record protocol, region or IP on gaps, so those dimensions cannot safely be
inferred from a different window or mutable present-day configuration.

Latency uses only status OK; valid zero RTT remains included. Empty successful
sets and zero denominators return NULL. P50/P95/P99 are exact quantiles over raw
successful observations, not averages of window quantiles. Mean and rates are
weighted by raw counts. `rtt_stddev_ms` is population standard deviation of
successful RTTs in the selected group; it is a dispersion/jitter indicator, not
successive-packet IPDV. Quantile memory/CPU cost at production scale is unmeasured.

Gap counting clips the cadence to both query boundaries. Burst arithmetic handles
a first slot in the middle of a round, the pause between rounds and partial final
rounds. Boundaries before/equal to the first planned slot explicitly contribute
zero. Int128 intermediates avoid signed timestamp/count arithmetic overflow.
Historic gaps can overlap a recent range, so the gap query does not discard old
records based only on their start month; scan cost and possible schema support
for end-time pruning remain to be measured.

Run `bash scripts/test-clickhouse.sh` for the real ClickHouse/race test. Tests
compare the seven required ranges, unequal windows, physical duplicates, zero
RTT, all-failure/unsent groups, unknown IP, empty-range absence and compact gaps
against a Go reference. Thirty additional burst slices check nanosecond and
round boundaries. The million-slot gap stays compact. These are small semantic
fixtures spanning a year, not a year of production-scale data.
