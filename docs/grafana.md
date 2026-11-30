# Grafana dashboards

Four generated, provisionable dashboards use the official
`grafana-clickhouse-datasource` plugin and the candidate `events_v1` table:

| Dashboard | Content |
|---|---|
| Overview | Observed paths, weighted RTT/rates/counts, latest retained status/activity, stale paths and recorded missing slots |
| Latency detail | Mean/P50/P95/P99 time series, failure ratios, RTT heatmap, min/max and population standard deviation, actual-IP transitions |
| SmokePing-style distribution | Median/tail curves, network loss and a successful-RTT histogram heatmap |
| Directed network matrix | Mean/P50/P95 RTT and network loss, source rows to target columns; absent cells remain no data |

Files are in `grafana/dashboards/`. Tested versions are Grafana 13.0.2,
ClickHouse plugin 4.24.0 and ClickHouse 26.8.51.4; the test script pins image
digests and verifies the plugin archive SHA256. This is an initial functional
integration, not a production-scale performance result.

## Setup

1. Apply the candidate schema using reviewed `netprobe migrate` output with an
   administrator account. Use separate INSERT accounts for probes.
2. Install the official ClickHouse datasource plugin. Create a dedicated query
   account with SELECT on the chosen database. The plugin needs to adjust query
   settings; the tested account uses `readonly=2` plus SELECT-only grants. It is
   still unable to create tables. Enforce deployment-wide limits using server
   user profiles/quotas; editable dashboard SQL is not a security boundary.
3. Mount `grafana/provisioning/datasources/netprobe.yaml` into Grafana's datasource
   provisioning directory and `grafana/provisioning/dashboards/netprobe.yaml`
   into its dashboard provisioning directory. Mount `grafana/dashboards/` at
   `/var/lib/grafana/dashboards/netprobe`.
4. Set `CLICKHOUSE_HOST`, `CLICKHOUSE_GRAFANA_USER` and
   `CLICKHOUSE_GRAFANA_PASSWORD` in the Grafana process environment. The sample
   datasource uses Native TCP port 9000, no TLS, and database `netprobe`, suitable
   for the local test network. Configure the actual database and TLS-enabled
   endpoint before using an external server. The query SQL uses the datasource's
   default database. See the [official connection and TLS settings](https://grafana.com/docs/plugins/grafana-clickhouse-datasource/latest/configure/).
5. Open the Netprobe folder. Select Node, Target, Protocol, Region and Actual IP;
   all dashboards share filters and preserve them in dashboard links. Alternatively,
   import each JSON file into an instance that already has datasource UID
   `netprobe-clickhouse`. The files intentionally reference this stable UID.

No database DDL runs through the Grafana datasource. Provisioned files are the
source of truth: edit `grafana/build.py` or the SQL building blocks, regenerate
with `python3 grafana/build.py`, and verify with `python3 grafana/build.py --check`.
Provisioning disables saving UI changes back to these files. No Node dependencies
are needed to build dashboards; Python's standard library is sufficient.

## Reading the data

Every panel logically deduplicates before aggregation. Counts and rates use raw
samples; percentiles are calculated from successful raw RTTs, not per-window
percentiles. Invalid RTT values are excluded by status, so a successful zero RTT
remains valid. Population RTT standard deviation is a dispersion indicator, not
successive-packet IPDV. Summary tables include additional columns available by
horizontal scrolling.

Time filtering and bucket labels use planned UTC time and half-open ranges.
Activity means the latest planned observation before the selected end time, not
its database arrival time. A retained path older than the selected start is marked
`No observations in selected range`. If multiple observations share exactly the
same planned timestamp, the latest-status panel chooses the higher status code
as a deterministic tie-break; it does not infer arrival order. Actual-IP changes
are also ordered by planned wall time, so clock resets can reorder them.

The database does not contain an inventory of configured but never-observed
paths. Such paths cannot be inferred from missing rows. A missing matrix cell,
all-unsent denominator and all-failure latency display no data, never zero RTT or
zero loss. Target IDs must identify peer nodes by operator convention for an
inter-node matrix; A→B does not imply B→A.

Compact scheduler gaps have only node/target metadata. Their panel applies only
those two filters and is labeled accordingly; protocol, region or IP must not be
invented from another observation. No gap row does not prove complete coverage:
spool eviction, crash loss and missing nodes are different conditions.

The heatmap pools successful samples from selected paths; select one path to
interpret its distribution. It uses precomputed logarithmic buckets and counts.
Zero occupies `[0, 0.001 ms)`; positive bounds are powers of two microseconds.
Labels are exclusive upper bounds in milliseconds. The color legend is a sample
count, not a latency. No third-party visualization panel is required.

## Bounds and verification

Time-series/heatmap buckets are at least one second and at least the range divided
by 500, as well as respecting Grafana's interval. There are approximately 500
buckets per selected path. Heatmaps pool paths and use at most 33 RTT buckets.
Panel queries reject results above 20,000 rows, rather than silently truncating;
variable lists reject above 10,000 rows. Panel queries also request a 20-second
execution limit and 512 MiB memory limit. Select fewer paths or a narrower range
if a limit is reached. These per-query guards do not bound total dashboard/server
concurrency. Exact quantiles and history-wide activity/variable queries still
need production-scale cost measurement.

`bash scripts/test-grafana.sh` creates disposable containers, a private test
network and a loopback-only Grafana port. It provisions the four dashboards and
runs 162 actual Grafana backend queries: seven time ranges from 15 minutes to
365 days, all selections, a quoted region value and an absent node. It checks
sample counts, NULL behavior, directional matrix cells, histogram totals, stale
paths, IP transitions, row-limit errors and rejection of CREATE by the query
account. The fixture is small and deterministic; long event-time ranges are not
long-history performance benchmarks.

Optional browser verification:

```sh
NETPROBE_PLUGIN_ZIP=/tmp/netprobe-clickhouse-plugin.zip \
NETPROBE_PLAYWRIGHT=/absolute/path/to/playwright-core/index.mjs \
NETPROBE_CHROMIUM=/absolute/path/to/chromium \
bash scripts/test-grafana.sh
```

The plugin cache is optional and checksum-verified; if omitted, the script downloads
the pinned archive. Install browser tooling outside the checkout on local storage.
The recorded browser run used Playwright 1.65.1 and Chromium build 1248. It logs in,
loads every panel including those below the fold, checks selected-node and quoted
region interpolation, captures screenshots and rejects page/query errors.

Evidence and representative screenshots are in `benchmark/evidence/grafana/`.
Underlying SQL reference tests remain in `benchmark/evidence/queries/`.
The [official provisioning documentation](https://grafana.com/docs/grafana/latest/administration/provisioning/)
and [datasource query documentation](https://grafana.com/docs/plugins/grafana-clickhouse-datasource/latest/query-editor/)
were used for the integration. Large-cardinality usability, long-history query
optimization, production TLS deployment and load/soak validation remain open.
