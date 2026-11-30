# Grafana implementation status

The SQL foundation is implemented in [grafana/queries](../grafana/queries/README.md).
Overview summaries, latency time buckets and compact missing-range counts have
passed real ClickHouse comparison against raw Go reference data across 15 min,
1 h, 6 h, 24 h, 7 d, 30 d and 365 d ranges. Duplicate INSERTs are physically
present with merges stopped during the checks. Additional burst tests cover
30 nanosecond/round boundary slices.

The first query run exposed incorrect burst prefix counts when the range began
before its first slot. An explicit pre-first-slot branch fixed those cases; the
failed diagnostic and corrected result are retained with the query evidence.
No display should treat that initial SQL as a valid older compatibility variant.

The native parameter syntax in these files is not Grafana template syntax. The
[official query-editor documentation](https://grafana.com/docs/plugins/grafana-clickhouse-datasource/latest/query-editor/)
describes datasource time macros, and the
[template-variable documentation](https://grafana.com/docs/plugins/grafana-clickhouse-datasource/latest/template-variables/)
describes dashboard interpolation. Translating and testing those expressions
through a real Grafana datasource remains necessary before claiming compatibility.

The four dashboard JSON files, datasource provisioning, variable filters,
heatmaps, directional matrix, resource/point caps, latest-status/coverage panels,
visual verification and long-history query performance remain unfinished.
The candidate table has no inventory of configured but never-observed targets;
absence must remain no data, never fabricated zero latency. Node/target missing
ranges also lack protocol/region/IP metadata and need separate presentation.

Raw evidence is kept in `benchmark/evidence/queries/`. It proves query semantics
on a small fixture, not production query latency or browser performance.
