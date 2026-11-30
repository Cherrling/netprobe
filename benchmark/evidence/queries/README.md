# Query semantics evidence (2026-11-30)

Reproduce with `bash scripts/test-clickhouse.sh`. It now copies the SQL/query-test
package into the local validation tree and runs it with the native/pipeline/app
packages under the race detector. The pinned server is ClickHouse 26.8.51.4.

`native.txt` contains `TestQueriesAgainstRawReference` for all seven required
ranges, from 15 minutes to 365 days, and 30 burst boundary slices. Two different
INSERT tokens create physical duplicates; merges are stopped. SQL results are
compared with independently accumulated raw Go sample counts, success-only RTT
statistics, weighted rates and clipped gap counts. Unknown IP, zero RTT,
all-failure and all-unsent groups, and absence of out-of-range groups are checked.
A one-million-slot continuous gap is counted algebraically without row expansion.
The time-series check reconciles sample totals and verifies the chosen bucket
count bound per node/target. This is not a global browser point-limit test.

`burst-prefix-before.txt` retains the failed initial query: 24-hour and longer
ranges incorrectly produced `[17,17]` prefix counts for a burst gap that should
have `[0,17]`, hiding all 17 missing slots. An explicit branch for a boundary
before/equal to the gap's first slot fixes the result. The final fixture additionally
checks inside-round, between-round and nanosecond boundaries against enumeration.

`restart.txt` is the existing separate container/SIGKILL regression, rerun by the
same harness. Full local vet/unit/race checks also pass. No production probe code
changed in this milestone.

These fixtures span a year in event time but contain only a small number of
observations. They establish semantics, not large-data query performance. Grafana
macro interpolation, provisioning, dashboard JSON, visual behavior and global
query/resource limits remain to be implemented and verified.
