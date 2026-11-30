# Architecture and data semantics

Status: design under implementation. `GOAL.md` is the acceptance specification;
this document does not imply any component has passed acceptance.

Each Go process owns its YAML configuration, scheduler, shared ICMP sockets,
bounded TCP connects, window collector, disk spool, and native ClickHouse writer.
Grafana reads ClickHouse directly. There is no coordinator or management API.

The scheduler advances planned deadlines, never completion times. A heap tracks
target deadlines; missed deadlines become NOT_SENT, never a catch-up packet storm.
Missed slots persist as compact ranges alongside raw window observations. Clock steps produce a reset event and a new scheduling epoch.
RTT uses Go's monotonic clock. UTC wall time describes history. Continuous windows
are aligned to UTC window boundaries; burst windows belong to a planned round.
An address change splits the window by actual IP. Results remain mutable only
until every scheduled operation has completed, timed out, or been cancelled.

Store integer microseconds and distinguish planned from actual send time. Status
values are fixed: 0 OK, 1 TIMEOUT, 2 UNREACHABLE, 3 REFUSED, 4 LOCAL_ERROR,
5 DNS_ERROR, 6 NOT_SENT, 7 CANCELLED. Store an explicit sent flag: cancellation or
a local error may occur before or after sending. Successful zero-microsecond RTT
is valid; invalid RTT values are excluded by status, not by numeric value.
Network failure comprises sent TIMEOUT/UNREACHABLE; service failure additionally
includes REFUSED. LOCAL_ERROR/DNS_ERROR represent probe-side failure. NOT_SENT
and unsent cancellation must not inflate the sent denominator. Missing records
are different from all these statuses.

The implemented durability boundary is a checksummed immutable batch persisted and
fsynced before INSERT. Only acknowledged batches can be removed, with directory
sync for metadata durability. All queues and spool bytes are bounded; overflow
must log counts and affected time ranges. Collection cannot wait on ClickHouse.
Pending in-memory windows are not crash durable. Delivery after persistence is
at-least-once within configured disk retention; no exactly-once claim is made.
Stable batch identities and FINAL query deduplication pass replay and lost-ACK
tests. Real container restart and offline CLI SIGKILL recovery also pass; see
[reliability](reliability.md) for scope and remaining fault coverage.

Production layout remains undecided until the benchmark compares raw rows,
arrays, nullable arrays, and exact/sparse offsets. Begin with MergeTree, monthly
partitions, and no TTL. Study ReplacingMergeTree and finite INSERT deduplication
separately. AggregatingMergeTree cannot replace raw data.

## Primary references consulted

- [ClickHouse Go native interface](https://clickhouse.com/docs/integrations/language-clients/go/index)
- [MergeTree layout and codecs](https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree)
- [Go ICMP packet sockets](https://pkg.go.dev/golang.org/x/net/icmp)
- [Grafana ClickHouse datasource](https://grafana.com/grafana/plugins/grafana-clickhouse-datasource/)

Dependencies pinned on 2026-11-30: clickhouse-go/v2 v2.51.0,
golang.org/x/net v0.63.0, go.yaml.in/yaml/v3 v3.0.6. Original notices are retained.
Installed Go: go1.27.0 linux/amd64. Available local ClickHouse image: 24.8-alpine;
measure its exact server version and retain it with results rather than silently
assuming current-release behavior. Validate a newer pinned image before release.
