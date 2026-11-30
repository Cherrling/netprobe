# Implementation ledger

The full scope is `GOAL.md`. Checked items require recorded evidence.

- [x] Inspect initial repository: only user-supplied GOAL.md, no commits or remotes.
- [x] Consult primary ClickHouse, Go ICMP and Grafana documentation.
- [x] Define initial architecture and semantics in architecture.md.
- [ ] Phase 1: deterministic generator; model/codec/layout/query/merge experiments;
  storage report; production schema decision.
- [ ] Phase 2: strict configuration, scheduler, ICMP/TCP, collector, unit tests.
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
The scratch container `netprobe-benchmark` is disposable and only serves this
task; stop/remove it after capturing results. Shared-memory writes require
sandbox escalation, so build work used local `/tmp` instead of the NFS checkout.
