# Pipeline evidence (2026-11-30)

- `native.txt` / `environment.txt`: `bash scripts/test-clickhouse.sh`, pinned
  ClickHouse 26.8.51.4; native, storage and application test packages run with race
  instrumentation. The three CLI subprocesses use a normal compiled binary.
  Nine process runs reconcile 48 planned/sent samples per node in this run.
  The separate aligned-window test persisted 1,088 slots across 64 targets.
- `icmp/*.txt`: `NETPROBE_RACE=1 bash scripts/test-icmp.sh`; all six ICMP scenarios
  and mixed TCP/ICMP engine tests after the nonblocking output API change.
- `fuzz.txt`: `go test -run '^$' -fuzz FuzzDecodeBatch -fuzztime=10s -parallel=4
  ./internal/storage` (join the command onto one line).
- `encoding.txt`: `go test -run '^$' -bench BenchmarkEncodeWindow -benchmem
  -benchtime=1s -count=3 ./internal/storage`.

Build/fuzz/benchmark commands ran from a local `/tmp` source copy with Go caches
also under `/tmp`, avoiding the NFS checkout. The final warning-aggregation change
was followed by full vet, unit/race tests and Linux arm64 cross-compilation;
the integration logs precede that logging-only change. No arm64 execution claim.

These are short correctness and serialization measurements. The TCP switch cuts
native connectivity; it does not kill ClickHouse or isolate a lost INSERT ACK.
No long-outage throughput, total RSS or production deployment claim is made.
