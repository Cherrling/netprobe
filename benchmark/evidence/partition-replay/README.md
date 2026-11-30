# Cross-partition replay evidence (2026-11-30)

Reproduce with `bash scripts/test-clickhouse.sh`. The pinned server is ClickHouse
26.8.51.4; builds and caches remain on local `/tmp`. `native.txt` contains the new
`TestPartitionSubsetReplay` plus existing native, pipeline and process tests.
`restart.txt` records the separate real container/process restart regression.

The new test persists one four-record batch, interleaving two records in each of
two months (3, 5, 7 and 9 samples, respectively). It writes one complete monthly
subset with the original batch token, leaving the full disk batch unacknowledged.
The pipeline reopens and replays the original ID and bytes. Eight cases vary:

- Which month's entire subset already exists.
- Synchronous versus acknowledged asynchronous writes.
- Token deduplication enabled versus disabled.

Every result has 4 logical records, 24 samples/sent/successful RTT microseconds
and 2 partitions under FINAL. With merges stopped, physical counts are 4 with
token deduplication and 6 without it. The spool is removed only after successful
replay. The existing real ACK-loss and SIGKILL/container-restart regressions also
pass in this run. Full local vet/unit/race checks passed.

This seeds a partial database state; it does not inject a failure between server
partition commits. It assumes a whole partition block was committed and never
simulates arbitrary row loss inside an atomic block. Actual mid-INSERT server
interruption, changed server block sizing, concurrent async coalescing and
power-loss durability remain outside this test's evidence.

See `docs/database.md` for official transaction/retry sources and the distinction
between a database acknowledgement and a hardware flush guarantee.
