# Delivery fault evidence (2026-11-30)

Reproduce from the repository with `bash scripts/test-clickhouse.sh`. The script
builds in local `/tmp`, starts its own pinned ClickHouse 26.8.51.4 container with
loopback-only native/TLS/HTTP ports, and removes that container on exit. Python 3
selects explicit ports because Docker automatic port assignments changed on
container stop/start. A port allocation race fails startup rather than changing
the endpoint. Database files now use a local bind directory, not tmpfs, to survive
container stop/start. The printed work directory retains raw logs and test data.

`native.txt` includes four committed-INSERT/lost-ACK cases: synchronous/asynchronous
writes, each with token deduplication enabled/disabled. A TCP proxy queries an
independent native connection before forwarding each server response chunk. Once
the row is visible, it holds the response and breaks the connection; the original
native client never receives success. The test checks the batch is still on disk,
reopens the queue, verifies unchanged ID/payload, replays and checks exact logical
sample totals. Physical rows are 1 with token deduplication and 2 without it;
FINAL returns 1 logical row containing 9 samples in every case. Merges are stopped.
This is a controlled network ACK-loss fixture, not a simulated post-Write error.

`restart.txt` runs separately after other database tests finish. A real CLI probes
while ClickHouse is stopped, is killed with SIGKILL, and its retained queue is
inspected after process termination. Five batches/24 slots survived this run.
After ClickHouse and the CLI restart, the same new CLI process also survives
another database stop/start. Graceful shutdown and FINAL reconcile exactly:
24 pre-crash durable + 1,435 new planned = 1,459 persisted slots; the spool is empty.
Unflushed observations at SIGKILL are outside this measured durable set. Temporary
bytes were zero in this run, not evidence that every crash leaves no partial file.

Failures retained for diagnosis:

- `shutdown-integration-before.txt`: a healthy-node shutdown left its disk backlog
  after a failure from before connectivity returned. `shutdown-before.txt`
  independently reproduces this on the pre-fix pipeline: zero delivered slots,
  two retained slots. The fix makes a final attempt after persistence finishes,
  even if input closes during retry backoff. The new regression passed ten race
  repetitions; the complete integration run passes in `native.txt`.
- `unstable-port-failure.txt`: the container restarted but Docker reassigned its
  ephemeral host port; the test correctly failed reconnecting to the old endpoint.
  The harness now explicitly publishes stable loopback ports.
- `retry-wait-failure.txt`: the initial recovery assertion waited only 10 seconds,
  shorter than the documented 16-second maximum retry backoff. It now allows
  25 seconds and checks premature process exit, without changing runtime backoff.

Before the diagnostic shutdown log was added, a disk-backed run also failed the
same backlog assertion. Test-only write/shutdown limits were raised from
200 ms/2 s to 2 s/5 s; this alone did not fix it. The retained second failure and
pre-fix regression establish the actual shutdown bug.

Full vet/unit/race checks and Linux arm64 CLI cross-compilation passed from the
local validation copy. arm64 was not executed. These short tests do not establish
power-loss durability, full-pipeline ENOSPC behavior, long-outage throughput, total
RSS bounds, or partial multi-partition INSERT recovery.
