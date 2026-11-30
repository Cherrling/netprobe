# CLI disk fault evidence (2026-11-30)

Run `bash scripts/test-app-disk.sh`. Builds and Go caches stay on local `/tmp`.
The test binary is race-instrumented; the actual CLI subprocess is built with
CGO disabled. The disposable Ubuntu container uses UID/GID 65534, no capabilities,
no external network and a dedicated 1 MiB tmpfs. The fixture verifies filesystem
type and size before filling it. No host disk is filled.

The CLI probes a refused loopback TCP endpoint with an unreachable ClickHouse
address and a configured 4 MiB spool cap, larger than the test filesystem. After
three segments exist, SIGSTOP and `/proc` state confirmation freeze the process.
The fixture snapshots committed files, writes a filler until actual ENOSPC, then
resumes the CLI. It checks exit code 1, an ERROR diagnostic, explicit uncertain
spool I/O classification, and byte-for-byte preservation of prior segments.
After removing only the filler, the queue opens and the CLI restarts. Graceful
offline shutdown preserves the recovered and new samples exactly: 12 + 14 = 26
slots in this run. The sample count varies with wall-clock alignment; equality
is checked against each run's measured counters, not hardcoded timing assumptions.

Two startup faults then verify failure before probing and preservation of the
entire committed file set:

- A bit flip in a retained segment makes its checksum invalid. The fixture
  explicitly restores original bytes afterward; the application never repairs it.
- A segment with a valid queue header/checksum but unsupported application payload
  is appended. Startup semantic validation rejects it without deleting old data.

Database delivery is intentionally unavailable in this fixture. It proves local
failure/restart boundaries; real delivery after outage and ACK loss is separately
covered by `../delivery-faults/`. This is not a power-loss test or a disk-capacity
throughput measurement. No production code changed for these tests.
