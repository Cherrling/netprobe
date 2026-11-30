# Database experiments

Run `bash benchmark/scripts/local.sh` from any directory. Docker, Go 1.27 and
Python 3 are required. It starts an isolated, resource-limited ClickHouse bound
only to localhost, uses local `/tmp` storage, retains input/results, and removes
its own container on exit. It never uses existing application databases.
Example larger input: `bash benchmark/scripts/local.sh -nodes 10 -targets 100 -windows 8640`.
Large runs can exceed the default 3 GiB tmpfs; change resource limits consciously.
`CH_IMAGE` selects the test image; capture its exact version from environment.json.

To reuse a dedicated test server:

```sh
# Build/run from a local copy on NFS-backed machines.
go run ./benchmark/generator -nodes 3 -targets 20 -windows 360 > /tmp/windows.jsonl
CH_USER=bench CH_PASSWORD=local-benchmark-only python3 benchmark/scripts/compare.py \
  /tmp/windows.jsonl --out /tmp/bench-results
```

The client ignores HTTP proxy environment settings. Authentication is passed in
an HTTP header; use only loopback HTTP or a verified HTTPS endpoint. The runner
requires a new `bench_` database and never drops or truncates existing data.

`environment.json` records the input SHA256 and actual database version.
`results.json` records INSERT wall latency, four aggregate query workloads,
reference aggregate checks, and active part sizes at three labelled stages.
DDL for every variant is retained alongside raw system query/part logs. A failed
DDL or insert is an error entry, never a substituted codec. Empty/unavailable
system logs do not prove zero merge overhead.

A/B/C are representational comparisons with different timing fidelity. B/C
preserve RTT/status but omit actual sending time and cannot alone satisfy the
production goal. C retains status because NULL cannot encode error reasons.
C2 is identical to B2. D2 stores planned interval only and is intentionally lossy
for actual send timing. D1 and D3 preserve all actual offset values, including
UInt32 max for unsent samples. A stores planned packet timestamp and actual
offset relative to its original ten-second window. D3's index is zero-based.
Do not interpret the most compact table as automatically production-ready.

Generator scenarios include Gaussian jitter, sinusoidal drift, daily evening
congestion, spikes, random and contiguous loss, outages, DNS changes and scheduler
deviation. Default input spans one hour, so it does **not** exercise evening
congestion; use at least 8640 windows for a full day. Input is chronological and
node-interleaved; concurrent writes and out-of-order historical replay are still
separate required experiments, not established by this harness.

INSERT throughput includes client JSON serialization and HTTP overhead. Query
percentiles include HTTP round trips and are descriptive, not statistically
robust with seven repeats. The one-second settled snapshot is an observation,
not proof that merges have stopped. FINAL is explicitly an idealized comparison.
Read `docs/benchmark.md` for measured scope and remaining experiments.
