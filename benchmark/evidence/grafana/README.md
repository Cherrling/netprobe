# Grafana evidence (2026-11-30)

Reproduce with `bash scripts/test-grafana.sh`; browser options are documented in
`docs/grafana.md`. The harness owns and removes both containers and its network,
exposes only Grafana on a loopback port, and retains its local `/tmp` work directory.
It checksum-verifies the public signed plugin archive; no plugin binary is committed.

Tested: Grafana 13.0.2 (pinned image digest in environment.txt), ClickHouse plugin
4.24.0 (plugin-sha256.txt), ClickHouse 26.8.51.4, Playwright 1.65.1, Chromium 1248.

`run.txt` records backend and browser checks. `queries.txt` records provisioning,
162 successful backend queries over seven ranges and two explicit selections,
plus rejected row overflow and table creation by the SELECT-only account.
`responses.json.gz` preserves actual Grafana result frames for the seven-range
queries; decompress with `gzip -dc`. `browser-queries.json.gz` preserves result
frames from browser-issued panel requests. `browser-errors.json` is empty.

The fixture has five active directed paths, 150 observations, 120 sent and 54
successful. It includes a successful zero RTT, all-failure and all-unsent paths,
a quote in region metadata, one ::1→::2 address transition, 40 compact missing
slots and one older path with no observations in the selected ranges. Tests check
these values and NULL/no-data semantics; absent jp→hk never becomes zero latency.

Representative screenshots show Overview, the bottom of Latency Detail (including
actual-IP transitions), Distribution and Matrix. Grafana uses an internal scroll
container, so a single screenshot need not show an entire long dashboard; the
browser test explicitly scrolls and confirms all panels load. The source test
captures top and bottom screenshots in the reported work directory.

The first screenshot pass exposed an onboarding overlay and a heatmap count legend
formatted as milliseconds; both were corrected. Matrix column widths were also
adjusted so all three fixture destinations fit. The browser test now closes the
overlay and scrolls the dashboard itself rather than the sidebar. The final pass
checks all panels and a selected node/quoted-region value without query errors.

These are functional/semantic tests on a small fixture. Long-history performance,
large-cardinality usability, production TLS setup and concurrent load/soak are
not established by this evidence.
