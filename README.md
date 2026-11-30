# netprobe

A Go, ClickHouse-native distributed network quality probe under development.
Each node will probe independently, retain raw results, buffer outages locally,
and write directly to ClickHouse. Grafana is the visualization layer.

**Current state:** reproducible database experiments, strict configuration loading,
the `check`/`version` CLI, result semantics, a deterministic fixed-rate planner,
bounded Linux TCP Connect and shared-socket ICMP backends, DNS refresh and window
collection, integrated by a bounded runtime engine. The native database writer
and checksummed disk queue are implemented and tested independently. Connecting
them to the runtime, durable retry and dashboards remains open.
Do not deploy this revision as a monitoring service.

- [Full project objective](docs/GOAL.md)
- [Architecture and data semantics](docs/architecture.md)
- [Implementation ledger](docs/progress.md)
- [Measured database experiment](docs/benchmark.md)
- [Run the experiments](benchmark/README.md)
- [Configuration and validation](docs/configuration.md)
- [Scheduling and result semantics](docs/scheduling.md)
- [Probe backends and measured TCP behavior](docs/probes.md)
- [Periodic DNS resolution](docs/resolution.md)
- [Runtime integration and shutdown](docs/runtime.md)
- [Persistence and recovery boundaries](docs/reliability.md)
- [Native writer and candidate table](docs/database.md)

The benchmark uses Go 1.27, Python 3 and Docker. Run:

```sh
bash benchmark/scripts/local.sh
```

Generated data and compilation stay in local `/tmp`; the disposable database is
bound to localhost and removed on exit. Results remain in the reported directory.

License: Apache-2.0.
