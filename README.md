# netprobe

A Go, ClickHouse-native distributed network quality probe under development.
Each node probes independently, retains raw results, buffers outages locally,
and writes directly to ClickHouse. Grafana integration is planned.

**Current state:** the experimental Linux `run` CLI connects bounded TCP/ICMP
probing, DNS refresh, window collection, durable batching and native ClickHouse
delivery. `migrate` prints the candidate schema for administrator review and
application; it does not execute DDL. Three real probe processes have passed
network outage, restart and disk replay checks against ClickHouse 26.8.
Production schema selection, lost-ACK/server-restart faults, scale/soak testing,
Grafana and deployment packaging remain open. This is not a production release.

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
- [Grafana query work and remaining dashboard requirements](docs/grafana.md)

The benchmark uses Go 1.27, Python 3 and Docker. Run:

```sh
bash benchmark/scripts/local.sh
```

Generated data and compilation stay in local `/tmp`; the disposable database is
bound to localhost and removed on exit. Results remain in the reported directory.

License: Apache-2.0.
