# Configuration

The Linux CLI supports `check`, `version`, `migrate` and `run`. A valid
configuration does not prove network access or database rights. `migrate` prints
initial database/table DDL without contacting ClickHouse; an administrator must
apply it separately. It does not upgrade existing experimental tables. `run`
uses INSERT privileges and never performs DDL. See [runtime](runtime.md).

```sh
export CLICKHOUSE_PASSWORD='your-password'
netprobe check --config config.example.yaml
netprobe version
netprobe migrate --config config.example.yaml > schema.sql
# Apply reviewed schema.sql with an administrator account before running.
netprobe run --config config.example.yaml
```

`check` reads at most 1 MiB, resolves defaults, and validates every target before
opening any network sockets or creating spool files. It prints only a target
count on success. Error text reports configuration fields or target positions,
never input values. It does not resolve DNS, contact ClickHouse, load a CA file,
or test ICMP capabilities; these require runtime startup checks.

## Parsing and inheritance

Exactly one YAML document is accepted. Unknown fields, duplicate mapping keys,
explicit nulls, aliases, anchors and merge keys are rejected. Omit a field to
inherit its default; `0`, `false` and empty strings are explicit values and are
validated as such. Target options inherit built-in defaults, then
`probe_defaults`, then the target override. Global metadata, database, writer,
spool, runtime and logging settings are not target-level overrides.

Only `clickhouse.password` expands `${NAME}` from the environment. A missing
variable is an error, while a present empty variable is permitted. `$$` produces
a literal dollar sign. Substitution happens after YAML parsing and is not
recursive: environment values containing YAML, newlines or `${...}` are preserved
as password bytes. Other fields are literal. Passwords are redacted by normal
Go formatting, structured logging, JSON and YAML serialization. Code must use
`Secret.Value()` only when passing credentials to the database driver.

## Probe settings

| Setting | Default | Accepted values / semantics |
|---|---|---|
| `mode` | `continuous` | `continuous` or `burst` |
| `interval` | `1s` | 10 ms through 24 h; exact integer microseconds |
| `timeout` | `2s` | 1 µs through 1 min |
| `window` | `10s` | 10 ms through 1 h, continuous mode only |
| `count` | `20` | 1 through 65,535, burst mode only |
| `packet_interval` | `100ms` | 10 ms through 1 min, burst mode only |
| `payload_size` | `56` | 24 through 1,400 bytes, ICMP only |

Continuous windows must be a multiple of the interval and contain at most
65,535 planned samples. This gives reproducible UTC-aligned boundaries without
fractional final intervals. Burst requires `(count-1)*packet_interval+timeout`
to fit both its round interval and one hour, preventing overlapping rounds.
The one-hour window/span bound leaves room in UInt32 microsecond offsets; runtime
must still check actual offsets after delays. Payload minimum reserves matching
identity bytes; the maximum avoids ordinary Ethernet fragmentation. Minimum
interval and total average rate ceiling (100,000 probes/s) guard accidental floods.
These are validation limits, not claims that all allowed loads are sustainable.

A target must declare an ID, host and protocol. IDs are 1–64 ASCII characters,
start with a letter/digit, then allow letters/digits, `_`, `.` or `-`. Target IDs
must be unique within a node; node IDs must be unique across deployments by
operator convention. Never derive IDs from mutable DNS results.

Host accepts an unbracketed IPv4/IPv6 literal or ASCII DNS hostname (punycode
for international names). Unspecified/multicast IPs, scoped IPv6, URLs, ports,
malformed numeric addresses and underscores are rejected. TCP requires port
1–65,535; ICMP rejects any `port`. Target-specific burst fields in continuous
mode, continuous `window` in burst mode, and TCP `payload_size` are rejected.
Global defaults may supply options for both modes; only applicable options are
used by each target. Up to 10,000 targets are accepted for controlled stress tests.

## Storage, runtime and logging

`config.example.yaml` lists the complete supported keys. Additional rules:

- ClickHouse requires 1–32 `host:port` endpoints (bracket IPv6 endpoints), a simple
  ASCII SQL database identifier, and a nonempty username. Native connection
  timeout defaults to 5 s and is limited to 1 ms–1 min. TLS is explicit; CA path
  and server name require TLS. CA path must be absolute. There is no insecure
  certificate-verification switch.
- Writer defaults: 1,000 records/batch, 5 s flush, 10 s write timeout, 8 buffered
  batches. Batch size is 1–10,000; buffer is 1–1,024 batches. Flush timeout is
  1 ms–1 min and write timeout is 1 ms–5 min. Client batching is the default;
  asynchronous INSERT is opt-in and requires `wait_for_async_insert: true`.
  Disabling acknowledgement would conflict with durable spool deletion.
  `buffer_batches * spool.segment_size` must not exceed 256 MiB. This bounds
  queued encoded payload capacity, not total process RSS.
- Spool defaults: enabled, `/var/lib/netprobe/spool`, 1 GiB maximum, 4 MiB segments,
  `drop_oldest`. `drop_newest` is also accepted. Sizes use integer `B`, `KiB`, `MiB`
  or `GiB`; maximum storage is 1 MiB–1 TiB, segment is 64 KiB–64 MiB and no larger
  than the spool cap. The 64 MiB bound limits each replay allocation. Directory
  must be absolute. Disabled spool settings still undergo validation so toggling it cannot revive invalid values.
- Runtime defaults: 4,096 in-flight operations, 64 outstanding TCP operations, 15 s shutdown
  timeout, 60 s DNS refresh, `ping` ICMP sockets. Require
  `1 <= tcp_max_inflight <= max_inflight <= 65535`. `raw` ICMP is explicit.
  Shutdown timeout is 1 ms–5 min; DNS refresh is 1 ms–24 h.
  `max_buffered_samples` defaults to 262,144, bounded between `max_inflight`
  and 1,000,000. `dns_workers` defaults to 4 (1–64);
  `dns_lookup_timeout` defaults to 5 s (1 ms–1 min).
  TCP uses one epoll loop; `tcp_max_inflight` bounds accepted operations including
  unconsumed results. There is no TCP worker-count setting.
- Logging supports `debug`, `info`, `warn`, `error` and `json`/`text`, defaulting
  to `info` and `json`. No HTTP management or metrics listener is configured.

Segment size also bounds each encoded batch, including its 84-byte disk header,
even when the spool is disabled. Large windows are split into stable fragments.
The collector and runtime output inbox each have a separate
`max_buffered_samples` budget. The inbox also has `max(1024, 2*target_count)`
record slots. These budgets do not include the serializer or native driver.
The spool enforces a further 4,096-file bound and accounts for rounded data
blocks; see [reliability](reliability.md). Disabled spool mode creates no queue
directory and cannot recover buffered data after process termination.
