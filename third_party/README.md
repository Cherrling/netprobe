# Third-party notices

The official ClickHouse driver supplies native protocol encoding, authenticated
TLS connections and acknowledged batched INSERTs. Its transitive modules provide
compression, column types and protocol support; they are not separate runtime
services. YAML supplies strict configuration parsing. No dependency source was
copied into our implementation. Versions are pinned in go.mod/go.sum.

Original module-level and nested license/notice files are retained under
licenses/. This includes notices for some module subpackages not currently linked.
The previously recorded YAML LICENSE remains in go-yaml-LICENSE; its NOTICE is
also included in the module notice directory. Include this directory in binary
release artifacts.

| Runtime dependency | Version | License notices |
|---|---|---|
| github.com/ClickHouse/ch-go | v0.75.0 | Apache-2.0 |
| github.com/ClickHouse/clickhouse-go/v2 | v2.51.0 | Apache-2.0 |
| github.com/andybalholm/brotli | v1.2.7 | MIT; BSD-3-Clause for flate |
| github.com/cespare/xxhash/v2 | v2.3.0 | MIT |
| github.com/go-faster/city | v1.0.1 | MIT |
| github.com/go-faster/errors | v0.8.0 | BSD-3-Clause |
| github.com/google/uuid | v1.6.0 | BSD-3-Clause |
| github.com/klauspost/compress | v1.20.3 | BSD-3-Clause; additional notices retained |
| github.com/paulmach/orb | v0.14.0 | MIT |
| github.com/pierrec/lz4/v4 | v4.1.33 | BSD-3-Clause |
| github.com/segmentio/asm | v1.2.1 | MIT-0 |
| github.com/shopspring/decimal | v1.6.0 | MIT |
| go.opentelemetry.io/otel | v1.47.0 | Apache-2.0 |
| go.opentelemetry.io/otel/trace | v1.47.0 | Apache-2.0 |
| go.yaml.in/yaml/v3 | v3.0.6 | MIT and Apache-2.0 |
| golang.org/x/sys | v0.49.0 | BSD-3-Clause |
