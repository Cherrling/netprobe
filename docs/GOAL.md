# Goal：实现高性能、ClickHouse-native 的分布式网络质量探测工具

## 1. 项目目标

从零设计并实现一个现代化的 SmokePing 替代工具，使用 Go 语言开发，面向长期、分布式、高精度的网络质量监控场景。

项目暂定名为 `netprobe`。

核心目标：

- 高性能、低资源占用。
- 单一 Go 二进制文件。
- 完全去中心化的探测节点架构。
- 支持多个节点同时向同一个 ClickHouse 写入数据。
- 使用 Grafana 作为唯一的可视化平台。
- 保留全部原始探测结果，而不是仅保存平均值或者分位数。
- 支持长期保存原始数据，尽可能降低存储成本。
- 支持连续探测与传统 SmokePing 批次探测。
- 在弱网、断网、数据库不可用等情况下，尽可能保证数据完整性。
- 具备生产环境部署能力，而不仅仅是一个概念验证项目。

项目应保持简洁、可靠、可维护，避免过度设计和不必要的抽象。

---

## 2. 不可变更的架构约束

整个系统只有三个核心组件：

```text
┌─────────────────┐
│ Probe A         │───────┐
│ config.yaml     │       │
└─────────────────┘       │
                          │
┌─────────────────┐       │
│ Probe B         │───────┼───── ClickHouse
│ config.yaml     │       │          │
└─────────────────┘       │          │
                          │          ▼
┌─────────────────┐       │       Grafana
│ Probe C         │───────┘
│ config.yaml     │
└─────────────────┘
```

每个 Probe：

- 运行完全相同的二进制文件。
- 使用独立的本地 YAML 配置文件。
- 独立执行网络探测任务。
- 独立维护本地缓冲区。
- 独立连接 ClickHouse。
- 独立处理写入失败和数据补传。
- 不需要知道其他 Probe 的存在。
- 不需要节点注册、服务发现或者集中式调度。

明确禁止引入以下非必要组件：

- 中心管理 Server。
- Server/Agent 控制平面。
- 自研 Web UI。
- REST API 管理平台。
- Redis。
- Kafka。
- RabbitMQ。
- PostgreSQL。
- InfluxDB。
- Prometheus 作为核心探测数据存储。
- Kubernetes 运行时依赖。
- 分布式一致性协议。

允许使用本地文件实现持久化队列，但不要为此引入额外的数据库服务。

Grafana 直接通过 ClickHouse Datasource 查询数据。

---

## 3. 技术栈

- 语言：Go。
- 配置：YAML。
- 数据库：ClickHouse。
- 数据库驱动：优先使用官方维护的 `clickhouse-go/v2`。
- 数据库通信：优先使用 ClickHouse Native Protocol，支持 TLS。
- 可视化：Grafana + ClickHouse Datasource。
- 日志：Go 标准库 `log/slog`。
- 部署：单二进制、systemd、Docker。
- 开源许可证：暂定 Apache-2.0。
- 主要运行平台：Linux amd64、Linux arm64。

优先使用 Go 标准库。

第三方依赖必须具备明确的实际价值，不要为了简单功能引入大型框架。

如复用其他开源项目的代码，必须审查许可证兼容性并保留必要的版权声明。

---

## 4. 探测模式

必须支持两种独立的探测模式。

### 4.1 Continuous Mode（默认模式）

按照固定时间间隔持续发送探测包。

例如：

```yaml
mode: continuous
interval: 1s
timeout: 2s
window: 10s
```

上述配置表示：

- 每秒发送一个探测包。
- 每个探测包的超时时间为 2 秒。
- 每 10 秒形成一个逻辑数据窗口。
- 每个窗口通常包含 10 个探测结果。

探测调度和数据库写入必须解耦。

不能因为数据库写入阻塞而导致探测停止，也不能因为上一个探测包没有返回而阻塞下一个探测包的发送。

例如：

```text
0s    SEND #1
1s    SEND #2
2s    SEND #3
3s    SEND #4
...
```

即使 #1 尚未返回，#2 和 #3 也必须按照计划发送。

连续模式需要支持：

- 100ms、200ms、500ms、1s、5s 等可配置探测间隔。
- 固定速率调度，而不是简单地在每次探测结束后 sleep。
- 多个探测包同时处于 in-flight 状态。
- 乱序响应匹配。
- 超时管理。
- 调度延迟统计。
- 窗口边界管理。
- 程序暂停、系统休眠和时钟跳变处理。

逻辑窗口与 ClickHouse INSERT 批次是两个不同概念，不能混为一谈。

### 4.2 Burst Mode

兼容传统 SmokePing 的探测方式。

例如：

```yaml
mode: burst
interval: 60s
count: 20
packet_interval: 100ms
timeout: 2s
```

表示每隔 60 秒启动一次探测轮次，每轮发送 20 个探测包，相邻包间隔 100ms。

必须明确：

- interval 表示相邻轮次计划开始时间的间隔。
- packet_interval 表示轮次内部相邻探测包的计划发送间隔。
- timeout 表示单个探测包的超时时间。
- 同一个轮次内允许多个探测包同时等待响应。

对于可能导致轮次重叠的配置，必须有明确的校验或者调度策略。

两种模式应共享探测后端、数据结构、写入机制和 Grafana 查询方式。

---

## 5. 探测协议

第一阶段必须实现：

1. ICMP Echo。
2. TCP Connect。

后续可扩展：

- DNS Query。
- HTTP/HTTPS。
- TLS Handshake。
- UDP Echo。
- Traceroute。

不要在 MVP 阶段实现所有扩展协议，但底层接口不能与 ICMP 强耦合。

### 5.1 ICMP 实现要求

禁止通过为每次探测启动外部 `ping` 进程实现。

优先考虑 Go 原生网络接口以及 `golang.org/x/net/icmp`。

要求：

- 支持 IPv4 和 IPv6。
- 使用共享或者有限数量的 Socket。
- 支持大量目标的并发探测。
- 正确匹配 ICMP Identifier、Sequence Number、目标地址及必要的 payload 标识。
- 正确处理 Sequence Number 回绕。
- 正确处理重复响应、乱序响应和迟到响应。
- 正确处理 ICMP Destination Unreachable。
- 不能将其他进程或其他探测任务的 Echo Reply 错误匹配到当前任务。
- 使用单调时钟计算 RTT。
- 明确 Socket 权限需求。
- 优先考虑最小权限部署。
- 不要求整个进程必须以 root 身份运行。

需要评估 Linux unprivileged ping socket 与 `CAP_NET_RAW` 两种实现方式。

禁止无意义地为每个目标或者每个探测包创建新的 Socket、goroutine 和 timer。

### 5.2 TCP Connect

使用 TCP 三次握手完成所需时间作为探测延迟。

要求：

- 支持 IPv4 和 IPv6。
- 支持自定义目标端口。
- 支持自定义连接超时。
- 连接完成后及时关闭。
- 区分连接超时、Connection Refused、网络不可达以及本地错误。
- 不发送额外的应用层数据。
- 不允许无限制创建并发连接。

特别注意：TCP Connection Refused 不等价于 ICMP 丢包，应单独保留状态。

---

## 6. 配置文件

提供完整、清晰、可直接使用的 `config.example.yaml`。

配置结构可参考：

```yaml
node:
  id: hk-01
  name: Hong Kong 01
  region: hk
  provider: ovh

clickhouse:
  addresses:
    - clickhouse.example.com:9440
  database: netprobe
  username: hk_writer
  password: ${CLICKHOUSE_PASSWORD}
  tls: true
  connect_timeout: 5s

writer:
  batch_size: 1000
  flush_interval: 5s
  async_insert: true
  wait_for_async_insert: true

spool:
  enabled: true
  directory: /var/lib/netprobe/spool
  max_size: 1GiB
  overflow_policy: drop_oldest

probe_defaults:
  mode: continuous
  interval: 1s
  timeout: 2s
  window: 10s
  payload_size: 56

targets:
  - id: cloudflare
    host: 1.1.1.1
    protocol: icmp

  - id: google
    host: 8.8.8.8
    protocol: icmp
    interval: 500ms

  - id: singapore
    host: sg.example.com
    protocol: icmp
    mode: burst
    interval: 60s
    count: 20
    packet_interval: 100ms

  - id: singapore-https
    host: sg.example.com
    protocol: tcp
    port: 443
    interval: 2s

runtime:
  max_inflight: 4096
  shutdown_timeout: 15s

logging:
  level: info
  format: json
```

上述参数是建议的初始值，不要求机械照搬。可以根据实际实现进行合理调整，但必须记录调整原因。

配置要求：

- 支持全局默认配置。
- 支持目标级别覆盖。
- 支持环境变量注入敏感信息。
- 严格校验未知字段。
- 校验节点 ID、目标 ID 和唯一性。
- 校验时间参数、并发参数、端口及协议组合。
- 启动前发现非法配置。
- 日志和配置检查输出不得泄露密码。
- 提供配置检查命令。

节点 ID 和目标 ID 必须具备稳定性，不能因为程序重启而变化。

对于域名目标，需要支持定期重新解析 DNS，并记录实际探测 IP。

同一个逻辑数据窗口内，如果目标实际 IP 发生变化，应结束当前窗口或者采用其他明确的数据分割策略，确保每条记录中的目标 IP 与实际探测结果一致。

---

## 7. ClickHouse 数据模型

这是本项目最重要的技术设计之一。

不要直接选择一个 Schema 然后停止研究。

必须通过真实 ClickHouse 实例完成数据结构、压缩率、写入性能及查询性能的对比实验。

### 7.1 数据粒度

至少研究并实现以下数据模型的 Benchmark。

#### Model A：每个探测包一行

```sql
timestamp DateTime64(3, 'UTC'),
node LowCardinality(String),
target LowCardinality(String),
protocol Enum8(...),
target_ip IPv6,
rtt_us UInt32,
status UInt8
```

优点是查询灵活、时间戳精确。

缺点是行数和重复元数据较多。

#### Model B：每个逻辑窗口一行

```sql
timestamp DateTime64(3, 'UTC'),
node LowCardinality(String),
target LowCardinality(String),
protocol Enum8(...),
target_ip IPv6,
rtt_us Array(UInt32),
status Array(UInt8)
```

这是当前优先考虑的生产数据模型。

#### Model C：Nullable Array

```sql
rtt_us Array(Nullable(UInt32))
```

比较 Nullable Null Map 与独立状态数组的实际压缩开销和查询性能。

注意：NULL 只能表示 RTT 无效，不能完整表达错误原因。

如果最终采用 Nullable Array，仍需保留必要的失败状态信息。

#### Model D：附带时间偏移的 Array

```sql
timestamp DateTime64(3, 'UTC'),
send_offset_us Array(UInt32),
rtt_us Array(UInt32),
status Array(UInt8)
```

通过时间偏移保留每个探测包相对于窗口起始时间的实际发送时间。

必须比较以下两种策略：

1. 保存每个探测包的实际发送时间偏移。
2. 保存计划发送间隔，并通过数组下标推导计划时间，仅在实际发送时间偏离计划时保存额外信息。

不能将计划发送时间与实际发送时间混淆。

如果某次探测没有实际发送，必须能够表达这个事实，而不是将其记录为网络丢包。

### 7.2 推荐初始 Schema

以下 Schema 是实验起点，不是未经验证的最终方案。

```sql
CREATE DATABASE IF NOT EXISTS netprobe;

CREATE TABLE IF NOT EXISTS netprobe.samples
(
    timestamp DateTime64(3, 'UTC')
        CODEC(DoubleDelta, ZSTD(1)),

    node LowCardinality(String)
        CODEC(ZSTD(1)),

    target LowCardinality(String)
        CODEC(ZSTD(1)),

    protocol Enum8(
        'icmp' = 1,
        'tcp' = 2,
        'dns' = 3,
        'http' = 4
    ),

    mode Enum8(
        'continuous' = 1,
        'burst' = 2
    ),

    target_ip IPv6
        CODEC(ZSTD(1)),

    target_port UInt16
        CODEC(ZSTD(1)),

    interval_us UInt64
        CODEC(ZSTD(1)),

    send_offset_us Array(UInt32)
        CODEC(ZSTD(1)),

    rtt_us Array(UInt32)
        CODEC(ZSTD(1)),

    status Array(UInt8)
        CODEC(ZSTD(1)),

    CONSTRAINT sample_length
        CHECK length(rtt_us) = length(status),

    CONSTRAINT offset_length
        CHECK length(send_offset_us) = length(status)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(timestamp)
ORDER BY (node, target, protocol, timestamp)
SETTINGS index_granularity = 8192;
```

根据去重机制、数据模型实验及查询需求，可以合理调整 Schema。

### 7.3 字段设计要求

- RTT 使用微秒整数。
- Go 内部使用 `time.Duration` 计算。
- 优先使用 `UInt32` 保存 RTT。
- 不使用 Float64 保存原始 RTT。
- 使用 IPv6 类型统一表示 IPv4-mapped IPv6 和 IPv6 地址。
- 节点和目标标识优先测试 `LowCardinality(String)`。
- 不引入中心化整数 ID 分配系统。
- 不默认使用随机 UUID 作为每个探测包的标识。
- 不重复保存可以从原始结果廉价计算的统计值。
- 不丢弃原始 RTT 数据。
- 不默认进行降采样。
- 默认永久保留数据。
- 支持管理员自行配置 TTL。
- 所有时间戳使用 UTC。
- 明确每个时间戳字段表示计划时间、实际发送时间还是写入时间。
- 对时间偏移、窗口长度、RTT 等字段进行溢出检查。

状态码至少区分：

```text
0  OK
1  TIMEOUT
2  UNREACHABLE
3  REFUSED
4  LOCAL_ERROR
5  DNS_ERROR
6  NOT_SENT
7  CANCELLED
```

状态码必须具有稳定定义，不能在后续版本中随意改变已有数值的语义。

不要在主要时序表中保存大量完整错误字符串。

必须在文档中精确定义：

- 哪些状态计入网络丢包。
- 哪些状态计入服务不可用。
- 哪些状态表示探测器自身故障。
- 哪些状态不应计入实际发送包数量。

---

## 8. ClickHouse 压缩策略

压缩率是项目的核心优化指标之一，但不能为了压缩率而破坏查询性能、写入性能或者数据精度。

所有压缩必须是无损压缩。

### 8.1 Codec 实验

至少对适用字段测试以下 Codec：

- 默认 LZ4。
- ZSTD(1)。
- ZSTD(3)。
- ZSTD(6)。
- Delta + ZSTD(1)。
- DoubleDelta + ZSTD(1)。
- T64 + ZSTD(1)。

根据 ClickHouse 当前版本的实际支持情况测试其他适用 Codec。

不能假设所有 Codec 都支持 Array、LowCardinality 或所有数值类型。

必须通过真实 DDL 创建和数据写入验证兼容性。

建议：

- 时间戳重点测试 Delta 和 DoubleDelta。
- RTT 重点测试 ZSTD 和 T64。
- 状态数组重点测试 ZSTD。
- 字符串字段重点测试 LowCardinality。
- 时间偏移数组重点测试规则整数序列的压缩效果。

### 8.2 测试矩阵

至少包含：

```text
A1: 每包一行 + LZ4
A2: 每包一行 + ZSTD(1)
A3: 每包一行 + T64/ZSTD

B1: 每窗口一行 + LZ4
B2: 每窗口一行 + ZSTD(1)
B3: 每窗口一行 + ZSTD(3)
B4: 每窗口一行 + ZSTD(6)
B5: 每窗口一行 + 适用的专用 Codec

C1: Nullable RTT Array
C2: RTT Array + Status Array

D1: 保存完整时间偏移
D2: 固定间隔推导时间
D3: 固定间隔 + 稀疏时间偏差
```

不支持的组合应记录为不支持，不得静默替换后伪造实验结果。

### 8.3 测试数据

编写独立、可重复运行的数据生成器，模拟真实网络特征。

至少包含：

- 稳定的本地网络。
- 稳定的跨地域网络。
- 较高基准 RTT 的跨洲网络。
- 正常随机抖动。
- 长时间缓慢延迟变化。
- 晚高峰拥塞。
- 突发延迟尖峰。
- 随机丢包。
- 连续丢包。
- 完全断网。
- DNS 地址变化。
- 调度时间偏差。
- 多节点异步写入。
- 历史数据补传。

禁止仅使用均匀分布的随机整数作为全部测试数据。

使用固定随机种子，保证所有模型输入完全相同。

如果条件允许，采集实际网络探测数据作为补充测试集。

### 8.4 测量指标

至少记录：

- 未压缩数据大小。
- 压缩后的列数据大小。
- 表实际磁盘占用。
- 压缩比。
- 每个原始探测结果的实际磁盘占用。
- 每个逻辑窗口的实际磁盘占用。
- 写入吞吐量。
- INSERT 延迟。
- 后台 Merge CPU 消耗。
- 后台 Merge 时间。
- 磁盘写放大。
- Part 数量。
- Marks 和索引开销。
- 查询延迟 P50/P95/P99。
- 查询读取行数及字节数。
- 查询内存占用。

使用 ClickHouse 系统表获取实际数据，包括但不限于：

```text
system.parts
system.parts_columns
system.part_log
system.query_log
system.merges
```

系统表的具体字段以实验使用的 ClickHouse 版本为准。

分别记录：

1. 实际持续写入状态。
2. 后台 Merge 相对稳定后的状态。
3. 必要时的受控完全合并状态。

不能仅通过 `OPTIMIZE FINAL` 后的理想压缩结果宣称生产环境的实际压缩率。

最终生成 `docs/benchmark.md`，记录实验环境、ClickHouse 版本、数据规模、Schema、完整测试命令、原始数据和结论。

---

## 9. MergeTree 引擎与物理布局

### 9.1 引擎选择

默认从普通 MergeTree 开始。

必须对比研究：

- MergeTree。
- ReplacingMergeTree。
- AggregatingMergeTree。
- 非复制表的 INSERT Deduplication 机制。

不要因为 ReplacingMergeTree 可以后台去重就直接将其作为默认方案。

必须理解：

- ClickHouse 主键不提供传统关系型数据库的唯一性约束。
- ReplacingMergeTree 的后台去重不是立即发生的。
- `FINAL` 可能增加查询成本。
- 后台去重不能自动等价于端到端 Exactly-once。

AggregatingMergeTree 仅在长期查询确实成为性能瓶颈时作为辅助聚合表使用。

原始探测数据表必须保留。

### 9.2 排序键

优先测试：

```sql
ORDER BY (node, target, protocol, timestamp)
```

同时对比：

```sql
ORDER BY (target, node, protocol, timestamp)
```

以及：

```sql
ORDER BY (timestamp, node, target, protocol)
```

必要时测试时间桶作为前导字段的混合方案。

比较以下查询场景：

- 单节点到单目标的历史数据。
- 单目标在多个节点的探测数据。
- 单节点所有目标的状态。
- 所有节点最近一段时间的状态。
- 所有节点之间的网络质量矩阵。
- 长时间范围内的延迟分布。

排序键必须在压缩效果和实际查询模式之间取得平衡。

如果最终去重方案依赖排序键，必须明确数据的逻辑唯一键。

### 9.3 分区

默认：

```sql
PARTITION BY toYYYYMM(timestamp)
```

可以比较无显式分区、按月分区以及必要时的按日分区。

不要按节点或者目标创建分区。

必须避免过度分区导致的小 Part 和 Merge 压力。

### 9.4 索引粒度

测试：

```text
1024
2048
4096
8192
```

同时考虑自适应索引粒度及 `index_granularity_bytes` 的影响。

重点比较：

- 短时间范围查询。
- 单目标查询。
- 大范围聚合查询。
- 索引和 Marks 的实际空间开销。

不要仅凭传统 ClickHouse 调优经验修改默认值。

### 9.5 数据 Part

研究 Compact Part 和 Wide Part 的实际行为。

重点关注大量低吞吐量 Probe 同时写入时：

- 每秒产生的 Part 数量。
- 后台 Merge 是否能够追上写入速度。
- 小 Part 堆积情况。
- ClickHouse Async Insert 的批次合并效果。
- 不同节点和不同数据库用户对异步写入缓冲聚合的影响。

正常运行时不能持续出现 `Too many parts`。

---

## 10. ClickHouse 写入机制

所有探测结果必须通过统一写入模块处理。

禁止每个探测包直接执行一次 INSERT。

实现：

- 批量写入。
- 定时刷新。
- 有界内存缓冲区。
- 连接池。
- 写入超时。
- 失败重试。
- 指数退避。
- 随机 jitter。
- Graceful Shutdown。
- 本地持久化补传。

写入条件包括：

- 达到 batch_size。
- 达到 flush_interval。
- 程序正常退出。

支持 ClickHouse Async Insert，但不能将其作为未经验证的唯一方案。

至少对比：

1. 客户端批量同步 INSERT。
2. 客户端批量异步 INSERT。
3. 不同批量大小和刷新周期。

如果启用 Async Insert，默认启用：

```text
wait_for_async_insert = 1
```

只有在 ClickHouse 确认写入成功后，才能根据定义的数据可靠性协议清理本地持久化记录。

测试 1、10、50、100 个独立 Probe 并发写入时数据库的表现。

---

## 11. 数据可靠性与去重

探测节点与数据库可能位于不同国家或者不同网络环境。

必须将网络中断视为正常运行场景，而不是异常的边缘情况。

### 11.1 本地持久化队列

设计轻量级本地持久化 Spool/WAL。

要求：

- ClickHouse 不可用时继续探测。
- 网络恢复后自动补传。
- 支持程序重启后的恢复。
- 支持磁盘占用上限。
- 支持分段文件。
- 支持校验和。
- 识别截断或损坏记录。
- 支持原子化确认和删除。
- 不允许无限增长。
- 不引入额外数据库服务。
- 不允许写入失败导致无限制内存增长。

需要明确不同持久化策略的可靠性与性能权衡：

- 每批次 fsync。
- 定时 fsync。
- 仅在写入失败后持久化。

如果目标是进程崩溃后也能保留尚未写入的数据，必须在发送到数据库前完成相应的持久化，而不是仅在写入失败后才创建本地文件。

默认采用可靠性合理、性能可控的方案。

### 11.2 去重

必须重点处理以下情况：

```text
Probe 发起 INSERT
ClickHouse 实际成功写入
网络连接中断
Probe 未收到确认
Probe 再次发送同一批数据
```

要求研究：

- 持久化批次 ID。
- 稳定的 INSERT Deduplication Token。
- 非复制 MergeTree 的有限去重窗口。
- ReplacingMergeTree。
- 查询阶段逻辑去重。

明确实际交付语义：

- At-most-once。
- At-least-once。
- 有限窗口幂等。
- Exactly-once。

不能在没有严格证明的情况下宣称实现了 Exactly-once。

如果最终采用有限去重窗口，必须测试以下情况：

- 窗口内重试。
- 窗口外补传。
- ClickHouse 重启。
- Probe 重启。
- 同一批次被部分处理。
- Async Insert 与去重机制组合。
- 不同批次出现相同数据。

由于重复数据会影响丢包率及延迟统计，必须提供可验证的数据一致性策略。

### 11.3 Backpressure

探测调度与写入处理必须隔离。

当数据库长时间不可用且本地 Spool 达到上限时，应按照明确配置执行溢出策略，例如：

- 丢弃最旧数据。
- 丢弃最新数据。
- 暂停新的探测。

无论采用哪种策略，都必须记录数据损失数量及时间范围。

禁止静默丢弃数据。

---

## 12. 时间与调度语义

网络探测系统必须正确处理时间。

要求：

- 使用单调时钟计算 RTT。
- 使用 UTC Wall Clock 保存历史时间。
- 不允许 NTP 时间调整导致负 RTT。
- 不允许系统休眠后集中补发大量已经过期的探测包。
- 不允许调度漂移无限积累。
- 调度错过的探测必须与真实网络丢包分离。
- 记录计划发送时间与实际发送时间的必要信息。
- 合理处理长时间挂起和恢复。
- 多节点依赖系统时钟同步，文档中说明 NTP 的重要性。

连续模式的窗口必须以明确、可重复的规则划分。

迟到的响应必须有明确处理策略。

窗口只有在相关探测全部完成、超时或者被取消后才能最终形成不可变的数据记录。

不允许同一个迟到响应导致已经完成的窗口被重复写入。

---

## 13. Grafana Dashboard

不开发自研前端。

使用官方或受维护的 Grafana ClickHouse Datasource。

在仓库中提供可直接导入或自动 Provisioning 的 Dashboard JSON。

至少包含以下 Dashboard。

### 13.1 Overview

- 所有探测节点。
- 所有监控目标。
- 最近活跃时间。
- 最近探测状态。
- 平均延迟。
- P50/P95/P99。
- 丢包率。
- 服务不可用率。
- 探测器错误率。
- 数据缺失状态。

### 13.2 Latency Detail

支持通过 Grafana Variables 选择：

- Node。
- Target。
- Protocol。
- Target IP。
- Region。
- Time Range。

面板包含：

- RTT 时间序列。
- 最小 RTT。
- 最大 RTT。
- 平均 RTT。
- P50/P95/P99。
- 延迟分布。
- RTT Heatmap。
- 丢包率。
- 抖动指标。
- 目标实际 IP 变化。

### 13.3 SmokePing-style Distribution

尽可能还原 SmokePing 的核心表达：

- 中位数延迟曲线。
- 延迟分布。
- 丢包程度。

优先使用 Grafana 原生 Heatmap、Time Series 和其他原生面板实现。

如无法完全复现原版烟雾图的视觉效果，使用语义等价的延迟分布热力图和丢包率面板。

不要因此开发独立 Web UI 或强制依赖复杂的第三方面板插件。

### 13.4 Network Matrix

在多个探测节点互相探测的情况下，展示：

```text
        HK      SG      JP      US

HK       -      35      48     148
SG      36       -      69     172
JP      49      71       -     108
US     149     174     110       -
```

支持：

- 平均 RTT。
- P50 RTT。
- P95 RTT。
- 丢包率。
- 时间范围筛选。

方向必须明确。

不能将 A 到 B 的 RTT 自动视为 B 到 A 的 RTT。

没有配置相应探测任务的矩阵单元格应显示无数据，而不是零延迟。

### 13.5 SQL 查询要求

- 尽可能使用 ClickHouse 原生聚合函数。
- 研究 Array 聚合函数。
- 在必要时使用 ARRAY JOIN。
- 不要在所有查询中无条件展开全部数组。
- 根据 Grafana 时间范围动态选择时间桶。
- 限制返回点数，避免浏览器处理过量数据。
- 长时间查询时避免无意义的全表扫描。
- 正确处理 NULL、空数组和全部失败的窗口。
- 禁止将无效 RTT=0 纳入延迟统计。
- 禁止直接对各窗口的丢包百分比做不加权平均。
- 禁止直接对各窗口的 P99 再取平均作为全局 P99。
- 明确定义抖动指标的计算方式。
- 区分无数据、网络丢包和探测器故障。

测试以下查询范围：

```text
15 分钟
1 小时
6 小时
24 小时
7 天
30 天
365 天
```

如果原始数据查询存在明确性能瓶颈，可以引入辅助聚合表。

辅助聚合表应保留可合并的统计状态，例如 count、sum、quantile state 等，而不是仅保存不可正确二次聚合的最终平均值和分位数。

---

## 14. 性能设计要求

优先实现简单正确的系统，再通过 Profiling 发现和解决真实性能瓶颈。

重点优化：

- ICMP Socket 数量。
- Goroutine 数量。
- Timer 数量。
- 内存分配。
- GC 压力。
- 批量数据库写入。
- 网络传输开销。
- 序列化开销。
- Spool 磁盘写入。
- 大量目标的任务调度。
- 响应包匹配效率。

禁止：

- Busy Loop。
- 无限制创建 goroutine。
- 无限制扩大 channel。
- 每个包新建数据库连接。
- 每个包单独写入 ClickHouse。
- 每次探测重复解析不必要的配置。
- 对全部探测任务执行高频线性扫描，除非实测证明开销可以接受。
- 为了追求理论性能而引入没有实际收益的复杂实现。

使用 Go Benchmark 和 pprof 测量：

- CPU。
- Heap。
- Allocations。
- Goroutine。
- Mutex。
- Block。

测试不同规模：

```text
10 targets
100 targets
1000 targets
10000 targets
```

以及不同发送速率。

10000 targets 是压力测试场景，不代表默认必须无条件支持该规模。

记录具体测试环境、发送速率、并发数量、CPU、内存及调度延迟。

高并发测试应优先使用本地模拟目标或者受控测试环境，不得对第三方公共地址进行高频压力测试。

---

## 15. 可观测性

程序自身应提供必要的运行状态。

至少记录：

- 当前探测任务数量。
- 当前 in-flight 数量。
- 实际发送包数。
- 接收包数。
- 超时包数。
- 本地错误数。
- 调度延迟。
- 写入成功及失败次数。
- 批次写入延迟。
- 内存缓冲区长度。
- Spool 磁盘占用。
- 待补传数据量。
- 被主动丢弃的数据量。
- 最近成功写入时间。

使用结构化日志。

可以提供可选的 Prometheus `/metrics` 接口用于监控 Probe 自身，但 Prometheus 不得成为核心功能的依赖。

如果提供 HTTP metrics 或 pprof：

- 默认关闭，或者仅绑定 loopback。
- 不允许默认暴露到公网。
- 不得泄露敏感配置。

不要为每次成功探测输出一条 INFO 日志。

---

## 16. 安全要求

- 支持 ClickHouse TLS。
- 默认验证服务器证书。
- 支持自定义 CA。
- 禁止默认启用 insecure skip verify。
- 密码支持环境变量。
- 日志不得输出密码。
- ClickHouse Writer 使用最小权限账号。
- Grafana 使用只读账号。
- 数据库管理员权限仅用于初始化和迁移。
- Probe 正常运行不需要 CREATE TABLE、DROP TABLE 或 ALTER TABLE 权限。
- 支持非 root 运行。
- systemd 配置应采用必要的最小权限。
- 本地 Spool 文件权限合理。
- 查询与 INSERT 使用安全的参数绑定或驱动提供的结构化接口。
- 不允许配置内容导致任意 SQL 注入。
- 对探测速率和并发数量设置合理限制。
- 不默认对外暴露管理接口。

文档中明确说明：

每节点独立 INSERT 账号并不自动意味着该节点只能写入属于自己的 node ID。

如需要数据库层面的强节点隔离，应研究并明确额外的访问控制方案及限制，不要宣称普通 INSERT 权限能够实现完整的行级写入隔离。

---

## 17. CLI

保持 CLI 简洁。

建议支持：

```bash
netprobe run --config config.yaml

netprobe check --config config.yaml

netprobe version

netprobe migrate --config config.yaml
```

可以将数据库迁移设计为输出或者执行 SQL 的独立子命令。

仍然只发布一个 netprobe 二进制。

正常运行模式不得擅自修改数据库 Schema。

收到 SIGTERM 或 SIGINT 时：

1. 停止调度新的探测任务。
2. 在合理时间内完成或者取消现有探测。
3. 处理未完成的逻辑窗口。
4. 刷新写入缓冲区。
5. 持久化未确认的数据。
6. 关闭网络 Socket 和数据库连接。
7. 正常退出。

必须有明确的整体退出超时，避免进程无法停止。

---

## 18. 仓库结构

建议：

```text
netprobe/
├── cmd/
│   └── netprobe/
│       └── main.go
├── internal/
│   ├── config/
│   ├── model/
│   ├── scheduler/
│   ├── probe/
│   │   ├── icmp/
│   │   └── tcp/
│   ├── collector/
│   ├── storage/
│   │   └── clickhouse/
│   ├── spool/
│   └── telemetry/
├── migrations/
├── grafana/
│   ├── dashboards/
│   └── provisioning/
├── benchmark/
│   ├── generator/
│   ├── schemas/
│   ├── queries/
│   └── scripts/
├── deploy/
│   ├── docker-compose.yaml
│   ├── Dockerfile
│   └── netprobe.service
├── docs/
│   ├── architecture.md
│   ├── database.md
│   ├── benchmark.md
│   ├── reliability.md
│   └── configuration.md
├── config.example.yaml
├── Makefile
├── go.mod
├── go.sum
├── LICENSE
└── README.md
```

此目录结构仅作为参考。

不要为了遵循目录结构而创建没有实际价值的空 package 或抽象层。

---

## 19. 测试要求

### 19.1 单元测试

覆盖：

- 配置解析。
- 配置继承。
- 配置校验。
- ICMP 响应匹配。
- Sequence Number 回绕。
- Timeout 管理。
- 迟到响应。
- 重复响应。
- 连续探测调度。
- Burst 调度。
- 窗口划分。
- RTT 单位转换。
- 状态码处理。
- 数据序列化。
- 批量写入。
- Spool 恢复。
- 数据去重标识。
- Graceful Shutdown。

尽可能使用可控时钟和模拟探测后端，避免大量依赖真实 sleep 的不稳定测试。

### 19.2 集成测试

使用真实 ClickHouse 实例。

至少验证：

- Schema 创建。
- 多节点同时写入。
- Array 数据正确写入。
- IPv4 和 IPv6 地址正确保存。
- 查询结果与参考实现一致。
- 数据库认证。
- TLS。
- 数据库断开与恢复。
- 历史数据补传。
- 重复写入。
- Async Insert。
- Grafana SQL 查询兼容性。

### 19.3 故障注入

在受控 Linux 网络环境中使用：

- Linux Network Namespace。
- veth。
- `tc netem`。
- 防火墙规则。
- 数据库容器停止及重启。
- 进程异常终止。

模拟：

- 1%、5%、20%、100% 丢包。
- 固定延迟。
- 随机抖动。
- 数据包乱序。
- 数据包重复。
- 连续断网。
- DNS 解析变化。
- ClickHouse 不可用。
- INSERT 已提交但 ACK 丢失。
- 本地磁盘空间耗尽。
- Spool 文件部分写入或损坏。
- Probe 重启。
- 系统时钟调整。

验证：

- 实际探测丢包率计算是否正确。
- 网络丢包与本地调度失败是否被区分。
- 数据恢复行为是否符合交付语义。
- 内存和磁盘占用是否始终有界。
- 多个探测目标是否会因单个目标故障而互相阻塞。

---

## 20. 代码质量

这是一个长期维护的基础设施项目，而不是一次性脚本。

禁止 AI slop。

具体要求：

- 不要引入没有实际必要的 interface。
- 不要为只有一个实现的简单模块创建复杂工厂。
- 不要滥用设计模式。
- 不要创建大量单行包装函数。
- 不要创建不必要的公共 API。
- 不要保留废弃代码。
- 不要保留未使用的配置项。
- 不要生成大量重复文档。
- 不要留下空实现。
- 不要通过 TODO 掩盖核心功能缺失。
- 不要为了兼容不存在的旧版本引入兼容层。
- 不要吞掉错误。
- 不要使用 panic 处理普通运行时错误。
- 不要通过增加复杂性来解决未经证实的性能问题。
- 注释解释设计原因和不明显的约束，而不是重复描述代码。

必须运行：

```bash
go fmt ./...
go vet ./...
go test ./...
go test -race ./...
```

平台或者权限相关测试如果无法执行，应明确记录原因，不得伪造通过结果。

关键性能优化必须有 Benchmark 证据。

---

## 21. 实施阶段

按照以下阶段自主推进，不需要每完成一个阶段就等待人工确认。

### Phase 0：调研与设计

- 检查当前 Git 仓库状态。
- 阅读已有代码和文档。
- 查阅 ClickHouse、Go 网络接口及 Grafana Datasource 的官方文档。
- 确定实际依赖版本。
- 设计数据语义和调度模型。
- 创建架构文档。
- 创建初始任务清单。
- 明确尚待实验验证的设计决策。

### Phase 1：ClickHouse 数据库实验

优先完成：

- 数据生成器。
- 多套 Schema。
- Codec 实验。
- 排序键实验。
- 索引粒度实验。
- Part 和 Merge 行为测试。
- 查询 Benchmark。
- 初步存储成本报告。

选定有实验依据的初始生产 Schema。

### Phase 2：核心探测引擎

实现：

- 配置模块。
- 数据模型。
- 连续调度。
- Burst 调度。
- ICMP。
- TCP Connect。
- 窗口收集器。
- 单元测试。

### Phase 3：存储和可靠性

实现：

- ClickHouse Writer。
- 批量写入。
- 本地持久化队列。
- 重试及补传。
- 去重策略。
- Graceful Shutdown。
- 故障恢复测试。

### Phase 4：Grafana

完成：

- Datasource Provisioning。
- Overview Dashboard。
- Latency Detail Dashboard。
- SmokePing-style Distribution Dashboard。
- Network Matrix Dashboard。
- 查询优化。

### Phase 5：压力测试及优化

执行：

- 多目标压力测试。
- 多节点并发写入。
- 弱网测试。
- 长时间运行测试。
- CPU/Heap Profiling。
- 数据库压缩及查询复测。

对发现的问题进行针对性修复。

### Phase 6：交付

完成：

- README。
- 部署文档。
- Docker Compose。
- systemd。
- CI。
- 多架构构建。
- 数据库设计报告。
- Benchmark 报告。
- 已知限制。
- 后续优化方向。

---

## 22. Git 工作流

首先检查仓库现状及用户已有修改。

不要覆盖用户已有文件，不要擅自丢弃已有工作。

创建独立开发分支，例如：

```text
feat/netprobe-initial
```

如果该分支已经存在，则检查其状态后合理选择或者继续使用。

开发过程中持续创建有意义的小型 Commit。

例如：

```text
docs: define probe architecture and data semantics
bench: add ClickHouse schema benchmark harness
feat: implement continuous and burst scheduler
feat: implement shared ICMP probe backend
feat: add ClickHouse batch writer
feat: implement durable local spool
feat: provision Grafana dashboards
test: add network fault injection tests
perf: optimize measured scheduler bottlenecks
docs: finalize deployment and benchmark reports
```

要求：

- 每个 Commit 尽可能对应一个独立的逻辑变更。
- 不要在 main 分支直接进行开发。
- 不要自动合并到 main。
- 不要执行破坏性 Git 操作。
- 不要提交密码、真实数据库凭据或大型生成数据集。
- 不要仅为了增加 Commit 数量而制造无意义提交。
- 不要将任务完成前的全部修改堆积到一个巨大 Commit。
- 如果有配置好的远程仓库，也不要未经授权执行强制推送。

---

## 23. 验收标准

最终项目必须达到：

1. 可以通过一个 Go 二进制独立运行。
2. 至少三个独立 Probe 可以同时向同一个 ClickHouse 写入数据。
3. Continuous Mode 和 Burst Mode 均可正常运行。
4. 默认使用 Continuous Mode。
5. ICMP IPv4、ICMP IPv6 和 TCP Connect 可正常探测。
6. 完整保存原始探测结果及必要时间信息。
7. 能够区分网络丢包、服务故障、本地错误和数据缺失。
8. ClickHouse 不可用时，Probe 在配置允许范围内继续工作。
9. 数据库恢复后自动补传。
10. 数据交付语义明确并经过故障测试。
11. 数据库压缩策略具有真实 Benchmark 支持。
12. 数据库引擎、排序键和分区策略具有明确设计依据。
13. Grafana 可以直接查询并展示探测数据。
14. 正常负载下不会无限增加 goroutine、内存、Spool 文件或 ClickHouse Part。
15. 支持 Docker Compose 部署基础设施。
16. 支持 Linux systemd 部署 Probe。
17. 提供可复现的 Benchmark 和测试流程。
18. 核心测试通过。
19. 不存在未经说明的核心功能空实现。
20. 不存在明显无用代码和过度设计。

---

## 24. 最终交付报告

完成开发后，输出实际工程报告。

至少包含：

### Architecture

最终架构与关键设计决策。

### Database

最终 Schema、表引擎、排序键、分区、Codec、索引粒度，以及选择原因。

### Compression

不同数据模型的真实压缩效果，包括每个原始探测包的实际磁盘占用。

### Performance

探测吞吐量、CPU、内存、Goroutine 数量、写入吞吐量、查询延迟。

### Reliability

断网缓存、补传、去重和数据交付语义。

### Storage Estimation

根据实测数据估算：

- 10 个节点，每节点 50 个目标，每秒探测一次。
- 10 个节点，每节点 100 个目标，每秒探测一次。
- 50 个节点，每节点 100 个目标，每秒探测一次。
- 100 个节点，每节点 100 个目标，每秒探测一次。

分别给出每天、每月、每年、五年的磁盘占用。

区分列数据压缩大小、实际表磁盘占用和数据库运行所需的额外空间。

### Deployment

完整部署与使用方法。

### Known Limitations

明确列出：

- 未完成的功能。
- 尚未验证的场景。
- 已知限制。
- 可靠性边界。
- 性能瓶颈。
- 后续优化建议。

### Git

最终分支、主要 Commit、工作区状态。

禁止虚构 Benchmark、测试结果或已完成的功能。

---

## 25. 最终执行指令

现在开始实际实施该项目。

不要仅输出设计方案、伪代码或 TODO List。

必须实际创建代码、运行测试、启动 ClickHouse、执行数据库实验、实现探测功能、生成 Grafana Dashboard，并持续提交实际修改。

在环境允许的情况下，自主完成所有阶段。

对于明确的架构约束不得擅自修改。对于尚未确定的技术细节，使用官方文档、真实实验和工程判断进行决策，并记录理由。

如果某些测试受到硬件、权限或运行环境限制，应继续完成其他可执行任务，并明确记录受阻部分。

优先保证正确性、可靠性、简洁性和可维护性，然后通过可重复的 Benchmark 优化性能和压缩率。

最终交付一个真正能够部署、长期运行和持续维护的 ClickHouse-native SmokePing 替代项目，而不是一个仅仅能够运行的 Demo。
