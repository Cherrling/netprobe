CREATE TABLE IF NOT EXISTS {{database}}.events_v1
(
    kind UInt8,
    run_id FixedString(32),
    record_id UInt64 CODEC(Delta, ZSTD(1)),
    fragment UInt32 CODEC(ZSTD(1)),
    node LowCardinality(String),
    node_name LowCardinality(String),
    region LowCardinality(String),
    provider LowCardinality(String),
    target LowCardinality(String),
    host LowCardinality(String),
    protocol Enum8('none'=0, 'icmp'=1, 'tcp'=2),
    mode Enum8('none'=0, 'continuous'=1, 'burst'=2),
    port UInt16,
    ip_known UInt8,
    target_ip IPv6,
    epoch UInt64 CODEC(ZSTD(1)),
    window_start DateTime64(9, 'UTC') CODEC(DoubleDelta, ZSTD(1)),
    interval_ns UInt64 CODEC(ZSTD(1)),
    sequence Array(UInt64) CODEC(ZSTD(1)),
    planned_offset_ns Array(Int64) CODEC(ZSTD(1)),
    send_offset_ns Array(Int64) CODEC(ZSTD(1)),
    rtt_us Array(UInt32) CODEC(ZSTD(1)),
    status Array(UInt8) CODEC(ZSTD(1)),
    sent Array(UInt8) CODEC(ZSTD(1)),
    schedule_delay_ns Array(UInt64) CODEC(ZSTD(1)),
    gap_sequence UInt64 CODEC(ZSTD(1)),
    gap_count UInt64 CODEC(ZSTD(1)),
    gap_planned DateTime64(9, 'UTC') CODEC(DoubleDelta, ZSTD(1)),
    packet_interval_ns UInt64 CODEC(ZSTD(1)),
    count_per_round UInt16 CODEC(ZSTD(1)),
    clock_previous DateTime64(9, 'UTC') CODEC(DoubleDelta, ZSTD(1)),
    clock_current DateTime64(9, 'UTC') CODEC(DoubleDelta, ZSTD(1)),
    CONSTRAINT known_kind CHECK kind BETWEEN 1 AND 3,
    CONSTRAINT matching_arrays CHECK
        length(sequence) = length(planned_offset_ns)
        AND length(sequence) = length(send_offset_ns)
        AND length(sequence) = length(rtt_us)
        AND length(sequence) = length(status)
        AND length(sequence) = length(sent)
        AND length(sequence) = length(schedule_delay_ns)
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(window_start)
ORDER BY (node, target, window_start, run_id, record_id, fragment)
SETTINGS index_granularity = 8192, non_replicated_deduplication_window = 1000
