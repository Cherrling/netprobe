-- Expand only selected window samples; cap buckets using the requested interval.
WITH samples AS
(
    SELECT node, target, protocol, region, ip_known, target_ip,
        arrayJoin(arrayFilter(x -> x.1 >= {from_ns:Int64} AND x.1 < {to_ns:Int64},
            arrayZip(arrayMap(x -> toUnixTimestamp64Nano(window_start) + x, planned_offset_ns),
                     rtt_us, status, sent))) AS sample
    FROM {{database}}.events_v1 FINAL
    WHERE kind = 1
      AND window_start >= fromUnixTimestamp64Nano({from_ns:Int64}) - INTERVAL 1 HOUR
      AND window_start < fromUnixTimestamp64Nano({to_ns:Int64})
)
SELECT fromUnixTimestamp64Milli(intDiv(intDiv(sample.1, 1000000), {bucket_ms:UInt64}) * {bucket_ms:UInt64}) AS time,
    node, target,
    count() AS planned, countIf(sample.4 = 1) AS sent_count,
    countIf(sample.3 = 0) AS successful_count,
    countIf(sample.4 = 1 AND sample.3 IN (1, 2)) / nullIf(sent_count, 0) AS network_loss_ratio,
    countIf(sample.4 = 1 AND sample.3 IN (1, 2, 3)) / nullIf(sent_count, 0) AS service_failure_ratio,
    countIf(sample.3 IN (4, 5)) / planned AS probe_error_ratio,
    sumIf(sample.2, sample.3 = 0) / nullIf(successful_count, 0) / 1000 AS mean_ms,
    if(successful_count = 0, NULL, quantileExactIf(0.50)(sample.2, sample.3 = 0) / 1000) AS p50_ms,
    if(successful_count = 0, NULL, quantileExactIf(0.95)(sample.2, sample.3 = 0) / 1000) AS p95_ms,
    if(successful_count = 0, NULL, quantileExactIf(0.99)(sample.2, sample.3 = 0) / 1000) AS p99_ms
FROM samples
GROUP BY time, node, target
ORDER BY time, node, target
