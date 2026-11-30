-- Half-open planned-time range. FINAL runs before array filtering/aggregation.
-- Parameters are native ClickHouse query parameters; dashboard rendering is separate.
WITH windows AS
(
    SELECT node, target, protocol, region, ip_known, target_ip,
        arrayFilter(x -> x.1 >= {from_ns:Int64} AND x.1 < {to_ns:Int64},
            arrayZip(arrayMap(x -> toUnixTimestamp64Nano(window_start) + x, planned_offset_ns),
                     rtt_us, status, sent)) AS samples,
        arrayMap(x -> x.2, arrayFilter(x -> x.3 = 0, samples)) AS successful
    FROM {{database}}.events_v1 FINAL
    WHERE kind = 1
      AND window_start >= fromUnixTimestamp64Nano({from_ns:Int64}) - INTERVAL 1 HOUR
      AND window_start < fromUnixTimestamp64Nano({to_ns:Int64})
)
SELECT node, target, toString(protocol) AS protocol, region,
    if(ip_known = 1, toString(target_ip), 'unknown') AS actual_ip,
    sum(length(samples)) AS planned,
    sum(arrayCount(x -> x.4 = 1, samples)) AS sent_count,
    sum(length(successful)) AS successful_count,
    sum(arrayCount(x -> x.4 = 1 AND x.3 IN (1, 2), samples)) AS network_failures,
    sum(arrayCount(x -> x.4 = 1 AND x.3 IN (1, 2, 3), samples)) AS service_failures,
    sum(arrayCount(x -> x.3 IN (4, 5), samples)) AS probe_errors,
    sum(arrayCount(x -> x.3 = 6, samples)) AS not_sent,
    sum(arrayCount(x -> x.3 = 7, samples)) AS cancelled,
    network_failures / nullIf(sent_count, 0) AS network_loss_ratio,
    service_failures / nullIf(sent_count, 0) AS service_failure_ratio,
    probe_errors / nullIf(planned, 0) AS probe_error_ratio,
    sum(arraySum(successful)) / nullIf(successful_count, 0) / 1000 AS mean_ms,
    if(successful_count = 0, NULL, quantileExactArray(0.50)(successful) / 1000) AS p50_ms,
    if(successful_count = 0, NULL, quantileExactArray(0.95)(successful) / 1000) AS p95_ms,
    if(successful_count = 0, NULL, quantileExactArray(0.99)(successful) / 1000) AS p99_ms,
    if(successful_count = 0, NULL, minArray(successful) / 1000) AS min_ms,
    if(successful_count = 0, NULL, maxArray(successful) / 1000) AS max_ms,
    if(successful_count = 0, NULL, stddevPopArray(successful) / 1000) AS rtt_stddev_ms,
    fromUnixTimestamp64Nano(maxArray(arrayMap(x -> x.1, samples))) AS last_planned
FROM windows
WHERE notEmpty(samples)
GROUP BY node, target, protocol, region, ip_known, target_ip
ORDER BY node, target, protocol, region, actual_ip
