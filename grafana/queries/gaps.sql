-- Compact gaps use node/target only: protocol, region and IP are not recorded.
-- Count slots before each half-open range boundary algebraically, without expansion.
WITH source AS
(
    SELECT node, target, mode, toInt128(interval_ns) AS cadence,
        toInt128(gap_count) AS total, toInt128(gap_sequence % greatest(count_per_round, 1)) AS initial,
        toInt128(greatest(count_per_round, 1)) AS per_round,
        toInt128(greatest(packet_interval_ns, 1)) AS packet,
        toInt128(toUnixTimestamp64Nano(gap_planned)) AS first
    FROM {{database}}.events_v1 FINAL
    WHERE kind = 2 AND gap_planned < fromUnixTimestamp64Nano({to_ns:Int64})
), counts AS
(
    SELECT node, target,
        arrayMap(boundary ->
            if(toInt128(boundary) <= first, toInt128(0), if(mode = 'continuous',
                least(total, intDiv(greatest(toInt128(boundary) - first, 0) + cadence - 1, cadence)),
                least(total, greatest(
                    intDiv(greatest(toInt128(boundary) - (first - initial * packet), 0), cadence) * per_round
                    + least(per_round, intDiv(modulo(greatest(toInt128(boundary) - (first - initial * packet), 0), cadence) + packet - 1, packet))
                    - initial, 0)))),
            [{from_ns:Int64}, {to_ns:Int64}]) AS before
    FROM source
)
SELECT node, target, toUInt64(sum(before[2] - before[1])) AS missing_slots
FROM counts
GROUP BY node, target
HAVING missing_slots > 0
ORDER BY node, target
