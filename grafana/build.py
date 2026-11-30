#!/usr/bin/env python3
"""Render committed dashboards from the independently tested SQL building blocks."""
import argparse
import copy
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent
DS = {"type": "grafana-clickhouse-datasource", "uid": "netprobe-clickhouse"}
LIMITS = "\nSETTINGS max_result_rows=20000, result_overflow_mode='throw', max_execution_time=20, max_memory_usage=536870912"
FIELDS = {"node": "node", "target": "target", "protocol": "toString(protocol)", "region": "region", "ip": "if(ip_known=1,toString(target_ip),'unknown')"}


def filters(names):
    return " AND ".join(f"('__all__' IN [${{{name}:sqlstring}}] OR {FIELDS[name]} IN [${{{name}:sqlstring}}])" for name in names)


def render(name):
    sql = (ROOT / "queries" / f"{name}.sql").read_text()
    sql = "\n".join(line for line in sql.splitlines() if not line.startswith("--"))
    sql = sql.replace("{{database}}.", "")
    sql = sql.replace("{from_ns:Int64}", "toInt64(${__from}) * 1000000").replace("{to_ns:Int64}", "toInt64(${__to}) * 1000000")
    sql = sql.replace("{bucket_ms:UInt64}", "toUInt64(greatest(${__interval_ms}, ceil((${__to}-${__from})/500), 1000))")
    kind = 2 if name == "gaps" else 1
    sql = sql.replace(f"WHERE kind = {kind}", f"WHERE kind = {kind} AND {filters(['node','target'] if kind == 2 else list(FIELDS))}")
    return sql.strip()


def query(sql, fmt=1):
    return {"refId": "A", "datasource": DS, "editorType": "sql", "pluginVersion": "4.24.0", "format": fmt, "rawSql": sql + LIMITS}


def panel(title, sql, kind="table", unit="short", description="", width=12, fmt=1):
    return {"title": title, "type": kind, "datasource": DS, "description": description,
            "gridPos": {"h": 9, "w": width, "x": 0, "y": 0}, "targets": [query(sql, fmt)],
            "maxDataPoints": 500, "interval": "1s",
            "fieldConfig": {"defaults": {"unit": unit, "noValue": "No data", "custom": {"spanNulls": False}}, "overrides": []},
            "options": {"showHeader": True} if kind == "table" else {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}}}


def metric_series(title, columns, unit="ms"):
    return panel(title, "SELECT time, concat(node,' → ',target) AS path, " + ", ".join(columns) + " FROM (" + render("timeseries") + ") ORDER BY time, path", "timeseries", unit, fmt=0)


def variables():
    result = []
    for name, expr in FIELDS.items():
        sql = f"SELECT DISTINCT {expr} AS value FROM events_v1 WHERE " + ("kind IN (1,2)" if name in ("node", "target") else "kind=1")
        if name != "node":
            sql += " AND " + filters(["node"])
        if name not in ("node", "target"):
            sql += " AND " + filters(["target"])
        sql += " ORDER BY value SETTINGS max_result_rows=10000, result_overflow_mode='throw', max_execution_time=20"
        result.append({"name": name, "label": "Actual IP" if name == "ip" else name.title(), "type": "query", "datasource": DS,
                       "query": {"query": sql, "refId": "variable-"+name}, "definition": sql, "refresh": 1, "sort": 1,
                       "multi": True, "includeAll": True, "allValue": "'__all__'", "current": {"text": "All", "value": "$__all"}, "options": []})
    return result


def dashboard(uid, title, panels, note):
    text = {"type": "text", "title": "Reading this dashboard", "options": {"mode": "markdown", "content": note}, "gridPos": {"x": 0, "y": 0, "w": 24, "h": 3}}
    all_panels = [text] + copy.deepcopy(panels)
    y, x, height = 3, 0, 0
    for i, p in enumerate(all_panels):
        p["id"] = i+1
        if i == 0:
            continue
        w = p["gridPos"]["w"]
        if x+w > 24:
            y += height
            x, height = 0, 0
        p["gridPos"].update(x=x, y=y)
        x += w
        height = max(height, p["gridPos"]["h"])
    return {"uid": uid, "title": title, "schemaVersion": 39, "version": 1, "timezone": "utc", "editable": True,
            "tags": ["netprobe"], "refresh": "30s", "time": {"from": "now-1h", "to": "now"},
            "timepicker": {"refresh_intervals": ["30s", "1m", "5m", "15m"]}, "templating": {"list": variables()},
            "annotations": {"list": []}, "panels": all_panels,
            "links": [{"type": "dashboards", "tags": ["netprobe"], "includeVars": True, "keepTime": True, "asDropdown": True, "title": "Netprobe dashboards"}]}


summary = render("summary")
gaps = panel("Recorded missing slots · node / target", render("gaps"), description="Compact scheduler gaps; node/target filters only. Protocol, region and IP are not recorded on these events. No row does not prove complete coverage.", width=24)
summary_columns = "node,target,actual_ip,mean_ms,p50_ms,p95_ms,p99_ms,network_loss_ratio,service_failure_ratio,probe_error_ratio,planned,sent_count,successful_count,network_failures,service_failures,probe_errors,not_sent,cancelled,min_ms,max_ms,rtt_stddev_ms,last_planned,protocol,region"
summary_panel = panel("Observed paths · weighted statistics", "SELECT " + summary_columns + " FROM (" + summary + ")", description="Raw successful RTT quantiles; loss divides network failures by sent samples. NULL means no valid denominator. last_planned is probe activity, not database arrival.", width=24)
summary_panel["fieldConfig"]["defaults"]["custom"] = {"minWidth": 80, "width": 110}
for field in ["network_loss_ratio", "service_failure_ratio", "probe_error_ratio"]:
    summary_panel["fieldConfig"]["overrides"].append({"matcher": {"id": "byName", "options": field}, "properties": [{"id": "unit", "value": "percentunit"}]})
for field in ["mean_ms", "p50_ms", "p95_ms", "p99_ms", "min_ms", "max_ms", "rtt_stddev_ms"]:
    summary_panel["fieldConfig"]["overrides"].append({"matcher": {"id": "byName", "options": field}, "properties": [{"id": "unit", "value": "ms"}]})

# Last observation is selected by planned timestamp, with a deterministic status-code tie-break.
samples_cte = render("timeseries").split("\nSELECT fromUnixTimestamp64Milli", 1)[0]
activity_cte = samples_cte.replace("x.1 >= toInt64(${__from}) * 1000000 AND ", "").replace("      AND window_start >= fromUnixTimestamp64Nano(toInt64(${__from}) * 1000000) - INTERVAL 1 HOUR\n", "")
latest = panel("Latest retained activity and status", activity_cte + "\nSELECT node,target,argMax(sample.3,tuple(sample.1,sample.3)) AS status,fromUnixTimestamp64Nano(max(sample.1)) AS last_planned,if(max(sample.1)<toInt64(${__from})*1000000,'No observations in selected range','Observed') AS coverage FROM samples GROUP BY node,target ORDER BY node,target", description="Includes older retained paths before the selected end time. At identical planned timestamps, the higher status code wins the tie; no arrival-order inference. Historical lookup is subject to query resource limits.", width=24)
latest["fieldConfig"]["overrides"] = [{"matcher": {"id": "byName", "options": "status"}, "properties": [{"id": "mappings", "value": [{"type": "value", "options": {str(i): {"text": v} for i,v in enumerate(["OK","TIMEOUT","UNREACHABLE","REFUSED","LOCAL_ERROR","DNS_ERROR","NOT_SENT","CANCELLED"])}}]}]}]

note = "Statistics use **planned UTC time** and logical deduplication. No data is not zero RTT or zero loss. Valid zero RTT is retained; failed RTT values are excluded. Only observed paths appear; this database has no configured-target inventory. Queries fail visibly above resource/row limits—narrow the selection."
overview = dashboard("netprobe-overview", "Netprobe · Overview", [summary_panel, latest, gaps], note)

# A bounded logarithmic histogram: zero has its own bucket; UInt32 microseconds
# require at most 33 positive buckets. Return precomputed counts, not RTT averages.
heat_sql = samples_cte + "\nSELECT fromUnixTimestamp64Milli(intDiv(intDiv(sample.1,1000000),toUInt64(greatest(${__interval_ms},ceil((${__to}-${__from})/500),1000))) * toUInt64(greatest(${__interval_ms},ceil((${__to}-${__from})/500),1000))) AS time, if(sample.2=0,0.001,pow(2,floor(log2(greatest(sample.2,1)))+1)/1000) AS upper_ms,count() AS count FROM samples WHERE sample.3=0 GROUP BY time,upper_ms ORDER BY time,upper_ms"
heat = panel("Successful RTT distribution", heat_sql, "heatmap", "ms", "Logarithmic RTT buckets aggregated across the selected paths. Zero occupies [0, 0.001 ms); positive buckets use powers of two microseconds. Labels are exclusive upper bounds in ms. Failures do not contribute.", width=24)
heat["fieldConfig"]["defaults"]["unit"] = "short"
heat["transformations"] = [{"id": "groupingToMatrix", "options": {"columnField": "upper_ms", "rowField": "time", "valueField": "count", "emptyValue": "null"}}]
heat["options"] = {"calculate": False, "cellGap": 1, "color": {"mode": "scheme", "scheme": "Oranges", "steps": 64}, "yAxis": {"unit": "ms"}, "legend": {"show": True}, "tooltip": {"show": True}}
ip_sql = samples_cte + ", observations AS (SELECT node,target,sample.1 AS ns,if(ip_known=1,toString(target_ip),'unknown') AS address,row_number() OVER (PARTITION BY node,target ORDER BY sample.1,address) AS ordinal,lagInFrame(address,1,address) OVER (PARTITION BY node,target ORDER BY sample.1,address ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS previous FROM samples) SELECT fromUnixTimestamp64Nano(ns) AS time,node,target,address FROM observations WHERE ordinal=1 OR address!=previous ORDER BY time,node,target"
ip_panel = panel("Actual IP transitions · planned-time order", ip_sql, description="First observation and each address change within the selected range. Wall-clock resets can reorder observations; this is not monotonic process order.", width=24)
detail = dashboard("netprobe-latency", "Netprobe · Latency detail", [metric_series("Raw RTT quantiles", ["mean_ms","p50_ms","p95_ms","p99_ms"]), metric_series("Network and service failure ratios", ["network_loss_ratio","service_failure_ratio","probe_error_ratio"], "percentunit"), heat, summary_panel, ip_panel], note + " Population RTT standard deviation is shown per selected group in the table; it is not successive-packet IPDV.")
distribution = dashboard("netprobe-distribution", "Netprobe · SmokePing-style distribution", [metric_series("Median and tail RTT", ["p50_ms","p95_ms","p99_ms"]), metric_series("Network loss ratio", ["network_loss_ratio"], "percentunit"), heat], note + " The heatmap pools selected paths. Select one path to interpret its distribution; no mean-of-quantiles is used.")

# Aggregate again from raw samples, never from per-IP summary percentages.
matrix_cte = samples_cte
matrices = []
for title, expression, unit in [
    ("Mean RTT", "sumIf(sample.2,sample.3=0)/nullIf(countIf(sample.3=0),0)/1000", "ms"),
    ("P50 RTT", "if(countIf(sample.3=0)=0,NULL,quantileExactIf(0.5)(sample.2,sample.3=0)/1000)", "ms"),
    ("P95 RTT", "if(countIf(sample.3=0)=0,NULL,quantileExactIf(0.95)(sample.2,sample.3=0)/1000)", "ms"),
    ("Network loss", "countIf(sample.4=1 AND sample.3 IN (1,2))/nullIf(countIf(sample.4=1),0)", "percentunit")]:
    sql = matrix_cte + "\nSELECT node AS source,target AS destination," + expression + " AS value FROM samples GROUP BY source,destination ORDER BY source,destination"
    p = panel(title + " · source → destination", sql, unit=unit)
    p["fieldConfig"]["defaults"]["custom"] = {"minWidth": 70, "width": 100}
    p["transformations"] = [{"id": "groupingToMatrix", "options": {"columnField": "destination", "rowField": "source", "valueField": "value", "emptyValue": "null"}}]
    matrices.append(p)
matrix = dashboard("netprobe-matrix", "Netprobe · Directed network matrix", matrices, note + " **Rows are source nodes; columns are target IDs.** A→B does not imply B→A. Use target IDs corresponding to peer nodes for an inter-node matrix. Missing cells stay empty.")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="fail if committed dashboards differ from their sources")
    args = parser.parse_args()
    for value in [overview, detail, distribution, matrix]:
        path = ROOT / "dashboards" / (value["uid"] + ".json")
        rendered = json.dumps(value, indent=2, ensure_ascii=False) + "\n"
        if args.check:
            if not path.exists() or path.read_text() != rendered:
                raise SystemExit(f"outdated generated dashboard: {path.name}; run python3 grafana/build.py")
        else:
            path.write_text(rendered)
