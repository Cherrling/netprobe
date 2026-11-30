#!/usr/bin/env python3
"""Compare fixed input across real ClickHouse tables; standard library only.

Uses an isolated, newly created database. Never drops existing databases.
HTTP is used only by this experimental harness, not the production writer.
"""
import argparse
import base64
import hashlib
import json
import os
import pathlib
import platform
import statistics
import time
import urllib.error
import urllib.request


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('input', type=pathlib.Path)
    p.add_argument('--url', default='http://127.0.0.1:18123/')
    p.add_argument('--database', default='bench_' + str(time.time_ns()))
    p.add_argument('--out', type=pathlib.Path, required=True)
    p.add_argument('--repeats', type=int, default=7)
    p.add_argument('--batch-size', type=int, default=1000)
    a = p.parse_args()
    if not a.database.replace('_', '').isalnum() or not a.database.startswith('bench_'):
        p.error('database must be an alphanumeric bench_ name')
    if a.repeats < 1 or a.batch_size < 1:
        p.error('repeats and batch-size must be positive')
    a.out.mkdir(parents=True, exist_ok=False)
    auth = base64.b64encode((os.environ.get('CH_USER', 'bench') + ':' + os.environ.get('CH_PASSWORD', '')).encode()).decode()
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def query(sql, data=b''):
        req = urllib.request.Request(a.url, data=sql.encode() + b'\n' + data,
                                     headers={'Authorization': 'Basic ' + auth})
        try:
            with opener.open(req, timeout=120) as r:
                return r.read().decode()
        except urllib.error.HTTPError as e:
            raise RuntimeError(e.read().decode()) from e

    def rows(sql):
        return [json.loads(line) for line in query(sql + ' FORMAT JSONEachRow').splitlines()]

    data = [json.loads(line) for line in a.input.open()]
    if not data:
        p.error('input is empty')
    samples = sum(len(w['status']) for w in data)
    reference = [sum(s == 0 for w in data for s in w['status']),
                 sum(r for w in data for r,s in zip(w['rtt_us'], w['status']) if s == 0)]
    meta = {'version': query('SELECT version()').strip(), 'platform': platform.platform(),
            'input_sha256': hashlib.sha256(a.input.read_bytes()).hexdigest(),
            'windows': len(data), 'samples': samples, 'database': a.database,
            'batch_size_windows': a.batch_size, 'query_repeats': a.repeats,
            'reference_ok_count_rtt_sum': reference}
    (a.out/'environment.json').write_text(json.dumps(meta, indent=2))
    query('CREATE DATABASE ' + a.database)
    # Full offsets use UInt32 max as an explicit not-sent sentinel.
    cases = [
        ('A1', 'row', 'LZ4', 'LZ4'), ('A2','row','ZSTD(1)','ZSTD(1)'),
        ('A3','row','T64, ZSTD(1)','DoubleDelta, ZSTD(1)'),
        ('B1','array','LZ4','LZ4'), ('B2','array','ZSTD(1)','ZSTD(1)'),
        ('B3','array','ZSTD(3)','ZSTD(3)'), ('B4','array','ZSTD(6)','ZSTD(6)'),
        ('B5','array','T64, ZSTD(1)','DoubleDelta, ZSTD(1)'),
        ('C1','nullable','ZSTD(1)','ZSTD(1)'),
        ('D1','offset','ZSTD(1)','DoubleDelta, ZSTD(1)'),
        ('D2','planned','ZSTD(1)','DoubleDelta, ZSTD(1)'),
        ('D3','sparse','ZSTD(1)','DoubleDelta, ZSTD(1)'),
        ('D_delta','offset','Delta, ZSTD(1)','Delta, ZSTD(1)')]
    # C2 equals B2; keep the alias explicit rather than double-counting evidence.
    layouts = [('node_target', 'node,target,protocol,timestamp',8192,'toYYYYMM(timestamp)')]
    layouts += [('target_node','target,node,protocol,timestamp',8192,'toYYYYMM(timestamp)'),
                ('time_node','timestamp,node,target,protocol',8192,'toYYYYMM(timestamp)')]
    layouts += [('granule_'+str(g),'node,target,protocol,timestamp',g,'toYYYYMM(timestamp)') for g in (1024,2048,4096)]
    layouts += [('unpartitioned','node,target,protocol,timestamp',8192,''),
                ('daily','node,target,protocol,timestamp',8192,'toDate(timestamp)')]

    def transform(w, model):
        common = {k:w[k] for k in ('timestamp','node','target','protocol','target_ip')}
        if model == 'row':
            # Timestamp is planned; offset preserves actual send information.
            from datetime import datetime, timedelta
            start = datetime.fromisoformat(w['timestamp'])
            return [dict(common, timestamp=(start+timedelta(microseconds=i*w['interval_us'])).isoformat(' '),
                         rtt_us=r,status=s,send_offset_us=o)
                    for i,(r,s,o) in enumerate(zip(w['rtt_us'],w['status'],w['send_offset_us']))]
        out = dict(common, rtt_us=w['rtt_us'], status=w['status'])
        if model == 'nullable':
            out['rtt_us'] = [r if s == 0 else None for r,s in zip(w['rtt_us'],w['status'])]
        if model == 'offset':
            out['send_offset_us'] = w['send_offset_us']
        if model in ('planned','sparse'):
            out['interval_us'] = w['interval_us']
        if model == 'sparse':
            changed = [(i,o) for i,o in enumerate(w['send_offset_us']) if o != i*w['interval_us']]
            out['deviation_index'] = [i for i,o in changed]
            out['actual_offset_us'] = [o for i,o in changed]
        return [out]

    def snapshot(table):
        return rows(f"SELECT part_type,count() parts,sum(rows) rows,sum(data_uncompressed_bytes) uncompressed_bytes,"
                    f"sum(data_compressed_bytes) compressed_bytes,sum(bytes_on_disk) disk_bytes,"
                    f"sum(marks_bytes) marks_bytes FROM system.parts WHERE active AND database='{a.database}' "
                    f"AND table='{table}' GROUP BY part_type")

    results=[]
    for name,model,codec,timecodec in cases:
        for layout,order,granularity,partition in (layouts if name=='D1' else layouts[:1]):
            table=name+'_'+layout
            qualified=a.database+'.'+table
            fields=[f"timestamp DateTime64(6,'UTC') CODEC({timecodec})",'node LowCardinality(String)',
                    'target LowCardinality(String)',"protocol Enum8('icmp'=1,'tcp'=2)",'target_ip IPv6']
            fields += [f"rtt_us {'UInt32' if model=='row' else 'Array(Nullable(UInt32))' if model=='nullable' else 'Array(UInt32)'} CODEC({codec})",
                       f"status {'UInt8' if model=='row' else 'Array(UInt8)'} CODEC(ZSTD(1))"]
            if model in ('row','offset'):
                fields += [f"send_offset_us {'UInt32' if model=='row' else 'Array(UInt32)'} CODEC(ZSTD(1))"]
            if model in ('planned','sparse'):
                fields += ['interval_us UInt64 CODEC(ZSTD(1))']
            if model == 'sparse':
                fields += ['deviation_index Array(UInt16) CODEC(ZSTD(1))','actual_offset_us Array(UInt32) CODEC(ZSTD(1))']
            ddl = f"CREATE TABLE {qualified} ({','.join(fields)}) ENGINE=MergeTree "
            if partition:
                ddl += f'PARTITION BY {partition} '
            ddl += f'ORDER BY ({order}) SETTINGS index_granularity={granularity}'
            (a.out/(table+'.sql')).write_text(ddl+';\n')
            result={'table':table,'model':model,'codec':codec,'layout':layout}
            try:
                query(ddl)
                latencies=[]
                started=time.monotonic()
                for i in range(0,len(data),a.batch_size):
                    body=b'\n'.join(json.dumps(r,separators=(',',':')).encode() for w in data[i:i+a.batch_size] for r in transform(w,model))
                    t=time.monotonic()
                    query(f'INSERT INTO {qualified} FORMAT JSONEachRow',body)
                    latencies.append((time.monotonic()-t)*1000)
                elapsed=time.monotonic()-started
                result.update(insert_seconds=elapsed,samples_per_second=samples/elapsed,
                              insert_ms=latencies,continuous=snapshot(table))
                if model=='row':
                    aggregate='countIf(status=0) ok, sumIf(rtt_us,status=0) rtt_sum'
                else:
                    aggregate='sum(arrayCount(s -> s=0,status)) ok, sum(arraySum(arrayMap((r,s) -> if(s=0,ifNull(r,0),0),rtt_us,status))) rtt_sum'
                correctness=rows(f'SELECT {aggregate} FROM {qualified}')[0]
                if [int(correctness['ok']),int(correctness['rtt_sum'])]!=reference:
                    raise RuntimeError('reference aggregate mismatch: '+str(correctness))
                result['reference_match']=True
                query_cases={'single':"node='n000' AND target='t0000'",'target':"target='t0000'",'node':"node='n000'",'all':'1'}
                result['queries']={}
                for kind,where in query_cases.items():
                    times=[]
                    for _ in range(a.repeats):
                        t=time.monotonic()
                        query(f'SELECT {aggregate} FROM {qualified} WHERE {where}')
                        times.append((time.monotonic()-t)*1000)
                    ordered=sorted(times)
                    result['queries'][kind]={'ms':times,'p50':statistics.median(times),
                        'p95':ordered[min(len(times)-1,int(len(times)*.95))],
                        'p99':ordered[min(len(times)-1,int(len(times)*.99))]}
                # Observe natural merges before a separately labelled controlled final merge.
                time.sleep(1)
                result['settled']=snapshot(table)
                query('OPTIMIZE TABLE '+qualified+' FINAL')
                result['final']=snapshot(table)
                result['final_bytes_per_sample']=sum(int(r['disk_bytes']) for r in result['final'])/samples
            except RuntimeError as e:
                result['error']=str(e)
            results.append(result)
            (a.out/'results.json').write_text(json.dumps(results,indent=2))
            print(table, 'ERROR '+result['error'][:150] if 'error' in result else f"{result['final_bytes_per_sample']:.3f} final B/sample",flush=True)
    query('SYSTEM FLUSH LOGS')
    for system_table in ('query_log','part_log'):
        try:
            logs=rows(f"SELECT * FROM system.{system_table} WHERE {'current_database' if system_table=='query_log' else 'database'}='{a.database}'" if system_table=='part_log' else f"SELECT * FROM system.query_log WHERE position(query,'{a.database}')>0")
            (a.out/(system_table+'.json')).write_text(json.dumps(logs,indent=2))
        except RuntimeError as e:
            (a.out/(system_table+'.error.txt')).write_text(str(e))
    if any('error' in result for result in results):
        raise SystemExit('Some variants failed; inspect results.json for exact errors')

if __name__=='__main__':
    main()
