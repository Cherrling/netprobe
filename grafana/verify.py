#!/usr/bin/env python3
"""Disposable Grafana integration fixture and backend query checks (stdlib only)."""
import base64
import datetime as dt
import json
import pathlib
import re
import sys
import urllib.request

END = int(dt.datetime(2026, 11, 30, 12, tzinfo=dt.timezone.utc).timestamp() * 1000)


def seed():
    paths = [('hk', 'sg'), ('hk', 'jp'), ('sg', 'hk'), ('sg', 'jp'), ('jp', 'sg')]
    for index, (node, target) in enumerate(paths):
        statuses = ([1]*30 if (node, target)==('sg','jp') else [5,6,7]*10 if node=='jp' else [0,0,0,0,1,0,2,0,3,4]*3)
        sent = [int(s not in (5,6,7)) for s in statuses]
        row = dict(kind=1,run_id='a'*32,record_id=index+1,node=node,target=target,node_name=node.upper(),region="west'edge" if node=='hk' else 'east',provider='fixture',host='::1',protocol='tcp',mode='continuous',port=443,ip_known=1,target_ip='::1',window_start='2026-11-30 11:55:00.000000000',interval_ns=1000000000,sequence=list(range(30)),planned_offset_ns=[i*1000000000 for i in range(30)],send_offset_ns=[i*1000000000 if sent[i] else 0 for i in range(30)],rtt_us=[(0 if i==0 else (index+1)*10000+i*500) if s==0 else 0 for i,s in enumerate(statuses)],status=statuses,sent=sent,schedule_delay_ns=[0]*30)
        if (node,target)==('hk','sg'):
            columns=['sequence','planned_offset_ns','send_offset_ns','rtt_us','status','sent','schedule_delay_ns']
            first={**row,**{key:row[key][:15] for key in columns}}
            second={**row,**{key:row[key][15:] for key in columns},'record_id':1000,'target_ip':'::2'}
            print(json.dumps(first));print(json.dumps(second))
        else:
            print(json.dumps(row))
    row.update(node='old-node',target='old-target',record_id=100,window_start='2024-01-01 00:00:00')
    print(json.dumps(row))
    print(json.dumps(dict(kind=2,run_id='b'*32,record_id=1,node='hk',target='gap-only',mode='continuous',window_start='2026-11-30 11:50:00',gap_planned='2026-11-30 11:50:00',gap_count=40,interval_ns=1000000000)))


def expand(sql, start, selection=None):
    selection = selection or {}
    for name in ['node','target','protocol','region','ip']:
        value = selection.get(name,'__all__')
        sql = sql.replace('${'+name+':sqlstring}', "'"+value.replace("'","''")+"'")
    sql = sql.replace('${__from}',str(start)).replace('${__to}',str(END)).replace('${__interval_ms}','1000')
    if '${' in sql or '{{' in sql:
        raise AssertionError('unexpanded query variable')
    return sql


def verify(url, work):
    work=pathlib.Path(work)
    urllib.request.install_opener(urllib.request.build_opener(urllib.request.ProxyHandler({})))
    auth=base64.b64encode(b'admin:local-admin-only').decode()
    def request(path, body=None):
        data=None if body is None else json.dumps(body).encode()
        req=urllib.request.Request(url+path,data=data,headers={'Authorization':'Basic '+auth,'Content-Type':'application/json'})
        with urllib.request.urlopen(req,timeout=35) as response:
            return json.load(response)
    health=request('/api/datasources/uid/netprobe-clickhouse/health')
    assert health.get('status')=='OK',health
    print('datasource health:',health)
    queries={}
    for file in sorted((work/'grafana/dashboards').glob('*.json')):
        dashboard=json.loads(file.read_text())
        loaded=request('/api/dashboards/uid/'+dashboard['uid'])
        assert loaded['meta']['provisioned'],loaded['meta']
        ids=[p['id'] for p in loaded['dashboard']['panels']]
        assert len(ids)==len(set(ids)),'duplicate panel ids'
        print('provisioned:',dashboard['uid'],'panels=',len(ids))
        for p in dashboard['panels']:
            for q in p.get('targets',[]):
                queries[q['rawSql']]=q
        for v in dashboard['templating']['list']:
            queries[v['query']['query']]={'refId':'A','editorType':'sql','format':1,'rawSql':v['query']['query'],'datasource':{'uid':'netprobe-clickhouse','type':'grafana-clickhouse-datasource'}}
    def columns(entry):
        result={}
        for frame in entry.get('frames',[]):
            for field,values in zip(frame.get('schema',{}).get('fields',[]),frame.get('data',{}).get('values',[])):
                result.setdefault(field['name'],[]).extend(values)
        return result
    count=0
    outputs=[]
    for minutes in [15,60,360,1440,10080,43200,525600]:
        start=END-minutes*60000
        for sql,q in queries.items():
            payload={**q,'rawSql':expand(sql,start),'intervalMs':1000,'maxDataPoints':500}
            result=request('/api/ds/query',{'from':str(start),'to':str(END),'queries':[payload]})
            entry=result['results']['A']
            assert not entry.get('error'),entry
            assert entry.get('frames'),('missing frames',sql)
            data=columns(entry)
            if 'last_planned' in data and 'planned' in data:
                assert sum(data['planned'])==150,data
                assert sum(data['sent_count'])==120,data
                assert sum(data['successful_count'])==54,data
                assert data['mean_ms'].count(None)==2,data
            if 'source' in data and 'destination' in data:
                pairs=set(zip(data['source'],data['destination']))
                assert len(pairs)==5 and ('jp','hk') not in pairs,pairs
                if 'network_loss' in sql or 'countIf(sample.4=1 AND sample.3 IN (1,2))' in sql:
                    values=dict(zip(zip(data['source'],data['destination']),data['value']))
                    assert values[('sg','jp')]==1 and values[('jp','sg')] is None,values
            if 'address' in data:
                assert len(data['address'])==6 and '::2' in data['address'],data
            if 'coverage' in data:
                assert data['coverage'].count('No observations in selected range')==1,data
            if 'upper_ms' in data:
                assert sum(data['count'])==54,data
                assert 0.001 in data['upper_ms'],data
            outputs.append({'minutes':minutes,'sql':payload['rawSql'],'result':entry})
            count+=1
        print('query range minutes=',minutes,'unique queries=',len(queries),'passed')
    # Explicit selections exercise SQL string escaping and selected/empty paths.
    for selection in [{'node':'hk','region':"west'edge"},{'node':'absent'}]:
        for sql,q in queries.items():
            payload={**q,'rawSql':expand(sql,END-3600000,selection),'intervalMs':1000,'maxDataPoints':500}
            entry=request('/api/ds/query',{'from':str(END-3600000),'to':str(END),'queries':[payload]})['results']['A']
            assert not entry.get('error'),entry
            if selection.get('node')=='absent' and not sql.startswith('SELECT DISTINCT'):
                assert all(not values for values in columns(entry).values()),entry
            count+=1
        print('selection passed:',selection)
    # A dashboard guard must reject excess rows, never silently truncate them.
    summary=next(q for sql,q in queries.items() if ' AS mean_ms' in sql and 'last_planned' in sql)
    for label,sql in [('row limit',expand(summary['rawSql'],END-3600000).replace('max_result_rows=20000','max_result_rows=1')),('read-only account','CREATE TABLE netprobe.forbidden (x UInt8) ENGINE=Memory')]:
        payload={**summary,'rawSql':sql,'intervalMs':1000,'maxDataPoints':500}
        try:
            result=request('/api/ds/query',{'from':str(END-3600000),'to':str(END),'queries':[payload]})
        except urllib.error.HTTPError as error:
            result=json.load(error)
        assert result.get('message') or any(r.get('error') for r in result.get('results',{}).values()),(label,result)
        print(label,'correctly rejected')
    (work/'responses.json').write_text(json.dumps(outputs))
    print('Grafana backend queries passed:',count)


if __name__=='__main__':
    if sys.argv[1]=='seed': seed()
    else: verify(sys.argv[1],sys.argv[2])
