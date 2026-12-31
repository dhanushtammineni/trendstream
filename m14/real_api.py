"""Authenticated ASGI workload, dedicated evaluation DB only."""
from m14.real_audit import setup,root,out,stamp,resources,safe,quant,pq
import asyncio as a, json, os, secrets, time, sys, httpx
from collections import Counter
setup()
os.environ.update(RESEARCH_ENABLED='true',RESEARCH_PROVIDER='false')
from accounts.security import create_user,HASHER
from intelligence.web import app
from intelligence.matching import Post
from intelligence.store import BatchWriter
from dashboard.live import CACHE

async def run(account=None):
    audit=json.loads((out/'audit.json').read_text())
    transport=httpx.ASGITransport(app=app,client=('127.0.0.1',12345))
    async with app.router.lifespan_context(app),httpx.AsyncClient(transport=transport,base_url='http://127.0.0.1',
            headers={'x-trendstream':'1'}) as client:
        pool=app.state.analytics.pool
        assert await pool.fetchval('select count(*) from processed_events')==audit['counts']['processed']
        if account is None:
            login='test'+secrets.token_hex(6)
            pw=secrets.token_urlsafe(24)
            async with pool.acquire() as c:
                await create_user(c,login,HASHER.hash(pw))
        else:
            login,pw,proj,watch=account
        async def post(path,**data):
            r=await client.post('/api/'+path,json=data)
            r.raise_for_status()
            return r.json()
        await post('auth/login',login=login,password=pw)
        data=dict(start=stamp(),filters={},tests=[])
        for s,n in audit['unique'].items():
            r=await client.get('/api/snapshot?minutes=1440&source='+s)
            r.raise_for_status()
            data['filters'][s]=r.json()['total_posts']
        assert data['filters']==audit['unique']
        if account is None:
            proj=(await post('intelligence/projects',name='Pilot'))['id']
            terms='ai code python data software'.split()
            watch=await post(f'intelligence/projects/{proj}/watchlists',name='Technology',
                entities=[dict(key=w,name=w,rules=[dict(phrase=w)]) for w in terms])
        terms='ai code python data software'.split()
        data['effective']=str(watch['effective_at'])
        writer=BatchWriter()
        accepted=0
        async with pool.acquire() as c:
            for file in sorted((root/'raw').rglob('*.parquet')):
                for batch in pq.ParquetFile(file).iter_batches(batch_size=500):
                    assert safe(resources())
                    posts=[Post(r['source'],r['event_id'],r['event_time'],r['did'],r['source_url'],r['text'],tuple(r['hashtags'])) for r in batch.to_pylist()]
                    accepted+=(await writer.write(c,posts,revision_id=watch['revision_id']))[0]
        data['attributions']=accepted
        data['effective_matches']=await pool.fetchval('select count(*) from bi_matches m join bi_revisions r on r.id=m.revision_id where r.id=$1 and m.occurred_at>=r.effective_at',watch['revision_id'])
        question=dict(question='How many mentions were observed?',project_id=proj,watchlist_id=watch['id'],
            entities=terms,start=audit['lo'],end=audit['finish'])
        report=await post('research',**question)
        data['report']=dict(status=report['status'],findings=len(report['findings']),
            uncited=sum(f['citation'] not in {e['id'] for e in report['evidence']} for f in report['findings']),
            statistics=[{k:v for k,v in e['values'].items() if isinstance(v,(int,float))} for e in report['evidence']])
        paths={'snapshot':'snapshot?minutes=1440','activity':'intelligence/activity','workspace':'workspaces',
               'reports':'reports','research':'research','history':'intelligence/history'}
        def hits(key): return int(CACHE.labels(key)._value.get())
        for label,path in paths.items():
            async def request(i):
                url='/api/'+path
                if label=='history': return await client.get(url,params=dict(start=audit['lo'],end=audit['hi'],grain='hour'))
                if label=='research': return await client.post(url,json=question)
                return await client.get(url)
            warm=await request(0)
            warm.raise_for_status()
            if label=='history': data['history_events']=sum(x['n'] for x in warm.json()['rows'] if x['metric']=='events')
            for clients in (1,10,25):
                assert safe(resources())
                durations=Counter()
                codes=Counter()
                used=[]
                async def sample():
                    while True:
                        used.append(pool.get_size()-pool.get_idle_size())
                        await a.sleep(.002)
                async def worker(j):
                    for i in range(j,50,clients):
                        t=time.perf_counter()
                        try:
                            r=await a.wait_for(request(i),10)
                            codes[str(r.status_code)]+=1
                            if r.status_code==200: durations[round((time.perf_counter()-t)*1e6)]+=1
                        except TimeoutError: codes['timeout']+=1
                h,m=hits('hit'),hits('miss')
                task=a.create_task(sample())
                t=time.perf_counter()
                await a.gather(*(worker(j) for j in range(clients)))
                elapsed=time.perf_counter()-t
                task.cancel()
                data['tests'].append(dict(label=label,clients=clients,codes=codes,rps=round(50/elapsed,2),
                    success_us=quant(durations) if durations else [],peak_used=max(used),hits=hits('hit')-h,misses=hits('miss')-m))
                data['end']=stamp()
                (out/'api.json').write_text(json.dumps(data,indent=2))
if __name__=='__main__': a.run(run())
