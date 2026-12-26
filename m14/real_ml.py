"""Offline CPU models. Private review data stays in the ignored run folder."""
from m14.real_audit import setup,root,out,stamp,resources,safe,quant,db
import asyncio as a,json,sys,time,secrets,os,random
from collections import Counter
from pathlib import Path
from datetime import datetime
setup()
def guard():
    if not safe(resources()): raise RuntimeError('headroom')
async def semantic():
    import httpx
    from accounts.security import HASHER,create_user
    from intelligence.web import app
    from semantic.store import Post,persist_embeddings
    from semantic.embedding import preprocess
    from rag.pipeline import select_context,ContextSettings
    queries=Path('m14/queries.txt').read_text().splitlines()
    assert len(set(queries))==len(queries)==50
    rows=json.loads((root/'private.json').read_text())
    posts=[Post(r['event_id'],preprocess(r['text']),datetime.fromisoformat(r['event_time']),r['source_url']) for r in rows]
    index={p.event_id:i for i,p in enumerate(posts)}
    data=dict(start=stamp(),corpus=Counter(r['source'] for r in rows),tests=[])
    async with app.router.lifespan_context(app),httpx.AsyncClient(transport=httpx.ASGITransport(app=app,client=('127.0.0.1',12345)),base_url='http://127.0.0.1',headers={'x-trendstream':'1'}) as client:
        pool=app.state.analytics.pool
        assert await pool.fetchval('select count(*) from processed_events')==json.loads((out/'audit.json').read_text())['counts']['processed']
        login='test'+secrets.token_hex(6)
        pw=secrets.token_urlsafe(24)
        async with pool.acquire() as c: await create_user(c,login,HASHER.hash(pw))
        (await client.post('/api/auth/login',json=dict(login=login,password=pw))).raise_for_status()
        service=app.state.semantic
        data['profile']=service.model.config
        for i in range(0,len(posts),32):
            guard()
            batch=posts[i:i+32]
            vectors=await service.embedder.encode([p.text for p in batch],local_only=True)
            await persist_embeddings(pool,service.model,batch,vectors)
        data['ready']=stamp()
        settings=ContextSettings()
        selected=[]
        ranks={}
        for clients in (1,10,25):
            codes=Counter()
            durations=Counter()
            used=[]
            async def sample():
                while True:
                    used.append(pool.get_size()-pool.get_idle_size())
                    await a.sleep(.002)
            async def worker(j):
                for i in range(j,50,clients):
                    guard()
                    t=time.perf_counter()
                    try:
                        r=await a.wait_for(client.post('/api/search',json=dict(query=queries[i],top_k=10)),10)
                    except TimeoutError:
                        codes['timeout']+=1
                        continue
                    codes[str(r.status_code)]+=1
                    if r.status_code!=200: continue
                    durations[round((time.perf_counter()-t)*1e6)]+=1
                    if clients==1:
                        matches=r.json()['matches']
                        ranks[i]=[index[x['event_id']] for x in matches]
                        sources,_=select_context(matches,settings)
                        selected.append(len(sources))
            task=a.create_task(sample())
            t=time.perf_counter()
            await a.gather(*(worker(j) for j in range(clients)))
            task.cancel()
            data['tests'].append(dict(label='search',clients=clients,codes=codes,rps=round(50/(time.perf_counter()-t),2),
                    success_us=quant(durations) if durations else [],peak_used=max(used)))
        data.update(end=stamp(),selected=Counter(selected),retrieved=sum(map(len,ranks.values())))
        (root/'ranking.json').write_text(json.dumps(ranks))
        review=root/'relevance.json'
        if not review.exists():
            order=list(range(len(posts)))
            random.Random(26).shuffle(order)
            review.write_text(json.dumps(dict(documents=[dict(index=i,text=posts[i].text) for i in order],
                queries=[dict(query=q,relevant=None) for q in queries]),indent=2))
        (out/'semantic.json').write_text(json.dumps(data,indent=2))
if __name__=='__main__':
    assert resources()['ram']>2300000000
    a.run(semantic())
