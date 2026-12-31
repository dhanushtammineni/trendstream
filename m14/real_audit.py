"""Post-run audit. Only use the dedicated evaluation database."""
from m14.real import root,db,safe,resources,stamp
import asyncio,asyncpg,json,os,random,re,sys
from collections import Counter,defaultdict
from datetime import datetime,UTC,timedelta
from urllib.parse import quote
from pathlib import Path
from processor.database import process_batch
from intelligence.matching import Matcher
from intelligence.config import normalize
from processor.retention import cycle, finalize
from intelligence import migrate
import pyarrow.parquet as pq

out=Path('m14/results')/root.name
def setup():
    assert root.name.isalnum() and (root/'result.json').exists() and safe(resources())
    os.environ.update(DATABASE_URL='postgresql://trendstream:'+quote(db()['password'],safe='')+'@127.0.0.1:15433/trendstream',
      REDIS_URL='redis://127.0.0.1:16379/0',RAG_LLM_BASE_URL='',RAG_LLM_MODEL='',HF_HUB_OFFLINE='1',
      TRANSFORMERS_OFFLINE='1',EMBEDDING_CACHE_PATH=str(Path('data/ml-cache/hub').resolve()),RAW_HOURS='24')
def quant(hist):
    h=sorted((int(k),v) for k,v in hist.items())
    n=sum(hist.values())
    import itertools,math
    return [n]+[next(k for (k,v),s in zip(h,itertools.accumulate(v for k,v in h)) if s>=math.ceil(n*q)) for q in (.5,.95,.99)]
async def audit():
    setup()
    out.mkdir(exist_ok=True)
    result=json.loads((root/'result.json').read_text())
    trace=list(map(json.loads,(root/'trace.jsonl').read_text().splitlines()))
    summary=dict(start=datetime.fromtimestamp(result['start'],UTC),finish=datetime.fromtimestamp(result['finish'],UTC),
        reason=result['reason'],tasks=result['tasks'],counts=result['counts'],metrics=trace[-1]['metrics'],
        latency={k:quant(v) for k,v in result['lat'].items()},pg_growth=trace[-1]['pg']-trace[0]['pg'])
    cpu=[]
    with (out/'samples.csv').open('w') as f:
        print('utc,end,processor_lag,archive_lag,free_ram,c_free,k_free,pg_bytes,cpu_percent',file=f)
        for x,y in zip(trace,trace[1:]):
            i,k,u=[b-a for a,b in zip(x['cpu'],y['cpu'])]
            if k+u: cpu.append(100*(1-i/(k+u)))
            print(y['utc'],y['end'],*y['lag'].values(),y['ram'],y['c'],y['k'],y['pg'],round(cpu[-1],2),sep=',',file=f)
    summary.update(min_free={k:min(x[k] for x in trace) for k in ['ram','c','k']},ram_total=trace[0]['total'],
          peak_lag={k:max(y['lag'][k] for y in trace) for k in trace[0]['lag']},final_lag=trace[-1]['lag'],
          cpu_mean=sum(cpu)/len(cpu),cpu_peak=max(cpu),end_offset=trace[-1]['end'])
    files=sorted((root/'raw').rglob('*.parquet'))
    summary.update(parquet=sum(x.stat().st_size for x in files),files=len(files))
    seen=set()
    offsets=set()
    rows=Counter()
    unique=Counter()
    window=Counter()
    bins=Counter()
    pool=await asyncpg.create_pool(**db(),min_size=1,max_size=3)
    assert await pool.fetchval('select count(*) from processed_events')==result['counts']['processed']
    await migrate.main()
    words='ai code python data software'.split()
    matcher=Matcher([dict(entity_key=w,phrase=w,rule_index=n,required=[],excluded=[]) for n,w in enumerate(words)])
    watch=Counter()
    rng=random.Random(26)
    candidates=defaultdict(list)
    eligible=Counter()
    replay=[]
    for path in files:
        assert safe(resources())
        for batch in pq.ParquetFile(path).iter_batches(batch_size=500):
            for r in batch.to_pylist():
                s=r['source']
                rows[s]+=1
                offsets.add(r['kafka_offset'])
                bins[r['ingested_us']//1000000]+=1
                key=r['event_id']
                if key in seen: continue
                seen.add(key)
                unique[s]+=1
                if summary['start']<=r['event_time']<summary['finish']: window[s]+=1
                if len(replay)<500:
                    replay.append(dict(event_id=key,did=r['did'],window_start=r['event_time'].replace(second=0,microsecond=0),
                        hashtags=r['hashtags'],languages=r['languages']))
                text=r['text']
                hits=matcher.match(text)
                tokens=set(re.findall(r'\w+',normalize(text)))
                watch['matches']+=len(hits)
                watch['matched_posts']+=bool(hits)
                watch['disagreements']+=set(hits)!={(w,n,'literal') for n,w in enumerate(words) if w in tokens}
                if len(text.strip())>=30 and (s!='bluesky' or r['languages']==['en']):
                    eligible[s]+=1
                    a=candidates[s]
                    j=rng.randrange(eligible[s])
                    if len(a)<200: a.append(r)
                    elif j<200: a[j]=r
    private=[r for s in sorted(candidates) for r in candidates[s]]
    (root/'private.json').write_text(json.dumps(private,default=str))
    blind=[dict(index=i,text=r['text'],reference=None) for i,r in enumerate(private) if r['source']=='bluesky']
    if not (root/'review.json').exists(): (root/'review.json').write_text(json.dumps(blind,indent=2))
    async with pool.acquire() as c:
        await c.execute('CREATE TEMP TABLE expected(id text primary key)')
        await c.copy_records_to_table('expected',records=((k,) for k in seen))
        diff=await c.fetchval('select count(*) from expected full join processed_events on id=event_id where id is null or event_id is null')
    totals='select (select count(*) from processed_events),sum(post_count)::bigint,(select count(*) from active_users),(select sum(post_count)::bigint from hashtag_counts),(select sum(post_count)::bigint from language_counts) from post_counts'
    before=list(await pool.fetchrow(totals))
    check=await process_batch(pool,replay)
    after=list(await pool.fetchrow(totals))
    summary.update(watch=watch,eligible=eligible,sample=len(private),rows=rows,unique=unique,window=window,
        peak_second=max(bins.values()),offset_diff=len(offsets.symmetric_difference(range(trace[-1]['end']))),
        ledger_diff=diff,before=before,after=after,replay=check)
    lo,hi=await pool.fetchrow("select date_trunc('hour',min(window_start)),date_trunc('hour',max(window_start))+interval '1 hour' from post_counts")
    summary.update(lo=lo,hi=hi)
    async with pool.acquire() as c:
        summary['preview']=await cycle(c,root/'raw',hi+timedelta(hours=25))
        async with c.transaction():
            while lo<hi:
                if not await c.fetchval("select exists(select from ts_history where grain='hour' and bucket=$1)",lo):
                    assert await finalize(c,lo,lo+timedelta(hours=1))
                lo+=timedelta(hours=1)
    await pool.close()
    c=await asyncpg.connect(**db())
    summary['history']={k:int(n) for k,n in await c.fetch("select grain,sum(n) from ts_history where metric='events' group by grain")}
    await c.close()
    summary['verified']=stamp()
    (out/'audit.json').write_text(json.dumps(summary,indent=2,default=str))
if __name__=='__main__': asyncio.run(audit())
