"""Read-only independent reconciliation after restarting evaluation PostgreSQL."""
import asyncio,asyncpg,json,re
from collections import Counter
from datetime import datetime
from m14.real_audit import root,out,db,setup,stamp,pq,normalize,resources,safe

async def verify():
    setup()
    c=await asyncpg.connect(**db(),server_settings={'default_transaction_read_only':'on'})
    audit=json.loads((out/'audit.json').read_text())
    api=json.loads((out/'api.json').read_text())
    baseline=datetime.fromisoformat(audit['start']).timestamp()
    rows=Counter()
    langs=Counter()
    tags=Counter()
    active=set()
    first={}
    collisions=Counter()
    for path in (root/'raw').rglob('*.parquet'):
        for row in pq.ParquetFile(path).read(columns=['event_id','kafka_offset','event_time']).to_pylist():
            uid=row['event_id']
            key=row['kafka_offset'],row['event_time'].replace(second=0,microsecond=0)
            if uid in first:
                collisions['duplicates']+=1
                collisions['cross_minute']+=key[1]!=first[uid][1]
            first[uid]=min(key,first.get(uid,key))
    seen=set()
    matches=set()
    minute=Counter()
    by_source=Counter()
    for file in sorted((root/'raw').rglob('*.parquet')):
        if not safe(resources()): raise RuntimeError('headroom')
        for batch in pq.ParquetFile(file).iter_batches(batch_size=500):
            for r in batch.to_pylist():
                minute[int((r['ingested_us']/1e6-baseline)//60)]+=1
                uid=r['event_id']
                if uid in seen or r['kafka_offset']!=first[uid][0]: continue
                seen.add(uid)
                t=r['event_time'].replace(second=0,microsecond=0)
                rows[t]+=1
                active.add((t,r['did']))
                langs.update((t,x) for x in r['languages'])
                tags.update((t,x) for x in r['hashtags'])
                for key in set(re.findall(r'\w+',normalize(r['text']))) & {'ai','code','python','software','data'}:
                    matches.add((uid,key,r['source'],r['event_time'],r['text'],r['source_url']))
                    if r['event_time']>=datetime.fromisoformat(api['effective']): by_source[r['source']]+=1
    check=dict(utc=stamp(),collisions=collisions,intake_minutes=dict(sorted(minute.items())),effective_by_source=by_source)
    check['post_counts']=rows==dict(await c.fetch('select window_start,post_count from post_counts'))
    check['active_users']=active=={tuple(x) for x in await c.fetch('select window_start,did from active_users')}
    for name,counts in [('language',langs),('hashtag',tags)]:
        check[name]=counts=={(t,k):n for t,k,n in await c.fetch(f'select window_start,{name},post_count from {name}_counts')}
    check['evidence_diff']=len(matches.symmetric_difference(tuple(x) for x in await c.fetch("""
        select m.event_id,m.entity_key,m.source,m.occurred_at,p.body,p.source_url
        from bi_matches m join bi_posts p using(event_id,source) where m.revision_id=1
    """)))
    check['history']={k:int(n) for k,n in await c.fetch("select grain,sum(n) from ts_history where metric='events' group by grain")}
    check['vectors']=await c.fetchval('select count(*) from semantic_embeddings')
    check['ledger']=await c.fetchval('select count(*) from processed_events')
    check['retained_reports']=await c.fetchval('select count(*) from ts_reports')
    await c.close()
    (out/'verification.json').write_text(json.dumps(check,indent=2))
    print(check)
if __name__=='__main__': asyncio.run(verify())
