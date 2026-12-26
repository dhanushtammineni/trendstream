"""Windows host, dedicated empty Compose project only."""
import asyncio as a, os, time, logging, json, ctypes, shutil, sys
from pathlib import Path
from collections import Counter, defaultdict
from datetime import datetime, UTC
from dotenv import dotenv_values
import asyncpg
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka import TopicPartition
from prometheus_client import REGISTRY
logging.disable(logging.CRITICAL)
if not __debug__ or not sys.argv[1].isascii() or not sys.argv[1].isalnum():
    raise ValueError('Use Python without optimization and an alphanumeric run name')
root=Path('data/m14')/sys.argv[1]
broker='127.0.0.1:19092'
os.environ.update(KAFKA_BOOTSTRAP_SERVERS=broker,KAFKA_RAW_TOPIC='real.raw',KAFKA_DLQ_TOPIC='real.dlq',
 KAFKA_CONSUMER_GROUP='real.processor',KAFKA_ARCHIVE_GROUP='real.archive',METRICS_PORT='0',
 ARCHIVE_PATH=str(root/'raw'),CONNECTOR_DIR=str(root),CHECKPOINT_PATH=str(root/'b.json'),
 GITHUB_REPOSITORIES='microsoft/vscode',GITHUB_TOKEN='',GITHUB_INTERVAL='600',GITHUB_MAX_PAGES='2',
 HACKERNEWS_INTERVAL='60',JETSTREAM_URL='wss://jetstream2.us-east.bsky.network/subscribe?wantedCollections=app.bsky.feed.post')
from ingestor import main as b, poll
from processor import main as p
from archive import main as ar
def db():
    return dict(host='127.0.0.1',port=15433,user='trendstream',database='trendstream',password=dotenv_values()['POSTGRES_PASSWORD'])
def resources():
    m=(ctypes.c_ulonglong*8)()
    m[0]=64
    assert ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(m))
    t=(ctypes.c_ulonglong*3)()
    assert ctypes.windll.kernel32.GetSystemTimes(*[ctypes.byref(t,i*8) for i in range(3)])
    return dict(ram=m[2],total=m[1],cpu=list(t),c=shutil.disk_usage('C:/').free,k=shutil.disk_usage('K:/').free)
def safe(r):
    return r['ram']>1050*1024**2 and r['c']>6_000_000_000 and r['k']>10**10
def stamp():
    return datetime.now(UTC).isoformat()
async def main():
    r=resources()
    print(r,flush=True)
    assert safe(r)
    conn=await asyncpg.connect(**db())
    assert not await conn.fetchval('select exists(select from processed_events)')
    admin=AIOKafkaAdminClient(bootstrap_servers=broker)
    await admin.start()
    if "real.raw" not in await admin.list_topics(): await admin.create_topics([NewTopic('real.'+s,1,1) for s in ['raw','dlq']])
    root.mkdir(exist_ok=True)
    assert not any(root.iterdir())
    counts=Counter()
    lat=defaultdict(Counter)
    original=p.process_batch_on_connection
    async def measure(conn,events,**kwargs):
        n,d=await original(conn,events,**kwargs)
        now=time.time()
        counts.update(processed=n,duplicates=d)
        for ev,ts in zip(events,kwargs['event_times']):
            src=ev['event_id'].split(':')[0]
            if src not in ('github','hackernews'): src='bluesky'
            category=src+('_pre' if ts<start else '_window')
            lat[category][round((now-ts)*1000)]+=1
        return n,d
    p.process_batch_on_connection=measure
    from processor.ownership import WRITER_LOCK
    writer=await asyncpg.connect(**db())
    assert await writer.fetchval(WRITER_LOCK)
    stop=a.Event()
    tp=TopicPartition('real.raw',0)
    observer=p.AIOKafkaConsumer(bootstrap_servers=broker,group_id=None)
    await observer.start()
    async def sample():
        end=(await observer.end_offsets([tp]))[tp]
        lag={}
        for group in ['real.processor','real.archive']:
            from aiokafka.errors import GroupCoordinatorNotAvailableError
            for attempt in range(20):
                try:
                    offsets=await admin.list_consumer_group_offsets(group)
                    break
                except GroupCoordinatorNotAvailableError: await a.sleep(1)
            else:
                raise RuntimeError('Kafka group coordinator unavailable')
            lag[group]=end-(offsets[tp].offset if tp in offsets else 0)
        stats={s.name+str(s.labels):s.value for metric in REGISTRY.collect() for s in metric.samples
               if s.name.startswith('trendstream_') and s.name.endswith('_total')}
        row=dict(utc=stamp(),end=end,lag=lag,counts=counts,metrics=stats,**resources(),
            pg=await conn.fetchval('select pg_database_size(current_database())'))
        with (root/'trace.jsonl').open('a') as f: print(json.dumps(row),file=f)
        return row
    baseline=await sample()
    if baseline['end'] or not safe(baseline):
        raise RuntimeError('Require an empty broker and safe headroom')
    start=time.time()
    (root/'start').write_text(str(start))
    tasks=[a.create_task(c) for c in (p.consume(writer),ar.run_archive(),b.ingest(stop),poll.main('hackernews'),poll.main('github'))]
    reason='timer'
    try:
        while time.time()<start+3600:
            await a.sleep(min(10,max(0,start+3600-time.time())))
            row=await a.wait_for(sample(),15)
            if not safe(row) or (root/'stop').exists():
                reason='guard'
                break
            if any(t.done() for t in tasks):
                reason='task exit'
                break
    finally:
        finish=time.time()
        stop.set()
        for t in tasks[3:]: t.cancel()
        await a.gather(*tasks[2:],return_exceptions=True)
        for i in range(20):
            row=await sample()
            if not row['lag']['real.processor'] or not safe(row): break
            await a.sleep(1)
        for t in tasks[:2]: t.cancel()
        results=await a.gather(*tasks,return_exceptions=True)
        await sample()
        (root/'result.json').write_text(json.dumps(dict(start=start,finish=finish,reason=reason,
             tasks=[type(x).__name__ for x in results],counts=counts,lat=lat)))
        await observer.stop()
        await admin.close()
        await writer.close()
        await conn.close()
if __name__=='__main__': a.run(main())
