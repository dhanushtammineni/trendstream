"""Read-only historical sample, normalized post reconstruction, isolated Kafka replay."""
import asyncio,json,os,time
import pyarrow.dataset as ds
from aiokafka import AIOKafkaConsumer,TopicPartition
from spark_streaming.fixtures import namespace
from processor.transformations import transform_event
from processor.database import process_batch_on_connection
from intelligence.matching import Matcher
if os.name=="nt":
    from m14.stream import check
else:
    def check():
        # The Windows launcher checks C and K while this container runs.
        assert os.environ["M14_GUARDED"]=="dec23"

def sample():
    seen=set()
    records=[]
    for batch in ds.dataset("data/raw",format="parquet").to_batches(
            columns=["event_id","event_time","text","languages","hashtags"],batch_size=2048,use_threads=False):
        for row in batch.to_pylist():
            key=row["event_id"]
            if not key or key in seen: continue
            seen.add(key)
            if not row["event_time"]: continue
            did,rkey=key.split(":app.bsky.feed.post:")
            stamp=row["event_time"]
            post=dict(kind="commit",did=did,time_us=int(round(stamp.timestamp()*1e6)),
                      commit=dict(operation="create",collection="app.bsky.feed.post",rkey=rkey,
                      record=dict(text=row["text"] or "",langs=row["languages"] or [],tags=row["hashtags"] or [])))
            records.append((stamp,key,json.dumps(post,ensure_ascii=False).encode()))
            if len(records)==120000: return sorted(records)
    raise ValueError("Incomplete sample")

async def main():
    check()
    if os.name=="nt":
        assert os.environ["KAFKA_BOOTSTRAP_SERVERS"]=="127.0.0.1:9092"
        assert "@127.0.0.1:5433/trendstream" in os.environ["DATABASE_URL"]
    else:
        assert os.environ["KAFKA_BOOTSTRAP_SERVERS"]=="kafka:29092"
        assert "@postgres:5432/trendstream" in os.environ["DATABASE_URL"]
    rows=sample()
    matcher=Matcher([dict(phrase=x,entity_key=x,rule_index=0,required=[],excluded=[]) for x in ("rail","bus","transit")])
    async with namespace("m14replay") as (topic,db,producer):
        start=time.monotonic()
        for i in range(0,len(rows),500):
            check()
            futures=[await producer.send(topic,v) for _,_,v in rows[i:i+500]]
            await asyncio.gather(*futures)
        sent=time.monotonic()
        print("acknowledged",len(rows),sent-start,flush=True)
        tp=TopicPartition(topic,0)
        consumer=AIOKafkaConsumer(bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            group_id=topic,auto_offset_reset="earliest",enable_auto_commit=False)
        consumer.assign([tp])
        n=matches=0
        async with consumer:
            while n<len(rows):
                check()
                batch=(await consumer.getmany(timeout_ms=15000,max_records=500))[tp]
                events=[]
                for msg in batch:
                    assert msg.offset==n and msg.value==rows[n][2]
                    post=json.loads(msg.value)
                    matches+=bool(matcher.match(post["commit"]["record"]["text"]))
                    event=transform_event(post)
                    assert event["event_id"]==rows[n][1]
                    events.append(event)
                    n+=1
                assert await process_batch_on_connection(db,events)==(len(events),0)
                await consumer.commit()
            elapsed=time.monotonic()-start
            assert await consumer.committed(tp)==n
            assert await db.fetchval("select count(*) from processed_events")==n
            assert await db.fetchval("select sum(post_count) from post_counts")==n
            assert matches==174
            print(json.dumps(dict(replayed=n,matches=matches,seconds=elapsed,ack_seconds=sent-start)))
if __name__=="__main__":
    asyncio.run(main())
