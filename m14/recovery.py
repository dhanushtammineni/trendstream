"""Crash after durable analytics, before Kafka acknowledgement, on M14 only."""
import asyncio, os, json, sys, subprocess, time
from pathlib import Path
from datetime import datetime, UTC
from aiokafka import AIOKafkaConsumer, TopicPartition
from spark_streaming.fixtures import namespace, event
from m14.stream import check

async def main():
    check()
    assert os.environ["KAFKA_BOOTSTRAP_SERVERS"]=="127.0.0.1:9092"
    assert "@127.0.0.1:5433/trendstream" in os.environ["DATABASE_URL"]
    async with namespace("m14crash") as (name,db,producer):
        os.environ.update(KAFKA_RAW_TOPIC=name,KAFKA_CONSUMER_GROUP=name,ANALYTICS_SCHEMA=name)
        from processor.main import run_processor
        now=datetime.now(UTC)
        await asyncio.gather(*(producer.send_and_wait(name,json.dumps(event(i,now)).encode()) for i in range(100)))
        child=await asyncio.create_subprocess_exec(sys.executable,"-B","-m","m14.recovery","child")
        assert await asyncio.wait_for(child.wait(),45)==42
        probe=AIOKafkaConsumer(bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],group_id=name,enable_auto_commit=False)
        async with probe:
            tp=TopicPartition(name,0)
            assert await probe.committed(tp) is None
            durable=await db.fetchval("select count(*) from processed_events")
            assert durable==100
            start=time.monotonic()
            worker=asyncio.create_task(run_processor())
            try:
                async with asyncio.timeout(45):
                    while await probe.committed(tp)!=100:
                        if worker.done(): worker.result()
                        await asyncio.sleep(.1)
                elapsed=time.monotonic()-start
            finally:
                worker.cancel()
                await asyncio.gather(worker,return_exceptions=True)
            count=await db.fetchval("select sum(post_count) from post_counts")
            assert count==100
            print(json.dumps(dict(durable_before=durable,offset_after=100,posts_after=int(count),restart_seconds=elapsed)))

if __name__=="__main__":
    if sys.argv[1:]==["child"]:
        from processor.main import run_processor
        async def crash(*args,**kwargs):
            os._exit(42)
        AIOKafkaConsumer.commit=crash
        asyncio.run(run_processor())
    else:
        asyncio.run(main())
