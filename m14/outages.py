"""Restart only isolated test containers and verify synthetic markers."""
import asyncio,json,os,subprocess,time
import asyncpg
from redis.asyncio import Redis
from aiokafka import AIOKafkaConsumer,TopicPartition
from spark_streaming.fixtures import namespace
from m14.stream import check

async def main():
    check()
    assert os.environ["KAFKA_BOOTSTRAP_SERVERS"]=="127.0.0.1:9092"
    assert "@127.0.0.1:5433/trendstream" in os.environ["DATABASE_URL"]
    compose=["docker","compose","--env-file","data/m14/dec23.env","-p","m14-dec23"]
    async def restart(name,probe):
        check()
        start=time.monotonic()
        await asyncio.to_thread(subprocess.run,compose+["restart",name],check=True,timeout=90)
        async with asyncio.timeout(90):
            while True:
                try:
                    if await probe(): break
                except (OSError,asyncpg.PostgresError):
                    pass
                await asyncio.sleep(.25)
        print(json.dumps(dict(service=name,verified_seconds=time.monotonic()-start)),flush=True)
    async with Redis(host="127.0.0.1",db=14) as redis:
        await redis.set("m14:probe","before",ex=600)
        async def cache():
            return await redis.set("m14:probe","after",ex=600) and await redis.get("m14:probe")==b"after"
        await restart("redis",cache)
    async def connect():
        return await asyncpg.connect(os.environ["INTELLIGENCE_TEST_DATABASE_URL"],timeout=3)
    c=await connect()
    await c.execute("create table m14_marker(id int primary key);insert into m14_marker values(1)")
    await c.execute("begin;insert into m14_marker values(2)")
    async def db():
        other=await connect()
        try:
            return await other.fetchval("select array_agg(id) from m14_marker")==[1]
        finally: await other.close()
    await restart("postgres",db)
    await c.close()
    async with namespace("m14outage") as (topic,conn,producer):
        await producer.send_and_wait(topic,b"before")
        async def broker():
            await producer.send_and_wait(topic,b"after")
            reader=AIOKafkaConsumer(bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],enable_auto_commit=False,auto_offset_reset="earliest")
            reader.assign([TopicPartition(topic,0)])
            async with reader:
                return [(await reader.getone()).value for _ in range(2)]==[b"before",b"after"]
        await restart("kafka",broker)
if __name__=="__main__":
    asyncio.run(main())
