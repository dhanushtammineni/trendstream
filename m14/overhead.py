"""Use the existing paired benchmark with restricted source mounts and drive checks."""
import asyncio,os
from pathlib import Path
from types import SimpleNamespace
from intelligence import benchmark as b
from m14.stream import check

async def main():
    check()
    assert os.environ["KAFKA_BOOTSTRAP_SERVERS"]=="127.0.0.1:9092"
    assert "@127.0.0.1:5433/trendstream" in os.environ["DATABASE_URL"]
    original=b.docker
    def docker(*args):
        if args[0]=="run":
            args=list(args)
            pos=args.index("--mount")
            mounts=[]
            for path in ("intelligence","processor","spark_streaming","sql","telemetry.py"):
                mounts+=["--mount",f"type=bind,source={b.ROOT/path},target=/app/{path},readonly"]
            args[pos:pos+2]=mounts
        return original(*args)
    b.docker=docker
    args=SimpleNamespace(network="m14-dec23_default",container_db=os.environ["M14_CONTAINER_DATABASE_URL"],
        container_kafka="kafka:29092",app_image="trendstream-app:local",spark_image="trendstream-spark:3.5.8",rate=100,seconds=15)
    task=asyncio.create_task(b.main(args))
    try:
        while not task.done():
            check()
            await asyncio.sleep(1)
        await task
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task,return_exceptions=True)
if __name__=="__main__":
    asyncio.run(main())
