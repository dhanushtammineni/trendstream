"""Fail closed on missing or stale consumer group progress before finalization."""
import os
import time

from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient

from telemetry import gauge

LAG = gauge("retention_recovery", "Offset safety checks", "measure")


async def check_groups():
    servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    topic = os.environ["KAFKA_RAW_TOPIC"]
    groups = [name.strip() for name in os.environ["RETENTION_GROUPS"].split(",") if name.strip()]
    if not groups:
        raise RuntimeError("missing recovery groups")
    consumer = AIOKafkaConsumer(bootstrap_servers=servers, enable_auto_commit=False)
    admin = AIOKafkaAdminClient(bootstrap_servers=servers)
    await consumer.start()
    try:
        await admin.start()
        info, = await admin.describe_topics([topic])
        partitions = [TopicPartition(topic, p["partition"]) for p in info["partitions"]]
        if not partitions:
            raise RuntimeError("raw topic unavailable")
        lo = await consumer.beginning_offsets(partitions)
        hi = await consumer.end_offsets(partitions)
        threshold = int((time.time() - 300) * 1000)
        target = await consumer.offsets_for_times(dict.fromkeys(partitions, threshold))
        missing = stale = lag = 0
        for group in groups:
            saved = await admin.list_consumer_group_offsets(group, partitions=partitions)
            for p in partitions:
                if hi[p] == 0:
                    continue
                offset = saved[p].offset if p in saved else -1
                missing += offset < lo[p] or offset > hi[p]
                stale += offset < (target[p].offset if target[p] else hi[p])
                lag = max(lag, hi[p] - offset)
        LAG.labels("lost_or_missing").set(missing)
        LAG.labels("stale").set(stale)
        LAG.labels("maximum_lag").set(lag)
        if missing or stale:
            raise RuntimeError("consumer progress unsafe")
    finally:
        await admin.close()
        await consumer.stop()



if __name__ == "__main__":
    import asyncio
    asyncio.run(check_groups())
