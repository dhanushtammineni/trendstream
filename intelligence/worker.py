"""Independent Kafka consumer for the Intelligence watchlists."""
import asyncio
import json
import logging
import os
from time import monotonic

import asyncpg
from aiokafka import AIOKafkaConsumer
from dotenv import load_dotenv

from telemetry import counter, gauge, histogram, serve

from .matching import decode_event
from .store import LOCK, BatchWriter, prune

logger = logging.getLogger(__name__)
RECORDS = counter("intelligence_records", "Intelligence records and match contributions by outcome", "outcome")
BATCH = histogram("intelligence_batch_seconds", "Intelligence batch processing and persistence duration")
FAILURES = counter("intelligence_failures", "Intelligence worker failures by phase", "phase")
LAG = gauge("intelligence_lag_records", "Offset distance to Kafka high watermarks for assigned partitions")
LAG.set(float("nan"))


def retention_settings():
    facts = int(os.getenv("INTELLIGENCE_FACT_DAYS", "30"))
    hours = int(os.getenv("INTELLIGENCE_AGGREGATE_DAYS", "90"))
    if not 1 <= facts <= hours <= 365:
        raise ValueError("Require 1 <= Intelligence fact days <= aggregate days <= 365")
    return facts, hours


async def process_records(consumer, conn, writer, records):
    offsets = {partition: messages[-1].offset + 1 for partition, messages in records.items() if messages}
    if not offsets:
        return
    start = monotonic()
    invalid = consumed = replayed = 0
    try:
        async with conn.transaction():
            await conn.execute(LOCK)
            posts, progress = [], []
            now = await conn.fetchval("SELECT clock_timestamp()")
            for partition, next_offset in offsets.items():
                saved = await conn.fetchval("""
                    SELECT next_offset FROM bi_live_progress WHERE topic=$1 AND partition_id=$2
                """, partition.topic, partition.partition)
                times = []
                for msg in records[partition]:
                    if saved is not None and msg.offset < saved:
                        replayed += 1
                        continue
                    consumed += 1
                    try:
                        post = decode_event(json.loads(msg.value))
                    except (ValueError, TypeError, KeyError, AttributeError, OverflowError):
                        invalid += 1
                        continue
                    if post and post.occurred_at <= now:
                        posts.append(post)
                        times.append(post.occurred_at)
                    elif post:
                        invalid += 1
                if saved is None or next_offset > saved:
                    progress.append((partition.topic, partition.partition, next_offset,
                                     min(times, default=None), max(times, default=None)))
            accepted, duplicates = await writer.write(conn, posts, progress=progress)
    except Exception:
        FAILURES.labels("database").inc()
        raise
    finally:
        BATCH.observe(monotonic() - start)
    for outcome, count in (("matched", accepted), ("duplicate", duplicates), ("consumed", consumed),
                           ("invalid", invalid), ("replayed_offset", replayed)):
        RECORDS.labels(outcome).inc(count)
    try:
        await consumer.commit(offsets)
    except Exception:
        FAILURES.labels("offset_commit").inc()
        raise
    assignment = consumer.assignment()
    lag = 0
    for partition in assignment:
        high = consumer.highwater(partition)
        if high is not None:
            position = await consumer.position(partition)
            lag += max(0, high - position)
    LAG.set(lag)


async def main():
    load_dotenv()
    retention = retention_settings()
    await asyncio.to_thread(serve)
    options = {"search_path": os.getenv("INTELLIGENCE_SCHEMA", "public"), "timezone": "UTC"}
    conn = await asyncpg.connect(os.environ["DATABASE_URL"], timeout=5, command_timeout=30,
                                 server_settings=options)
    consumer = AIOKafkaConsumer(
        os.environ["KAFKA_RAW_TOPIC"], bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        group_id=os.getenv("KAFKA_INTELLIGENCE_GROUP", "trendstream-intelligence"),
        enable_auto_commit=False, auto_offset_reset="earliest",
    )
    try:
        more = await prune(conn, *retention)
        next_prune = monotonic() + (0 if more else 60)
        await consumer.start()
        writer = BatchWriter()
        while True:
            records = await consumer.getmany(timeout_ms=1000, max_records=250)
            await process_records(consumer, conn, writer, records)
            if monotonic() >= next_prune:
                more = await prune(conn, *retention)
                next_prune = monotonic() + (0 if more else 60)
    finally:
        try:
            await consumer.stop()
        finally:
            await conn.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Intelligence worker stopped")
