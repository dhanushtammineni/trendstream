import asyncio
import json
import logging
import os
from datetime import UTC, datetime, timedelta

import asyncpg
from aiokafka import AIOKafkaConsumer
from dotenv import load_dotenv
from telemetry import counter, histogram, measure, serve

from .config import ModelSettings, retention_days
from .embedding import Embedder, preprocess
from .store import Post, missing_posts, persist_embeddings

logger = logging.getLogger(__name__)
EMBEDDINGS = counter("embeddings", "Post vectors produced by successful embedding calls")
BATCH_SIZE = histogram("embedding_batch_size", "Post texts submitted per embedding call",
                       buckets=(1, 4, 8, 16, 32, 64, 128, 256, 512))
INFERENCE = histogram("embedding_inference_seconds", "Worker embedding call duration")
FAILURES = counter("embedding_failures", "Failed worker embedding calls")


def decode_post(raw: bytes) -> Post | None:
    event = json.loads(raw)
    commit = event["commit"]
    if not (commit["collection"] == "app.bsky.feed.post" or commit["collection"].startswith("ts.")) or commit["operation"] != "create":
        return None
    text = preprocess(commit["record"]["text"])
    if not text:
        return None
    if any(not isinstance(value, str) or not value or "\x00" in value
           for value in (event["did"], commit["rkey"])):
        raise ValueError("Invalid post identity")
    time_us = event["time_us"]
    if type(time_us) is not int or time_us < 1:
        raise ValueError("Invalid event time")
    occurred_at = datetime(1970, 1, 1, tzinfo=UTC) + timedelta(microseconds=time_us)
    from processor.transformations import identity
    source, uid, url = identity(event)
    return Post(uid, text, occurred_at, url if source != "bluesky" else None)


async def process_records(consumer, records, pool, embedder, cutoff):
    posts = {}
    offsets = {}
    invalid = 0
    for partition, messages in records.items():
        for message in messages:
            offsets[partition] = message.offset + 1
            try:
                post = decode_post(message.value)
            except (ValueError, TypeError, KeyError, OverflowError):
                invalid += 1
                continue
            if post and post.occurred_at >= cutoff:
                posts.setdefault(post.event_id, post)
    if not offsets:
        return 0
    if invalid:
        logger.warning("Skipped %d malformed raw Kafka records", invalid)
    pending = await missing_posts(pool, embedder.settings, list(posts.values()))
    if pending:
        BATCH_SIZE.observe(len(pending))
        with measure(INFERENCE, FAILURES):
            vectors = await embedder.encode([post.text for post in pending])
        EMBEDDINGS.inc(len(pending))
        await persist_embeddings(pool, embedder.settings, pending, vectors)
    await consumer.commit(offsets)
    return len(pending)


async def consume(consumer, pool, embedder, days):
    try:
        await consumer.start()
        while True:
            records = await consumer.getmany(timeout_ms=1000, max_records=embedder.settings.batch_size)
            count = await process_records(
                consumer, records, pool, embedder, datetime.now(UTC) - min(timedelta(days=days), timedelta(hours=int(os.getenv("RAW_HOURS", 24)))),
            )
            if count:
                logger.info("Persisted a batch of %d embeddings", count)
    finally:
        await consumer.stop()


async def main():
    load_dotenv()
    await asyncio.to_thread(serve)
    settings = ModelSettings.from_env()
    days = retention_days()
    embedder = Embedder(settings)
    async with asyncpg.create_pool(
        dsn=os.environ["DATABASE_URL"], min_size=1, max_size=2, timeout=5, command_timeout=30,
    ) as pool:
        async with pool.acquire() as conn:
            await conn.fetchval("SELECT 'semantic_embeddings'::regclass")
        # Warm up before entering the Kafka group, so first-time downloads cannot expire a poll.
        await embedder.encode(["TrendStream embedding warmup"])
        consumer = AIOKafkaConsumer(
            os.environ["KAFKA_RAW_TOPIC"], bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            group_id=os.getenv("KAFKA_EMBEDDING_GROUP", "trendstream-embeddings"),
            auto_offset_reset="earliest", enable_auto_commit=False, max_poll_interval_ms=300000,
        )
        await consume(consumer, pool, embedder, days)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Embedding worker stopped")
