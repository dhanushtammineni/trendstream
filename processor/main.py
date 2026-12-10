
import asyncio
import json
import logging
import os
import time

from aiokafka import AIOKafkaConsumer
from dotenv import load_dotenv

from processor.database import (
    create_pool,
    process_batch_on_connection,
)
from processor.ownership import WRITER_BUSY, WRITER_LOCK, require_processor
from processor.transformations import transform_event
from telemetry import OFFSET_COMMIT_FAILURES, PROCESS_EVENTS, TRANSACTION, TRANSACTION_FAILURES, measure, serve


load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)

logger = logging.getLogger(__name__)


async def run_processor():

    require_processor("python")
    await asyncio.to_thread(serve)
    async with await create_pool() as pool:
        async with pool.acquire() as conn:
            if not await conn.fetchval(WRITER_LOCK):
                raise RuntimeError(WRITER_BUSY)
            await consume(conn)


async def consume(conn):
    consumer = AIOKafkaConsumer(
        os.environ["KAFKA_RAW_TOPIC"],
        bootstrap_servers=os.environ[
            "KAFKA_BOOTSTRAP_SERVERS"
        ],
        group_id=os.environ[
            "KAFKA_CONSUMER_GROUP"
        ],
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda value: json.loads(
            value.decode("utf-8")
        ),
        max_poll_records=500,
    )

    total_processed = 0
    total_duplicates = 0

    try:
        await consumer.start()

        logger.info("Analytics consumer started")

        while True:

            records = await consumer.getmany(
                timeout_ms=1000,
                max_records=500,
            )

            messages = [message for partition in records.values() for message in partition]
            if not messages:
                continue

            PROCESS_EVENTS.labels("python", "consumed").inc(len(messages))
            start = time.perf_counter()
            try:
                events = [transform_event(message.value) for message in messages]
                with measure(TRANSACTION.labels("python"), TRANSACTION_FAILURES.labels("python")):
                    processed, duplicates = await process_batch_on_connection(
                        conn, events, event_times=[message.value["time_us"] / 1_000_000 for message in messages],
                    )
            except Exception:
                PROCESS_EVENTS.labels("python", "failed").inc(len(messages))
                raise

            # Commit Kafka offsets only after the
            # database transaction succeeds.
            try:
                await consumer.commit()
            except Exception:
                OFFSET_COMMIT_FAILURES.inc()
                raise

            elapsed = time.perf_counter() - start

            total_processed += processed
            total_duplicates += duplicates

            logger.info(
                "Batch=%d | Processed=%d | "
                "Duplicates=%d | Total=%d | "
                "Total duplicates=%d | "
                "Batch time=%.2f ms",
                len(messages),
                processed,
                duplicates,
                total_processed,
                total_duplicates,
                elapsed * 1000,
            )

    finally:
        await consumer.stop()


if __name__ == "__main__":
    try:
        asyncio.run(run_processor())

    except KeyboardInterrupt:
        logger.info("Processor stopped")
