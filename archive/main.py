
import asyncio
import json
import logging
import os
import signal
import time

from aiokafka import AIOKafkaConsumer
from dotenv import load_dotenv

from archive.writer import write_batch
from telemetry import serve


load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)

logger = logging.getLogger(__name__)

BATCH_SIZE = 5000
FLUSH_INTERVAL = 30


async def run_archive():
    await asyncio.to_thread(serve)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()

    consumer = AIOKafkaConsumer(
        os.environ["KAFKA_RAW_TOPIC"],
        bootstrap_servers=os.environ[
            "KAFKA_BOOTSTRAP_SERVERS"
        ],
        group_id=os.environ[
            "KAFKA_ARCHIVE_GROUP"
        ],
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda value: json.loads(
            value.decode("utf-8")
        ),
    )

    archive_path = os.environ.get(
        "ARCHIVE_PATH",
        "data/raw",
    )

    buffer = []
    total = 0

    last_flush = time.perf_counter()

    stop_signals = []
    for signum in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(signum, stop.set)
        except NotImplementedError:
            break
        stop_signals.append(signum)

    async def flush():
        nonlocal total, last_flush

        if not buffer:
            return

        start = time.perf_counter()

        count = await asyncio.to_thread(
            write_batch,
            buffer,
            archive_path,
        )

        await consumer.commit()

        total += count
        buffer.clear()

        last_flush = time.perf_counter()

        logger.info(
            "Archived=%d | Total=%d | Write time=%.2f ms",
            count,
            total,
            (last_flush - start) * 1000,
        )

    try:
        await consumer.start()
        logger.info("Archive consumer started")
        while not stop.is_set():

            records = await consumer.getmany(
                timeout_ms=1000,
                max_records=1000,
            )

            for messages in records.values():
                buffer.extend(messages)

            elapsed = (
                time.perf_counter() - last_flush
            )

            if buffer and (
                len(buffer) >= BATCH_SIZE
                or elapsed >= FLUSH_INTERVAL
            ):
                await flush()

        await flush()
    except asyncio.CancelledError:
        # Windows uses asyncio.run's SIGINT handling instead of loop handlers.
        await flush()
        raise
    finally:
        try:
            await consumer.stop()
        finally:
            for signum in stop_signals:
                loop.remove_signal_handler(signum)


if __name__ == "__main__":
    try:
        asyncio.run(run_archive())

    except KeyboardInterrupt:
        logger.info("Archive consumer stopped")
