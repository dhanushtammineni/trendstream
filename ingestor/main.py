
import asyncio
import json
import logging
import time

import websockets

from websockets.exceptions import WebSocketException

from ingestor.config import (
    JETSTREAM_URL,
    RAW_TOPIC,
    DLQ_TOPIC,
)
from ingestor.producer import create_producer
from ingestor.metrics import IngestionMetrics


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)

logger = logging.getLogger(__name__)

QUEUE_SIZE = 5000
BATCH_SIZE = 100
REPORT_INTERVAL = 5


def parse_event(message):
    event = json.loads(message)

    if not isinstance(event, dict):
        raise ValueError("Event must be a dictionary")

    if event.get("kind") != "commit":
        return None

    commit = event.get("commit")

    if not isinstance(commit, dict):
        raise ValueError("Invalid commit")

    if commit.get("collection") != "app.bsky.feed.post":
        return None

    if commit.get("operation") != "create":
        return None

    record = commit.get("record")

    if not isinstance(record, dict):
        raise ValueError("Invalid record")

    if not isinstance(record.get("text"), str):
        raise ValueError("Invalid post text")

    if not isinstance(event.get("did"), str) or not event["did"]:
        raise ValueError("Missing DID")

    if not isinstance(commit.get("rkey"), str) or not commit["rkey"]:
        raise ValueError("Missing record key")

    if not isinstance(event.get("time_us"), int):
        raise ValueError("Invalid timestamp")

    return event


async def receive_events(queue, metrics):
    retry_delay = 1

    while True:
        try:
            async with websockets.connect(
                JETSTREAM_URL,
                ping_interval=20,
                ping_timeout=20,
                open_timeout=15,
            ) as websocket:

                logger.info("Connected to Jetstream")

                async for message in websocket:
                    received_at = time.monotonic()

                    metrics.received += 1
                    retry_delay = 1

                    try:
                        event = parse_event(message)

                    except (ValueError, TypeError) as exc:
                        metrics.malformed += 1

                        raw = (
                            message.decode(
                                "utf-8", errors="replace"
                            )
                            if isinstance(message, bytes)
                            else message
                        )

                        await queue.put((
                            DLQ_TOPIC,
                            {
                                "error": str(exc),
                                "raw_message": raw,
                            },
                            "invalid-event",
                            received_at,
                        ))

                        continue

                    if event is None:
                        metrics.skipped += 1
                        continue

                    await queue.put((
                        RAW_TOPIC,
                        event,
                        event["did"],
                        received_at,
                    ))

        except (
            WebSocketException,
            OSError,
            asyncio.TimeoutError,
        ) as exc:
            logger.warning("Connection error: %s", exc)

        metrics.reconnections += 1

        logger.info(
            "Reconnecting in %d seconds",
            retry_delay,
        )

        await asyncio.sleep(retry_delay)
        retry_delay = min(retry_delay * 2, 60)


async def publish_events(queue, producer, metrics):

    while True:
        batch = [await queue.get()]

        while len(batch) < BATCH_SIZE:
            try:
                batch.append(queue.get_nowait())
            except asyncio.QueueEmpty:
                break

        futures = []

        for topic, event, key, received_at in batch:
            try:
                future = await producer.send(
                    topic,
                    value=event,
                    key=key,
                )

                futures.append((
                    future,
                    topic,
                    received_at,
                ))

            except Exception:
                metrics.failed += 1
                logger.exception("Failed to enqueue Kafka event")
                queue.task_done()

        results = await asyncio.gather(
            *(item[0] for item in futures),
            return_exceptions=True,
        )

        for result, item in zip(results, futures):
            _, topic, received_at = item

            if isinstance(result, BaseException):
                metrics.failed += 1
                logger.error("Delivery failed: %s", result)

            elif topic == RAW_TOPIC:
                metrics.record_published(received_at)

            queue.task_done()


async def report_metrics(queue, metrics):
    while True:
        await asyncio.sleep(REPORT_INTERVAL)
        metrics.report(queue.qsize())


async def ingest():
    queue = asyncio.Queue(maxsize=QUEUE_SIZE)
    metrics = IngestionMetrics()

    producer = create_producer()
    await producer.start()

    receiver = asyncio.create_task(
        receive_events(queue, metrics)
    )

    publisher = asyncio.create_task(
        publish_events(queue, producer, metrics)
    )

    reporter = asyncio.create_task(
        report_metrics(queue, metrics)
    )

    try:
        await asyncio.gather(
            receiver,
            publisher,
            reporter,
        )

    finally:
        for task in (receiver, publisher, reporter):
            task.cancel()

        await asyncio.gather(
            receiver,
            publisher,
            reporter,
            return_exceptions=True,
        )

        await producer.stop()

        metrics.report(queue.qsize())
        logger.info("Ingestion stopped")


if __name__ == "__main__":
    try:
        asyncio.run(ingest())

    except KeyboardInterrupt:
        logger.info("Stopped by user")
