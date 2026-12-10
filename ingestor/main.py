import asyncio
import json
import logging
import signal
import time
from dataclasses import dataclass

import websockets
from aiokafka.errors import KafkaError
from websockets.exceptions import WebSocketException

from ingestor.checkpoint import Checkpoint, replay_url, valid_cursor
from ingestor.config import (
    CHECKPOINT_PATH,
    DLQ_TOPIC,
    JETSTREAM_URL,
    RAW_TOPIC,
    REPLAY_OVERLAP_US,
)
from ingestor import metrics as prom
from ingestor.metrics import IngestionMetrics
from telemetry import serve
from ingestor.producer import create_producer


logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

QUEUE_SIZE = 5000
BATCH_SIZE = 100
REPORT_INTERVAL = 5
PUBLISH_ATTEMPTS = 5
PUBLISH_TIMEOUT = 60
DRAIN_TIMEOUT = 30
STOP_TIMEOUT = 5


@dataclass(frozen=True)
class PendingEvent:
    topic: str
    value: dict
    key: str
    received_at: float
    cursor: int | None


def validate_event(event):
    if not isinstance(event, dict):
        raise ValueError("Event must be an object")

    kind = event.get("kind")
    if kind in ("account", "identity", "sync"):
        return None
    if kind != "commit":
        raise ValueError("Invalid event kind")

    commit = event.get("commit")
    if not isinstance(commit, dict):
        raise ValueError("Invalid commit")

    collection = commit.get("collection")
    operation = commit.get("operation")
    if not isinstance(collection, str) or not collection:
        raise ValueError("Invalid collection")
    if operation not in ("create", "update", "delete"):
        raise ValueError("Invalid operation")
    if collection != "app.bsky.feed.post" or operation != "create":
        return None

    record = commit.get("record")
    if not isinstance(record, dict) or not isinstance(record.get("text"), str):
        raise ValueError("Invalid post record")
    if not isinstance(event.get("did"), str) or not event["did"]:
        raise ValueError("Missing DID")
    if not isinstance(commit.get("rkey"), str) or not commit["rkey"]:
        raise ValueError("Missing record key")
    if not valid_cursor(event.get("time_us")):
        raise ValueError("Invalid timestamp")

    # Both downstream consumers iterate these optional fields.
    for field in ("tags", "langs", "facets"):
        if record.get(field) is not None and not isinstance(record[field], list):
            raise ValueError(f"Invalid {field}")
    for facet in record.get("facets") or []:
        if not isinstance(facet, dict):
            raise ValueError("Invalid facet")
        features = facet.get("features")
        if features is not None and (
            not isinstance(features, list)
            or any(not isinstance(feature, dict) for feature in features)
        ):
            raise ValueError("Invalid facet features")

    return event


def reject_json_constant(value):
    raise ValueError(f"Invalid JSON constant: {value}")


def route_message(message, metrics):
    received_at = time.monotonic()
    metrics.received += 1
    cursor = None
    try:
        decoded = json.loads(message, parse_constant=reject_json_constant)
        if isinstance(decoded, dict) and valid_cursor(decoded.get("time_us")):
            cursor = decoded["time_us"]
        event = validate_event(decoded)
    except (ValueError, RecursionError) as exc:
        metrics.malformed += 1
        prom.FRAMES.labels("malformed").inc()
        raw = message.decode("utf-8", errors="replace") if isinstance(message, bytes) else message
        return PendingEvent(DLQ_TOPIC, {"error": str(exc), "raw_message": raw},
                            "invalid-event", received_at, cursor)

    if event is None:
        metrics.skipped += 1
        prom.FRAMES.labels("skipped").inc()
        return None
    prom.FRAMES.labels("raw").inc()
    return PendingEvent(RAW_TOPIC, event, event["did"], received_at, cursor)


async def receive_events(queue, metrics, checkpoint):
    retry_delay = 1

    while True:
        recovering = checkpoint.cursor is not None
        url = replay_url(JETSTREAM_URL, checkpoint.cursor, REPLAY_OVERLAP_US)
        try:
            async with websockets.connect(
                url, ping_interval=20, ping_timeout=20, open_timeout=15, close_timeout=2,
            ) as websocket:
                prom.CONNECTED.set(1)
                if recovering:
                    prom.RECOVERY.inc()
                logger.info("Connected to Jetstream (checkpoint time_us=%s)", checkpoint.cursor)

                async for message in websocket:
                    retry_delay = 1
                    pending = route_message(message, metrics)
                    if pending is not None:
                        if pending.cursor is not None and pending.cursor > (checkpoint.cursor or 0):
                            prom.CHECKPOINT_INPUT.inc()
                        if queue.full():
                            with prom.BACKPRESSURE.time():
                                await queue.put(pending)
                        else:
                            queue.put_nowait(pending)
                        prom.update_queue(queue)

        except (WebSocketException, OSError, TimeoutError) as exc:
            logger.warning("Jetstream disconnected (%s)", type(exc).__name__)
        finally:
            prom.CONNECTED.set(0)

        # Finish the previous connection's accepted work before choosing a cursor.
        await queue.join()
        metrics.reconnections += 1
        logger.info("Reconnecting in %d seconds", retry_delay)
        await asyncio.sleep(retry_delay)
        prom.RECONNECTS.inc()
        retry_delay = min(retry_delay * 2, 60)


async def deliver(producer, batch, metrics):
    def delivery_finished(future, item, started, destination):
        if future.cancelled():
            return
        prom.PUBLISH_LATENCY.labels(destination).observe(time.monotonic() - started)
        if future.exception() is not None:
            prom.PUBLISH_FAILURES.labels("ack").inc()
            return
        prom.ACKS.labels(destination).inc()
        if destination == "raw":
            metrics.record_published(item.received_at)

    pending = batch
    for attempt in range(PUBLISH_ATTEMPTS):
        failed = []
        sends = []
        async with asyncio.timeout(PUBLISH_TIMEOUT):
            for item in pending:
                started = time.monotonic()
                destination = "raw" if item.topic == RAW_TOPIC else "dlq"
                try:
                    future = await producer.send(item.topic, value=item.value, key=item.key)
                except KafkaError as exc:
                    prom.PUBLISH_LATENCY.labels(destination).observe(time.monotonic() - started)
                    prom.PUBLISH_FAILURES.labels("enqueue").inc()
                    failed.append(item)
                    logger.warning("Kafka enqueue failed (%s)", type(exc).__name__)
                else:
                    sends.append((item, future))
                    future.add_done_callback(
                        lambda done, record=item, start=started, label=destination:
                        delivery_finished(done, record, start, label)
                    )

            results = await asyncio.gather(
                *(future for _, future in sends), return_exceptions=True,
            )
            for (item, _), result in zip(sends, results):
                if isinstance(result, KafkaError):
                    failed.append(item)
                    logger.warning("Kafka delivery failed (%s)", type(result).__name__)
                elif isinstance(result, BaseException):
                    raise result

        if not failed:
            return
        metrics.failed += len(failed)
        pending = failed
        if attempt + 1 < PUBLISH_ATTEMPTS:
            await asyncio.sleep(2**attempt)

    raise RuntimeError("Kafka retry limit reached; restart to replay from the durable checkpoint")


async def publish_events(queue, producer, metrics, checkpoint):
    while True:
        batch = [await queue.get()]
        while len(batch) < BATCH_SIZE:
            try:
                batch.append(queue.get_nowait())
            except asyncio.QueueEmpty:
                break

        prom.update_queue(queue)
        try:
            await deliver(producer, batch, metrics)
        except TimeoutError:
            prom.PUBLISH_FAILURES.labels("timeout").inc()
            raise
        cursor = max((item.cursor for item in batch if item.cursor is not None), default=None)
        previous = checkpoint.cursor
        try:
            await asyncio.to_thread(checkpoint.advance, cursor)
        except Exception:
            prom.CHECKPOINT_FAILURES.inc()
            raise
        if checkpoint.cursor != previous:
            prom.CHECKPOINT.set(checkpoint.cursor / 1_000_000)
            prom.CHECKPOINT_WRITES.inc()
        for _ in batch:
            queue.task_done()


async def report_metrics(queue, metrics):
    while True:
        await asyncio.sleep(REPORT_INTERVAL)
        metrics.report(queue.qsize())


async def drain(queue, publisher):
    joined = asyncio.create_task(queue.join())
    try:
        done, _ = await asyncio.wait(
            (joined, publisher), timeout=DRAIN_TIMEOUT, return_when=asyncio.FIRST_COMPLETED,
        )
        if publisher in done:
            publisher.result()
        if joined not in done:
            logger.warning("Shutdown drain timed out; restart to replay from the durable checkpoint")
    finally:
        joined.cancel()
        await asyncio.gather(joined, return_exceptions=True)


async def ingest(stop=None):
    checkpoint = Checkpoint(CHECKPOINT_PATH)
    queue = asyncio.Queue(maxsize=QUEUE_SIZE)
    prom.CHECKPOINT.set((checkpoint.cursor or 0) / 1_000_000)
    prom.QUEUE_CAPACITY.set(QUEUE_SIZE)
    prom.update_queue(queue)
    metrics = IngestionMetrics()
    producer = create_producer()
    tasks = []
    try:
        await producer.start()
        receiver = asyncio.create_task(receive_events(queue, metrics, checkpoint))
        publisher = asyncio.create_task(publish_events(queue, producer, metrics, checkpoint))
        reporter = asyncio.create_task(report_metrics(queue, metrics))
        tasks = [receiver, publisher, reporter]
        if stop is not None:
            tasks.append(asyncio.create_task(stop.wait()))

        try:
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
        finally:
            receiver.cancel()
            await asyncio.gather(receiver, return_exceptions=True)
            if not publisher.done():
                await drain(queue, publisher)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        try:
            await asyncio.wait_for(producer.stop(), STOP_TIMEOUT)
        except TimeoutError:
            logger.warning("Kafka producer stop timed out")
        metrics.report(queue.qsize())


async def main():
    await asyncio.to_thread(serve)
    # asyncio.run handles Ctrl+C on Windows and Unix by cancelling the main task.
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    try:
        loop.add_signal_handler(signal.SIGTERM, stop.set)
    except NotImplementedError:
        await ingest()
    else:
        try:
            await ingest(stop)
        finally:
            loop.remove_signal_handler(signal.SIGTERM)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Stopped by user")
