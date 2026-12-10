import asyncio
import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch
from urllib.parse import parse_qs, urlsplit

from aiokafka.errors import KafkaError

for key, value in {
    "JETSTREAM_URL": "ws://localhost/subscribe",
    "KAFKA_BOOTSTRAP_SERVERS": "localhost:9092",
    "KAFKA_RAW_TOPIC": "test.raw",
    "KAFKA_DLQ_TOPIC": "test.dlq",
}.items():
    os.environ.setdefault(key, value)

from ingestor import main
from ingestor.checkpoint import Checkpoint, replay_url
from ingestor.metrics import IngestionMetrics


CURSOR = 1_725_519_626_134_432


def post(**fields):
    return {
        "did": "did:plc:synthetic",
        "kind": "commit",
        "time_us": CURSOR,
        "commit": {
            "collection": "app.bsky.feed.post",
            "operation": "create",
            "rkey": "synthetic",
            "record": {"text": "synthetic test"},
        },
    } | fields


class CheckpointTests(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory(dir="."))
        self.path = Path(directory) / "test.checkpoint.json"

    def test_round_trip_does_not_regress(self):
        checkpoint = Checkpoint(self.path)
        self.assertIsNone(checkpoint.cursor)
        checkpoint.advance(CURSOR)
        checkpoint.advance(CURSOR - 1)
        self.assertEqual(Checkpoint(self.path).cursor, CURSOR)

    def test_corrupt_checkpoint_fails_closed(self):
        for contents in ("{", '{"time_us": true}', "{}", '{"time_us": -1}'):
            with self.subTest(contents=contents):
                self.path.write_text(contents, encoding="utf-8")
                with self.assertRaises(ValueError):
                    Checkpoint(self.path)

    def test_transient_replace_lock(self):
        replace = os.replace

        def replace_after_lock(source, destination):
            if mock_replace.call_count == 1:
                raise PermissionError("sharing violation")
            replace(source, destination)

        with patch("ingestor.checkpoint.os.replace", side_effect=replace_after_lock) as mock_replace:
            with patch("ingestor.checkpoint.time.sleep"):
                Checkpoint(self.path).advance(CURSOR)
        self.assertEqual(mock_replace.call_count, 2)
        self.assertEqual(list(self.path.parent.iterdir()), [self.path])
        self.assertEqual(Checkpoint(self.path).cursor, CURSOR)

    def test_replace_failure_keeps_previous_checkpoint(self):
        checkpoint = Checkpoint(self.path)
        checkpoint.advance(CURSOR)
        with patch("ingestor.checkpoint.os.replace", side_effect=PermissionError) as replace:
            with patch("ingestor.checkpoint.time.sleep"), self.assertRaises(PermissionError):
                checkpoint.advance(CURSOR + 1)
        self.assertEqual(replace.call_count, 6)
        self.assertEqual(checkpoint.cursor, CURSOR)
        self.assertEqual(Checkpoint(self.path).cursor, CURSOR)
        self.assertEqual(list(self.path.parent.iterdir()), [self.path])

    def test_replay_url_preserves_repeated_filters_and_replaces_cursor(self):
        url = "wss://localhost/subscribe?wantedDids=a&wantedDids=b&cursor=1"
        self.assertEqual(replay_url(url, None, 5_000_000), url)
        query = parse_qs(urlsplit(replay_url(url, CURSOR, 5_000_000)).query)
        self.assertEqual(query, {"wantedDids": ["a", "b"], "cursor": [str(CURSOR - 5_000_000)]})


class RoutingTests(unittest.TestCase):
    def test_source_timestamp_can_be_ahead_of_the_local_clock(self):
        cursor = time.time_ns() // 1000 + 10_000_000
        event = main.route_message(json.dumps(post(time_us=cursor)), IngestionMetrics())
        self.assertEqual((event.topic, event.cursor), (main.RAW_TOPIC, cursor))

    def test_posts_control_events_and_malformed_frames(self):
        metrics = IngestionMetrics()
        raw = main.route_message(json.dumps(post()), metrics)
        self.assertEqual((raw.topic, raw.key, raw.cursor), (main.RAW_TOPIC, raw.value["did"], CURSOR))
        self.assertIsNone(main.route_message('{"kind":"identity"}', metrics))

        invalid_post = post()
        invalid_post["commit"]["record"]["facets"] = [None]
        for message, cursor in [(b"\xff", None), ("[]", None), ("NaN", None),
                                (json.dumps(post(time_us=True)), None),
                                (json.dumps(invalid_post), CURSOR)]:
            with self.subTest(message=message):
                dlq = main.route_message(message, metrics)
                self.assertEqual(dlq.topic, main.DLQ_TOPIC)
                self.assertEqual(dlq.cursor, cursor)
                self.assertIn("raw_message", dlq.value)
        self.assertEqual((metrics.received, metrics.skipped, metrics.malformed), (7, 1, 5))


class IngestionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory(dir="."))
        self.path = Path(directory) / "test.checkpoint.json"
        self.checkpoint = Checkpoint(self.path)
        self.queue = asyncio.Queue(maxsize=2)
        self.metrics = IngestionMetrics()
        self.producer = AsyncMock()

    def ack(self, error=None):
        future = asyncio.get_running_loop().create_future()
        if error is None:
            future.set_result(object())
        else:
            future.set_exception(error)
        return future

    def put(self, event):
        self.queue.put_nowait(main.route_message(json.dumps(event), self.metrics))

    async def stop_task(self, task):
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    async def test_partial_failure_retries_only_failed_and_waits_for_dlq_ack(self):
        self.put(post())
        self.put(post(time_us=CURSOR + 1, commit=None))
        last_ack = asyncio.get_running_loop().create_future()
        retry_started = asyncio.Event()

        async def send(topic, **kwargs):
            if self.producer.send.await_count == 3:
                retry_started.set()
                return last_ack
            return self.ack(KafkaError() if topic == main.DLQ_TOPIC else None)

        self.producer.send.side_effect = send
        publisher = asyncio.create_task(
            main.publish_events(self.queue, self.producer, self.metrics, self.checkpoint)
        )
        self.addAsyncCleanup(self.stop_task, publisher)
        with patch.object(main.asyncio, "sleep", new=AsyncMock()):
            await asyncio.wait_for(retry_started.wait(), 2)
        self.assertFalse(self.path.exists())
        last_ack.set_result(object())
        await asyncio.wait_for(self.queue.join(), 2)
        self.assertEqual(Checkpoint(self.path).cursor, CURSOR + 1)
        self.assertEqual([call.args[0] for call in self.producer.send.await_args_list],
                         [main.RAW_TOPIC, main.DLQ_TOPIC, main.DLQ_TOPIC])

    async def test_retry_exhaustion_keeps_checkpoint_and_blocks_later_batch(self):
        failed = main.prom.PUBLISH_FAILURES.labels("enqueue")
        attempts = failed._value.get()
        self.checkpoint.advance(CURSOR - 1)
        self.put(post())
        self.put(post(time_us=CURSOR + 1))
        self.producer.send.side_effect = KafkaError()
        with patch.object(main, "BATCH_SIZE", 1), patch.object(main, "PUBLISH_ATTEMPTS", 2):
            with patch.object(main.asyncio, "sleep", new=AsyncMock()), self.assertRaises(RuntimeError):
                await main.publish_events(self.queue, self.producer, self.metrics, self.checkpoint)
        self.assertEqual(Checkpoint(self.path).cursor, CURSOR - 1)
        self.assertEqual(self.queue.qsize(), 1)
        self.assertEqual(self.producer.send.await_count, 2)
        self.assertEqual(failed._value.get() - attempts, 2)

    async def test_checkpoint_failure_is_visible_after_kafka_ack(self):
        self.checkpoint.advance(CURSOR - 1)
        self.put(post())
        self.producer.send.return_value = self.ack()
        failure_before = main.prom.CHECKPOINT_FAILURES._value.get()
        ack_before = main.prom.ACKS.labels("raw")._value.get()
        with (
            patch.object(self.checkpoint, "advance", side_effect=OSError("fixture write failed")),
            self.assertRaises(OSError),
        ):
            await main.publish_events(self.queue, self.producer, self.metrics, self.checkpoint)
        self.assertEqual(Checkpoint(self.path).cursor, CURSOR - 1)
        self.assertEqual(main.prom.CHECKPOINT_FAILURES._value.get() - failure_before, 1)
        self.assertEqual(main.prom.ACKS.labels("raw")._value.get() - ack_before, 1)

    async def test_reconnect_waits_for_ack_and_replays_overlap(self):
        self.checkpoint.advance(CURSOR - 1)
        connections = []
        ack = asyncio.get_running_loop().create_future()
        send_started = asyncio.Event()

        async def send(*args, **kwargs):
            send_started.set()
            return ack

        self.producer.send.side_effect = send

        class Socket:
            async def __aenter__(self):
                return self.frames()

            async def __aexit__(self, *exc):
                pass

            async def frames(self):
                yield json.dumps(post())

        def connect(url, **kwargs):
            connections.append(parse_qs(urlsplit(url).query)["cursor"][0])
            if len(connections) > 1:
                raise AssertionError("observed replay")
            return Socket()

        with (
            patch.object(main, "JETSTREAM_URL", "ws://localhost/subscribe"),
            patch.object(main, "REPLAY_OVERLAP_US", 5_000_000),
            patch.object(main.websockets, "connect", side_effect=connect),
            patch.object(main.asyncio, "sleep", new=AsyncMock()),
        ):
            receiver = asyncio.create_task(main.receive_events(self.queue, self.metrics, self.checkpoint))
            publisher = asyncio.create_task(
                main.publish_events(self.queue, self.producer, self.metrics, self.checkpoint)
            )
            self.addAsyncCleanup(self.stop_task, receiver)
            self.addAsyncCleanup(self.stop_task, publisher)
            await asyncio.wait_for(send_started.wait(), 2)
            self.assertEqual(len(connections), 1)
            self.assertEqual(Checkpoint(self.path).cursor, CURSOR - 1)
            ack.set_result(object())
            with self.assertRaisesRegex(AssertionError, "observed replay"):
                await asyncio.wait_for(receiver, 2)
            with self.assertRaisesRegex(AssertionError, "observed replay"):
                await main.receive_events(self.queue, self.metrics, Checkpoint(self.path))
        self.assertEqual(connections, [
            str(CURSOR - 1 - 5_000_000), str(CURSOR - 5_000_000), str(CURSOR - 5_000_000),
        ])

    async def test_shutdown_drains_accepted_work(self):
        stop = asyncio.Event()
        ack = asyncio.get_running_loop().create_future()

        async def receive(queue, metrics, checkpoint):
            await queue.put(main.route_message(json.dumps(post()), metrics))
            stop.set()
            await asyncio.Future()

        async def send(*args, **kwargs):
            asyncio.get_running_loop().call_later(0.01, ack.set_result, object())
            return ack

        self.producer.send.side_effect = send
        with (
            patch.object(main, "CHECKPOINT_PATH", self.path),
            patch.object(main, "create_producer", return_value=self.producer),
            patch.object(main, "receive_events", side_effect=receive),
        ):
            await asyncio.wait_for(main.ingest(stop), 2)
        self.assertEqual(Checkpoint(self.path).cursor, CURSOR)
        self.producer.stop.assert_awaited_once()
