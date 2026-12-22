"""Opt-in live Structured Streaming tests. Run inside the Spark Compose image."""
import os
import unittest


@unittest.skipUnless(os.getenv("RUN_SPARK_INTEGRATION") == "1", "requires Spark Compose image and live services")
class SparkIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def test_live_windowing_state_recovery_and_sink_replay(self):
        import asyncio
        import json
        import tempfile
        from datetime import UTC, datetime, timedelta
        from pathlib import Path
        from unittest.mock import patch

        from pyspark.errors import StreamingQueryException

        from processor.ownership import WRITER_LOCK
        from processor.transformations import transform_event
        from spark_streaming.fixtures import event, namespace
        from spark_streaming.main import Settings, session, start_query
        from spark_streaming.sink import open_sink, write_rows

        def payload(value):
            return json.dumps(value).encode()

        async with namespace("spark_test") as (name, database, producer):
            with tempfile.TemporaryDirectory(dir="/spark-data") as checkpoint:
                settings = Settings(os.environ["KAFKA_BOOTSTRAP_SERVERS"], name, Path(checkpoint),
                                    60, 300, 2, 100, 1000, "earliest")
                with patch.dict(os.environ, {"ANALYTICS_SCHEMA": name}), open_sink() as sink:
                    self.assertFalse(await database.fetchval(WRITER_LOCK))
                    settings.verify_checkpoint(sink)
                    spark = session(settings)
                    origin = datetime.now(UTC).replace(second=0, microsecond=0) - timedelta(minutes=20)
                    first = event(1, origin + timedelta(seconds=59, microseconds=999999))
                    first["commit"]["record"]["tags"] += [42, False, None]
                    first["commit"]["record"]["langs"] += [42, False, None, "\u0130"]
                    first["commit"]["record"]["facets"][0]["features"].append(
                        {"$type": "app.bsky.richtext.facet#tag", "tag": 42}
                    )
                    next_minute = event(138, origin + timedelta(minutes=1))
                    invalid = dict(first, time_us="bad")
                    wrong_kind = dict(first, kind="identity")
                    advances = event(2, origin + timedelta(minutes=5))
                    late = event(3, origin + timedelta(seconds=1))
                    recovered = event(4, origin + timedelta(minutes=5, seconds=1))

                    async def send(*values):
                        for value in values:
                            await producer.send_and_wait(name, value if isinstance(value, bytes) else payload(value))

                    async def drain(*values):
                        await send(*values)
                        await asyncio.wait_for(asyncio.to_thread(query.processAllAvailable), 70)

                    query = None
                    try:
                        await send(first, next_minute, invalid, wrong_kind, b"{")
                        query = start_query(spark, settings, sink)
                        await asyncio.wait_for(asyncio.to_thread(query.processAllAvailable), 70)
                        self.assertEqual(await database.fetchval("SELECT count(*) FROM processed_events"), 2)
                        self.assertEqual(await database.fetchval("SELECT count(*) FROM post_counts"), 2)
                        self.assertEqual(await database.fetchval("SELECT count(DISTINCT did) FROM active_users"), 1)
                        self.assertEqual(await database.fetchval("SELECT count(*) FROM active_users"), 2)
                        expected = transform_event(first)
                        self.assertEqual([row["hashtag"] for row in await database.fetch(
                            "SELECT hashtag FROM hashtag_counts WHERE window_start=$1 ORDER BY hashtag", origin
                        )], expected["hashtags"])
                        self.assertEqual([row["language"] for row in await database.fetch(
                            "SELECT language FROM language_counts WHERE window_start=$1 ORDER BY language", origin
                        )], expected["languages"])

                        await drain(first)
                        self.assertTrue(any(
                            state["customMetrics"].get("numDroppedDuplicateRows", 0) > 0
                            for progress in query.recentProgress for state in progress["stateOperators"]
                        ))
                        await drain(advances)
                        await drain(late)
                        self.assertTrue(any(
                            state["numRowsDroppedByWatermark"] > 0
                            for progress in query.recentProgress for state in progress["stateOperators"]
                        ))
                        self.assertEqual(await database.fetchval("SELECT count(*) FROM processed_events"), 3)
                        query.stop()
                        await send(recovered)
                        settings.verify_checkpoint(sink)

                        def fail_after_commit(conn, rows, **kwargs):
                            _, accepted = write_rows(conn, rows, **kwargs)
                            if accepted:
                                raise RuntimeError("Injected failure after PostgreSQL commit")
                            return 0, 0

                        with patch("spark_streaming.main.write_rows", fail_after_commit):
                            query = start_query(spark, settings, sink)
                            with self.assertRaisesRegex(StreamingQueryException, "Injected failure after PostgreSQL commit"):
                                await asyncio.wait_for(asyncio.to_thread(query.processAllAvailable), 70)
                        self.assertEqual(await database.fetchval("SELECT count(*) FROM processed_events"), 4)
                        query.stop()
                        query = start_query(spark, settings, sink)
                        await asyncio.wait_for(asyncio.to_thread(query.processAllAvailable), 70)
                        self.assertEqual(await database.fetchval("SELECT count(*) FROM processed_events"), 4)
                        self.assertEqual(sum(row["numInputRows"] for row in query.recentProgress), 1)

                        replay = dict(transform_event(recovered), partition=0, offset=8)
                        self.assertEqual(write_rows(sink, [replay, replay]), (2, 0))
                        self.assertEqual(await database.fetchval("SELECT sum(post_count) FROM post_counts"), 4)
                        self.assertEqual(await database.fetchval("SELECT count(DISTINCT did) FROM active_users"), 3)
                        mixed = [dict(recovered, source=s, schema_version=1, event_type="comment",
                                      did=s+":42", commit=dict(recovered["commit"], collection="ts.comment", rkey="42"))
                                 for s in ("github", "hackernews")]
                        await drain(*mixed, *mixed)
                        self.assertEqual(dict(await database.fetch("SELECT source,n FROM ts_source_minutes")),
                                         {"github": 1, "hackernews": 1})
                        self.assertEqual(await database.fetchval("SELECT sum(post_count) FROM post_counts"), 6)
                    finally:
                        if query is not None:
                            query.stop()
                        spark.stop()

    async def test_processor_handoff_and_transaction_rollback(self):
        from datetime import UTC, datetime, timedelta
        from unittest.mock import patch

        from psycopg.errors import NotNullViolation

        from processor.database import create_pool, process_batch
        from processor.ownership import WRITER_BUSY
        from processor.transformations import transform_event
        from spark_streaming.fixtures import event, namespace
        from spark_streaming.sink import open_sink, write_rows

        stamp = datetime.now(UTC).replace(second=0, microsecond=0)
        first = transform_event(event(0, stamp))
        second = transform_event(event(137, stamp + timedelta(minutes=1)))
        third = transform_event(event(1, stamp))
        async with namespace("spark_handoff") as (name, db, _):
            with patch.dict(os.environ, {"ANALYTICS_SCHEMA": name}):
                async with await create_pool() as baseline:
                    self.assertEqual(await process_batch(baseline, [first]), (1, 0))
                    with open_sink() as sink:
                        with self.assertRaisesRegex(RuntimeError, WRITER_BUSY):
                            await process_batch(baseline, [second])
                        self.assertEqual(write_rows(sink, [
                            dict(first, partition=0, offset=0), dict(second, partition=0, offset=1),
                        ]), (2, 1))
                        with self.assertRaises(NotNullViolation):
                            write_rows(sink, [dict(third, languages=[None], partition=0, offset=2)])
                        self.assertEqual(await db.fetchval("SELECT count(*) FROM processed_events"), 2)
                        self.assertEqual(await db.fetchval("SELECT sum(post_count) FROM post_counts"), 2)
                    self.assertEqual(await process_batch(baseline, [second, third]), (1, 1))
                    self.assertEqual(await db.fetchval("SELECT sum(post_count) FROM post_counts"), 3)
                    self.assertEqual(await db.fetchval("SELECT count(*) FROM active_users"), 3)
                    self.assertEqual(await db.fetchval("SELECT count(DISTINCT did) FROM active_users"), 2)
