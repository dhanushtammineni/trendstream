import json
import os
import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import asyncpg
import httpx

from archive.writer import write_batch
from ingestor.poll import Poller, normalize
from intelligence.matching import decode_event
from processor.database import process_batch_on_connection
from processor.retention import cycle, files, export_day
from processor.transformations import transform_event, normalized_event
from semantic.worker import decode_post
from spark_streaming.fixtures import event


STAMP = datetime(2026, 1, 31, 22, 30, tzinfo=UTC)
HN = dict(id=42, time=int(STAMP.timestamp()), type="comment", by="7", parent=9,
          text="<p>Transit &amp; #rail</p>")
GH = dict(id=42, created_at="2026-01-31T22:30:00Z", user={"id": 7}, title="Transit",
          html_url="https://github.com/example/test/issues/1")


def fixtures():
    return [event(42, STAMP), normalize("hackernews", HN), normalize("github", GH, "example/test")]


class ConnectorTests(unittest.IsolatedAsyncioTestCase):
    def test_identity_and_provenance(self):
        posts = list(map(decode_event, fixtures()))
        self.assertEqual(len({p.event_id for p in posts}), 3)
        self.assertEqual(posts[0].event_id, "did:plc:synthetic42:app.bsky.feed.post:42")
        self.assertEqual(posts[1].text, "Transit & #rail")
        self.assertNotEqual(posts[1].author, posts[2].author)
        for post, raw in zip(posts, fixtures()):
            view = normalized_event(raw, 12345)
            self.assertEqual(view["source"],post.source)
            self.assertEqual(view["source_url"],post.url)
            self.assertEqual(view["schema_version"],1)
            self.assertIsNotNone(view["ingested_us"])
            self.assertEqual(post.event_id, transform_event(raw)["event_id"])
            self.assertEqual(post.event_id, decode_post(json.dumps(raw).encode()).event_id)
        self.assertIsNone(posts[2].language)
        self.assertIsNone(normalize("hackernews", dict(HN, dead=True)))
        self.assertEqual(normalize("github", dict(GH, pull_request={}), "a/b")["event_type"], "pull")

    async def test_hn_failure_and_restart(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            send = AsyncMock(side_effect=TimeoutError())
            p = Poller("hackernews", None, send, root, 1)
            p.get = AsyncMock(side_effect=[42, HN])
            with self.assertRaises(TimeoutError):
                await p.hn()
            p = Poller("hackernews", None, AsyncMock(), root, 1)
            self.assertEqual(p.state["last"], 41)
            p.get = AsyncMock(side_effect=[42, None, 42, HN, 43, dict(id=43, deleted=True)])
            with self.assertRaises(RuntimeError):
                await p.hn()
            await p.hn()
            await p.hn()
            self.assertEqual(p.state["last"], 43)
            p.publish.assert_awaited_once()

    async def test_github_pages_and_dlq(self):
        with tempfile.TemporaryDirectory() as folder:
            p = Poller("github", None, AsyncMock(), Path(folder), 2)
            p.get = AsyncMock(side_effect=[[GH, GH], [{}], []])
            await p.github("example/test", "issues")
            self.assertEqual(p.publish.await_count, 2)
            self.assertTrue(p.publish.await_args.args[0])
            self.assertEqual(p.get.await_args.args[1]["page"], 2)
            saved = p.state["example/test/issues"]
            await p.github("example/test", "issues")
            self.assertEqual(p.get.await_args.args[1]["since"], saved)

    async def test_offset_gate(self):
        from aiokafka import TopicPartition
        from processor.recovery import check_groups
        tp = TopicPartition("raw",0)
        with patch.dict(os.environ, KAFKA_BOOTSTRAP_SERVERS="localhost", KAFKA_RAW_TOPIC="raw",
                        RETENTION_GROUPS="synthetic"), patch("processor.recovery.AIOKafkaConsumer") as consumer, \
                patch("processor.recovery.AIOKafkaAdminClient") as admin:
            consumer.return_value = AsyncMock()
            admin.return_value = AsyncMock()
            admin.return_value.describe_topics.return_value = [{"partitions":[{"partition":0}]}]
            consumer.return_value.beginning_offsets.return_value = {tp:5}
            consumer.return_value.end_offsets.return_value = {tp:10}
            consumer.return_value.offsets_for_times.return_value = {tp:SimpleNamespace(offset=9)}
            for offset in (2,7,10):
                admin.return_value.list_consumer_group_offsets.return_value = {tp:SimpleNamespace(offset=offset)}
                if offset < 9:
                    with self.assertRaises(RuntimeError):
                        await check_groups()
                else:
                    await check_groups()

    async def test_rate_limit(self):
        with tempfile.TemporaryDirectory() as folder, patch("ingestor.poll.asyncio.sleep", new_callable=AsyncMock) as sleep:
            client = AsyncMock()
            request = httpx.Request("GET", "https://api.github.com")
            client.get.side_effect = [httpx.Response(429, headers={"Retry-After": "80"}, request=request),
                                      httpx.Response(200, json=[], request=request)]
            p = Poller("github", client, AsyncMock(), Path(folder))
            self.assertEqual(await p.get(str(request.url)), [])
            self.assertGreater(sleep.await_args.args[0], 70)


@unittest.skipUnless(os.getenv("INTELLIGENCE_TEST_DATABASE_URL"), "isolated PostgreSQL required")
class LifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.db = c = await asyncpg.connect(os.environ["INTELLIGENCE_TEST_DATABASE_URL"])
        self.addAsyncCleanup(c.close)
        schema = "m11_" + uuid4().hex
        await c.execute(f"CREATE SCHEMA {schema}; SET search_path TO {schema}")
        self.addAsyncCleanup(c.execute, f"DROP SCHEMA {schema} CASCADE")
        await c.execute("""CREATE TABLE semantic_embeddings(occurred_at timestamptz);
            CREATE TABLE semantic_topic_runs(run_id bigint, window_start timestamptz);
            CREATE TABLE semantic_topics(run_id bigint,member_count integer);""")
        for name in ("sql/migrations/002_intelligence.sql", "intelligence/003_signals.sql"):
            await c.execute(Path(name).read_text())
        init = Path("sql/init.sql").read_text()
        await c.execute(init.split("-- M11")[0])
        await c.execute("INSERT INTO processed_events(event_id) VALUES('legacy')")
        for _ in range(2):
            await c.execute(init)
            await c.execute(Path("sql/migrations/004_history.sql").read_text())
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)

    async def test_expire_and_replay(self):
        c = self.db
        data = fixtures()
        rows = list(map(transform_event, data))
        self.assertEqual(await process_batch_on_connection(c, rows*2), (3, 3))
        await c.execute('UPDATE processed_events SET processed_at=$1', STAMP)
        write_batch([SimpleNamespace(value=x, partition=0, offset=i) for i,x in enumerate(data)], self.root)
        now = STAMP + timedelta(hours=25)
        self.assertFalse(list(files(self.root, STAMP, 1)))
        preview = await cycle(c, self.root, now)
        self.assertEqual(preview["files"], 1)
        self.assertEqual(await c.fetchval("SELECT count(*) FROM active_users"), 3)
        await cycle(c, self.root, now, apply=True, archive=True)
        self.assertFalse(list(self.root.rglob("*.parquet")))
        self.assertEqual(await c.fetchval("SELECT count(*) FROM active_users"), 0)
        await cycle(c, self.root, now + timedelta(days=10), apply=True)
        self.assertEqual(await c.fetchval("SELECT count(*) FROM processed_events WHERE event_minute IS NOT NULL"), 0)
        self.assertEqual(await process_batch_on_connection(c, rows), (0, 3))
        self.assertEqual(await c.fetchval("SELECT rejected FROM ts_lifecycle"), 3)
        self.assertEqual(dict(await c.fetch("SELECT grain,sum(n) FROM ts_history WHERE metric='events' GROUP BY grain")),
                         {"day": 3, "hour": 3, "month": 3})
        await cycle(c, self.root, now + timedelta(days=100), apply=True)
        self.assertEqual(await c.fetchval("SELECT sum(n) FROM ts_history WHERE metric='events'"), 6)


    async def test_pending_sentiment_late_correction_and_export(self):
        from intelligence.config import Watchlist, AnalyticsQuery
        from intelligence.store import BatchWriter, create_project, save_watchlist, revision_config
        from intelligence.analytics import snapshot
        from intelligence.sentiment import process
        from dashboard.intelligence_api import history
        c = self.db
        project = await create_project(c, "Example")
        watchlist = Watchlist(name="Travel", entities=[dict(
            name="Transit", key="rail", rules=[dict(phrase="Transit")])])
        saved = await save_watchlist(c, watchlist, project_id=project)
        rid = saved["revision_id"]
        revision = await revision_config(c, saved["id"])
        writer = BatchWriter()
        data = fixtures()
        data[0]["commit"]["record"]["langs"] = ["en"]
        posts = list(map(decode_event, data))
        self.assertEqual(await writer.write(c, posts[:2], revision_id=rid), (2,0))
        await c.execute("INSERT INTO semantic_embeddings VALUES($1)", STAMP)
        now = STAMP + timedelta(hours=25)
        result = await cycle(c, self.root, now, apply=True)
        self.assertTrue(result["pending"])
        self.assertEqual(await c.fetchval("SELECT count(*) FROM bi_posts"), 2)
        self.assertEqual(await writer.write(c, posts, revision_id=rid), (1,2))
        self.assertEqual(await process(c, lambda texts: [[0.,0.,1.] for t in texts], 8), 3)
        query = AnalyticsQuery(start=STAMP-timedelta(minutes=30), end=STAMP+timedelta(minutes=30),
                               entities=["rail"], source="github")
        recent = await snapshot(c, revision, query)
        self.assertEqual(recent["total_mentions"], 1)
        self.assertEqual(recent["posts"][0]["source"], "github")
        self.assertEqual(recent["sentiment"]["classified"], 0)
        with patch("processor.retention.VERIFY", "SELECT false WHERE $1::timestamptz<$2::timestamptz"):
            with self.assertRaises(RuntimeError):
                await cycle(c, self.root, now, apply=True)
        self.assertEqual(await c.fetchval("SELECT count(*) FROM ts_history"), 0)
        await cycle(c, self.root, now, apply=True)
        for table in ("bi_posts","bi_matches","bi_sentiment","semantic_embeddings"):
            self.assertEqual(await c.fetchval("SELECT count(*) FROM " + table), 0)
        self.assertEqual(await writer.write(c, posts, revision_id=rid), (0,0))
        self.assertEqual(await c.fetchval("SELECT sum(positive) FROM ts_history WHERE grain='day'"), 1)
        await export_day(c, self.root)
        await export_day(c, self.root)
        self.assertEqual(len(list(self.root.glob("*.csv"))), 1)
        cache = SimpleNamespace(get=AsyncMock(return_value=None), set=AsyncMock())
        request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(analytics=SimpleNamespace(redis=cache))))
        for source, expected in [("all",3),("github",1)]:
            result = await history(request, c, query.start, query.end, "hour", source, rid)
            self.assertEqual(sum(row["n"] for row in result["rows"]),expected)
        self.assertEqual(len({call.args[0] for call in cache.get.await_args_list}),2)

    async def test_spark_sql_and_filtered_counts(self):
        # Execute the real sink statements without starting a JVM or a Kafka service.
        from dashboard.analytics import filtered
        import sys
        import runpy
        with patch.dict(sys.modules, psycopg=SimpleNamespace()):
            sink = runpy.run_path("spark_streaming/sink.py")
        c = self.db
        await c.execute(sink["CREATE_STAGE"])
        rows = list(map(transform_event, fixtures()))
        async with c.transaction():
            for i, row in enumerate(rows):
                await c.execute("""
                    INSERT INTO spark_contributions VALUES($1,$2,$3,$4,$5,0,$6,1)
                """, row["event_id"],row["window_start"],row["did"],row["hashtags"],row["languages"],i)
            self.assertEqual(len(await c.fetchval(sink["MERGE"])), 3)
            self.assertIsNone(await c.fetchval(sink["MERGE"]))
        self.assertEqual(await process_batch_on_connection(c, rows), (0,3))
        for source in ("github","hackernews","bluesky"):
            posts, authors, tags, langs = await filtered(c, STAMP, STAMP+timedelta(minutes=1),source)
            self.assertEqual(sum(row[1] for row in posts), 1)
            self.assertEqual(authors, 1)
            self.assertEqual(dict(langs), {"unknown":1})
            self.assertEqual(dict(tags).get("rail"), None if source=="github" else 1)

    async def test_adjacent_hours_and_month_boundary(self):
        c = self.db
        stamps = [STAMP, STAMP+timedelta(hours=1), STAMP+timedelta(hours=2)]
        await process_batch_on_connection(c,[transform_event(event(i,stamp)) for i,stamp in enumerate(stamps)])
        for _ in range(4):
            await cycle(c, self.root, STAMP+timedelta(hours=29), apply=True)
        for grain, expected in [("hour",[1,1,1]),("day",[2,1]),("month",[2,1])]:
            rows = await c.fetch("SELECT n FROM ts_history WHERE metric='events' AND grain=$1 ORDER BY bucket",grain)
            self.assertEqual([r[0] for r in rows],expected)

    async def test_competing_retention_lease(self):
        other = await asyncpg.connect(os.environ["INTELLIGENCE_TEST_DATABASE_URL"])
        try:
            async with other.transaction():
                await other.execute("SELECT pg_advisory_xact_lock(2140083011)")
                with self.assertRaisesRegex(RuntimeError, "another retention"):
                    await cycle(self.db, self.root, STAMP, apply=True)
        finally:
            await other.close()

    async def test_source_anomaly_requires_observations(self):
        from intelligence.anomalies import source_alerts
        from intelligence.config import Watchlist
        from intelligence.store import BatchWriter, create_project, save_watchlist
        c = self.db
        project = await create_project(c, "Example")
        saved = await save_watchlist(c, Watchlist(name="Travel", entities=[dict(
            name="Transit", key="rail", rules=[dict(phrase="Transit")])]), project_id=project)
        rid = saved["revision_id"]
        start = STAMP.replace(minute=0)
        posts = []
        for i in range(7):
            for j in range(32 if i==6 else 4):
                stamp = start+timedelta(hours=i, minutes=(j%4)*15)
                posts.append(decode_event(normalize("hackernews", dict(HN,id=100*i+j+1,time=int(stamp.timestamp())))))
            await c.execute("""
                INSERT INTO ts_source_minutes SELECT $1::timestamptz+interval '15 minutes'*n,'hackernews',1
                FROM generate_series(0,3) n
            """, start+timedelta(hours=i))
        await BatchWriter().write(c, posts, revision_id=rid)
        live = {"effective_at":start,"next_effective_at":None}
        args = (c,rid,{"rail":"focal"},live,start,start+timedelta(hours=6),start+timedelta(hours=7),6,3,3.5)
        self.assertEqual(await source_alerts(*args),(1,0))
        self.assertEqual(await source_alerts(*args),(0,0))
        await c.execute("DELETE FROM ts_source_minutes WHERE window_start=$1",start)
        self.assertEqual(await source_alerts(*args),(0,1))
