import asyncio
import json
import os
import tempfile
import unittest
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4

import asyncpg
import httpx
from fastapi import FastAPI

from dashboard.intelligence_api import router
from aiokafka import TopicPartition
from pydantic import ValidationError

from intelligence.analytics import coverage, snapshot
from intelligence.cli import backfill, seed
from intelligence.config import AnalyticsQuery, Period, RevisionUpdate, Watchlist
from intelligence.matching import Matcher, bluesky_post
from intelligence.store import BatchWriter, create_project, prune, revision_config, save_watchlist, Conflict
from intelligence.worker import process_records
from spark_streaming.fixtures import event

ROOT = Path(__file__).resolve().parents[1]


def rule(key, phrase, required=(), excluded=(), index=0):
    return dict(entity_key=key, phrase=phrase, required=required, excluded=excluded, rule_index=index)


class CoverageTests(unittest.TestCase):
    def test_half_open_live_and_archive_union(self):
        base = datetime(2026, 1, 1, tzinfo=UTC)
        tick = timedelta(microseconds=1)
        def at(n):
            return base + n * tick

        live = dict(observed_from=base, observed_through=at(20),
                    effective_at=at(5), next_effective_at=at(10))

        def status(start, end, *scans):
            ranges = [(at(a), at(b)) for a, b in scans]
            return coverage(ranges, at(start), at(end), base, base, live)["source_status"]

        self.assertEqual(status(5, 10), "live_observed")
        self.assertEqual(status(4, 10), "incomplete")
        self.assertEqual(status(5, 11), "incomplete")
        self.assertEqual(status(10, 15), "incomplete")
        self.assertEqual(status(10, 15, (10, 15)), "archive_scanned")
        self.assertEqual(status(1, 15, (1, 5), (10, 15)), "mixed")
        self.assertEqual(status(1, 15, (1, 4), (10, 15)), "incomplete")
        self.assertEqual(status(1, 15, (1, 5), (11, 15)), "incomplete")
        live["next_effective_at"] = None
        self.assertEqual(status(5, 21), "live_observed")
        self.assertEqual(status(5, 22), "incomplete")


class MatchingTests(unittest.TestCase):
    def test_unicode_boundaries_and_context(self):
        matcher = Matcher([
            rule("apple", "Apple", ["iPhone"], ["apple pie"]),
            rule("spark", "Apache Spark"), rule("spark", "Spark", ["dataframe"], index=1),
            rule("python", "Python", ["programming"], ["snake"]),
            rule("strasse", "Straße"), rule("openai", "OpenAI"),
        ])
        self.assertEqual(matcher.match("Apple pie, a spark, python snake and OpenAIish"), [])
        self.assertEqual(matcher.match("ＡＰＰＬＥ iPhone; Apache Spark and STRASSE"), [
            ("apple", 0, "contextual"), ("spark", 0, "literal"), ("strasse", 0, "literal"),
        ])
        self.assertEqual(matcher.match("Python programming")[0][0], "python")
        self.assertEqual(matcher.match("Apple " + "x" * 101 + " iPhone"), [])

    def test_validation(self):
        with self.assertRaises(ValidationError):
            Watchlist(name="test", entities=[dict(key="bad", name="A", parent_key="missing",
                                                  rules=[dict(phrase="A")])])
        with self.assertRaises(ValidationError):
            Period(start="2026-01-01", end="2026-01-02")
        with self.assertRaises(ValidationError):
            Watchlist(name="bad\0", entities=[])
        with self.assertRaises(ValidationError):
            Watchlist(name="test", entities=[dict(key="ok", name="A",
                                                  rules=[dict(phrase="OpenAI", required=["openai"])])])


class FakeConsumer:
    def __init__(self, fail=False):
        self.fail = fail
        self.offsets = {}

    async def commit(self, offsets):
        if self.fail:
            raise RuntimeError("offset commit failed")
        self.offsets.update(offsets)

    def assignment(self):
        return set()


@unittest.skipUnless(os.getenv("INTELLIGENCE_TEST_DATABASE_URL"), "requires isolated local PostgreSQL")
class DatabaseTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.url = os.environ["INTELLIGENCE_TEST_DATABASE_URL"]
        self.conn = await asyncpg.connect(self.url)
        self.schema = "bi_test_" + uuid4().hex
        await self.conn.execute(f"CREATE SCHEMA {self.schema}")
        self.addAsyncCleanup(self.conn.close)
        self.addAsyncCleanup(self.conn.execute, f"DROP SCHEMA {self.schema} CASCADE")
        await self.conn.execute(f"SET search_path TO {self.schema}")
        sql = (ROOT / "sql/migrations/002_intelligence.sql").read_text(encoding="ascii")
        await self.conn.execute(sql)
        await self.conn.execute((ROOT / "intelligence/003_signals.sql").read_text(encoding="ascii"))
        await self.conn.execute(sql)
        await self.conn.execute((ROOT / "intelligence/003_signals.sql").read_text(encoding="ascii"))
        self.project = await create_project(self.conn, "Test")
        self.payload = Watchlist(name="Comparison", entities=[
            dict(key="openai", name="OpenAI", rules=[dict(phrase="OpenAI"), dict(phrase="ChatGPT", method="alias")]),
            dict(key="claude", name="Anthropic", rules=[dict(phrase="Claude", required=["Anthropic"])]),
        ])
        self.head = await save_watchlist(self.conn, self.payload, project_id=self.project)
        self.revision = self.head["revision_id"]
        self.writer = BatchWriter()

    def post(self, key, stamp, text="OpenAI ChatGPT and Anthropic Claude #ai", did="did:plc:synthetic"):
        return bluesky_post(did, str(key), stamp, text, ["ai"])

    async def total(self):
        return await self.conn.fetchval("SELECT coalesce(sum(mentions),0)::bigint FROM bi_mentions_hourly")

    async def test_missing_language_enrichment_and_retry(self):
        from dataclasses import replace
        from intelligence.sentiment import process

        post = self.post("old", datetime.now(UTC) - timedelta(minutes=5), "OpenAI update")
        await self.writer.write(self.conn, [post], revision_id=self.revision)
        await process(self.conn, None, 8)
        status = "SELECT status FROM bi_sentiment"
        self.assertEqual(await self.conn.fetchval(status), "unknown_language")
        await self.writer.write(self.conn, [replace(post, language="en")], revision_id=self.revision)
        await process(self.conn, None, 8)
        self.assertEqual(await self.conn.fetchval(status), "failed")
        await self.conn.execute("UPDATE bi_sentiment SET processed_at=now()-interval '6 minutes'")
        await process(self.conn, lambda batch: [[0., 1., 0.]], 8)
        self.assertEqual(await self.conn.fetchval(status), "classified")
        self.assertEqual(await self.total(), 1)

    async def test_restart_sentiment_attribution_retention_and_late_reconciliation(self):
        from dataclasses import replace
        from unittest.mock import Mock
        from intelligence.anomalies import reconcile
        from intelligence.distribution import feed
        from intelligence.sentiment import process

        hour = timedelta(hours=1)
        end = datetime.now(UTC).replace(minute=0, second=0, microsecond=0) - 30 * hour
        start = end - 7 * hour
        await self.conn.execute("UPDATE bi_revisions SET effective_at=$1", start)
        revision = await revision_config(self.conn, self.head["id"])
        posts = [replace(self.post(f"{i}-{j}", start + i * hour, "OpenAI excellent"), language="en")
                 for i in range(6) for j in range(20)]
        posts.append(replace(self.post("mixed", end - hour), language="en"))
        await self.writer.write(self.conn, posts, progress=[("fixture", 0, 1, start, end)])
        classifier = Mock(side_effect=lambda texts: [[0., 0., 1.]] * len(texts))
        await process(self.conn, classifier, 4, start, end)
        await BatchWriter().write(self.conn, posts)
        while await process(self.conn, classifier, 8):
            pass
        self.assertEqual(classifier.call_count, 1)
        self.assertEqual(await self.conn.fetchval("SELECT count(*) FROM bi_sentiment"), 121)
        query = AnalyticsQuery(start=end-hour, end=end, entities=["openai"])
        report = await snapshot(self.conn, revision, query)
        entity = report["entities"][0]
        self.assertEqual(entity["sentiment"]["unavailable"], 1)
        self.assertEqual(entity["previous_sentiment"]["net"], 1)
        self.assertIsNone(entity["net_change"])
        args = self.conn, revision, end-hour, end, 6, 10, 3.5
        self.assertEqual(await reconcile(*args), (1, 0))
        self.assertEqual(await reconcile(*args), (0, 0))
        from intelligence.signals import scan, monitor
        await monitor(self.conn)
        with patch.dict(os.environ, SIGNAL_HISTORY="6", SIGNAL_MIN="10", SIGNAL_Z="3.5"):
            await scan(self.conn, end-hour, end)
        items = await feed(self.conn, self.revision, query, start)
        self.assertEqual([x["kind"] for x in items], ["mention_drop"])
        self.assertTrue(items[0]["evidence"])
        late = [replace(self.post(f"late-{j}", end-hour, "OpenAI terrible"), language="en") for j in range(19)]
        await self.writer.write(self.conn, late)
        await process(self.conn, lambda texts: [[1., 0., 0.]], 20)
        self.assertEqual(await reconcile(*args), (2, 1))
        report = await snapshot(self.conn, revision, query)
        self.assertEqual(report["entities"][0]["net_change"], -2)
        self.assertEqual(report["trend"][0]["sentiment"]["openai"]["classified"], 19)
        await self.conn.execute("UPDATE bi_sentiment SET profile='old'")
        self.assertEqual((await snapshot(self.conn, revision, query))["sentiment"]["classified"], 0)
        await prune(self.conn, 1, 10)
        self.assertEqual(await self.conn.fetchval("SELECT count(*) FROM bi_sentiment"), 0)
        self.assertEqual(await self.conn.fetchval("SELECT count(*) FROM bi_anomalies"), 0)
        self.assertEqual((await snapshot(self.conn, revision, query))["sentiment"]["unavailable"], 20)

    async def test_delayed_events_and_growth_across_successor(self):
        cut = datetime.now(UTC).replace(minute=0, second=0, microsecond=0) - timedelta(hours=2)
        hour = timedelta(hours=1)
        second = await save_watchlist(self.conn, RevisionUpdate(
            **self.payload.model_dump(), expected_revision=self.revision), watchlist_id=self.head["id"])
        await self.conn.execute("UPDATE bi_revisions SET effective_at=$1 WHERE id=$2", cut - 2*hour, self.revision)
        await self.conn.execute("UPDATE bi_revisions SET effective_at=$1 WHERE id=$2", cut, second["revision_id"])
        await self.writer.write(self.conn, [self.post(1, cut), self.post(2, cut - hour)],
                                progress=[("synthetic", 0, 2, cut - 2*hour, cut + hour)])
        old = await revision_config(self.conn, self.head["id"], self.revision)
        query = AnalyticsQuery(start=cut, end=cut + hour, entities=["openai"])
        result = await snapshot(self.conn, old, query)
        self.assertEqual(result["previous_coverage"]["source_status"], "live_observed")
        self.assertEqual(result["trend"][0]["coverage"]["source_status"], "incomplete")
        entity = result["entities"][0]
        self.assertEqual((entity["previous_mentions"], entity["mentions"]), (1, 0))
        self.assertIsNone(entity["growth"])
        self.assertIsNone(entity["change"])
        current = await revision_config(self.conn, self.head["id"])
        result = await snapshot(self.conn, current, query)
        self.assertEqual(result["total_mentions"], 1)
        self.assertIsNone(result["entities"][0]["change"])
        await self.conn.execute("""INSERT INTO bi_backfill_runs
            (revision_id,source,range_start,range_end,scanned) VALUES ($1,'bluesky',$2,$3,1)""",
            self.revision, cut, cut + hour)
        result = await snapshot(self.conn, old, query)
        self.assertEqual(result["coverage"]["source_status"], "archive_scanned")
        self.assertEqual(result["entities"][0]["growth"], -1)


    async def test_cutover_recovery_and_exact_metrics(self):
        before = datetime.now(UTC)
        payload = self.payload.model_dump()
        payload["entities"][0]["rules"] = [dict(phrase="NewBrand")]
        update = RevisionUpdate(**payload, expected_revision=self.revision)
        second = await save_watchlist(self.conn, update, watchlist_id=self.head["id"])
        with self.assertRaises(Conflict):
            await save_watchlist(self.conn, update, watchlist_id=self.head["id"])
        part = TopicPartition("synthetic", 0)
        frame = event(1, before)
        frame["commit"]["record"]["text"] = "OpenAI ChatGPT and Anthropic Claude #ai"
        records = {part: [SimpleNamespace(offset=7, value=json.dumps(frame).encode())]}
        with self.assertRaisesRegex(RuntimeError, "offset commit failed"):
            await process_records(FakeConsumer(fail=True), self.conn, self.writer, records)
        self.assertEqual(await self.total(), 2)
        consumer = FakeConsumer()
        await process_records(consumer, self.conn, BatchWriter(), records)
        self.assertEqual(consumer.offsets, {part: 8})
        self.assertEqual(await self.total(), 2)
        await self.writer.write(self.conn, [self.post(2, second["effective_at"], "OpenAI NewBrand")])
        self.assertEqual(await self.total(), 3)
        revision = await revision_config(self.conn, self.head["id"], self.revision)
        query = AnalyticsQuery(start=before - timedelta(minutes=1), end=datetime.now(UTC),
                               entities=["openai", "claude"])
        result = await snapshot(self.conn, revision, query)
        self.assertEqual((result["total_mentions"], result["unique_authors"]), (2, 1))
        self.assertEqual([item["share_of_voice"] for item in result["entities"]], [.5, .5])
        self.assertEqual(len(result["posts"]), 1)
        self.assertEqual(result["coverage"]["source_status"], "incomplete")

    async def test_retention_fences_replay_and_preserves_old_hours(self):
        old = (datetime.now(UTC) - timedelta(days=3)).replace(minute=0, second=0, microsecond=0)
        post = self.post(1, old)
        await self.writer.write(self.conn, [post], revision_id=self.revision)
        await prune(self.conn, 1, 10)
        self.assertEqual(await self.conn.fetchval("SELECT count(*) FROM bi_posts"), 0)
        self.assertEqual(await self.writer.write(self.conn, [post], revision_id=self.revision), (0, 0))
        self.assertEqual(await self.total(), 2)
        revision = await revision_config(self.conn, self.head["id"], self.revision)
        query = AnalyticsQuery(start=old, end=old + timedelta(hours=1), entities=["openai", "claude"])
        result = await snapshot(self.conn, revision, query)
        self.assertEqual(result["total_mentions"], 2)
        self.assertIsNone(result["unique_authors"])
        self.assertFalse(result["coverage"]["evidence_available"])
        self.assertEqual(result["posts"], [])
        await prune(self.conn, 1, 2)
        self.assertEqual(await self.total(), 0)
        self.assertEqual(await self.conn.fetchval("SELECT count(*) FROM bi_revisions"), 1)

    async def test_archive_backfill_converges_with_live_and_seed_is_idempotent(self):
        import pyarrow as pa
        import pyarrow.parquet as pq

        self.assertEqual(await seed(self.conn), await seed(self.conn))
        now = datetime.now(UTC)
        post = self.post(1, now)
        await self.writer.write(self.conn, [post])
        root = ROOT / "data"
        root.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(dir=root, prefix="bi-test-") as path:
            partition = Path(path) / f"date={now:%Y-%m-%d}" / f"hour={now:%H}"
            partition.mkdir(parents=True)
            row = dict(event_id=post.event_id, did=post.author, event_time=now, text=post.text, hashtags=["ai"])
            pq.write_table(pa.Table.from_pylist([row, row]), partition / "test.parquet")
            period = Period(start=now, end=now + timedelta(microseconds=1))
            for _ in range(2):
                self.assertEqual(await backfill(self.conn, self.head["id"], self.revision,
                                                period, Path(path), 10), 2)
            self.assertEqual(await self.conn.fetchval(
                "SELECT sum(mentions)::bigint FROM bi_mentions_hourly WHERE revision_id=$1", self.revision
            ), 2)
            self.assertEqual(await self.conn.fetchval("SELECT count(*) FROM bi_backfill_runs"), 1)
            with self.assertRaisesRegex(ValueError, "retention"):
                await backfill(self.conn, self.head["id"], self.revision, Period(
                    start=now - timedelta(days=35), end=now - timedelta(days=34)), Path(path), 10)


    async def test_concurrent_edits_require_current_revision(self):
        update = RevisionUpdate(**self.payload.model_dump(), expected_revision=self.revision)
        other = await asyncpg.connect(self.url, server_settings={"search_path": self.schema})
        try:
            results = await asyncio.gather(
                save_watchlist(self.conn, update, watchlist_id=self.head["id"]),
                save_watchlist(other, update, watchlist_id=self.head["id"]),
                return_exceptions=True,
            )
        finally:
            await other.close()
        self.assertEqual(sum(isinstance(item, Conflict) for item in results), 1)
        self.assertEqual(sum(isinstance(item, dict) for item in results), 1)
        self.assertEqual(await self.conn.fetchval("SELECT count(*) FROM bi_revisions"), 2)

    async def test_api_validation_management_and_cache_invalidation(self):
        @asynccontextmanager
        async def acquire(timeout):
            yield self.conn

        cached = {}

        async def get(key):
            return cached.get(key)

        async def set_value(key, value, ex):
            cached[key] = value

        app = FastAPI()
        app.include_router(router)
        from intelligence.web import anomalies
        app.post("/api/intelligence/watchlists/{watchlist_id}/anomalies")(anomalies)
        app.state.analytics = SimpleNamespace(
            pool=SimpleNamespace(acquire=acquire), redis=SimpleNamespace(get=get, set=set_value),
        )
        endpoint = f"/api/intelligence/watchlists/{self.head['id']}/analytics"
        when = self.head["effective_at"]  # Exact inclusive cutover, independent of host clock resolution.
        query = dict(start=(when - timedelta(minutes=1)).isoformat(), end=(when + timedelta(seconds=1)).isoformat(),
                     entities=["openai", "claude"])
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1") as client:
            with patch.dict(os.environ, INTELLIGENCE_LOCAL_MANAGEMENT="0"):
                response = await client.post("/api/intelligence/projects", json={"name": "Blocked"})
                self.assertEqual(response.status_code, 403)
            with patch.dict(os.environ, INTELLIGENCE_LOCAL_MANAGEMENT="1"):
                response = await client.post("/api/intelligence/projects", json={"name": "Blocked"},
                                             headers={"Origin": "https://example.org"})
                self.assertEqual(response.status_code, 403)
                from intelligence.scope import Principal, principal
                # This pre-M13 fixture has no session or audit tables.
                self.enterContext(patch("dashboard.intelligence_api.authorized",return_value=acquire(3)))
                self.enterContext(patch("dashboard.intelligence_api.audit"))
                marker = principal.set(Principal(1,"local","owner"))
                try:
                    response = await client.post("/api/intelligence/projects", json={"name": "Authorized"})
                finally:
                    principal.reset(marker)
                self.assertEqual(response.status_code, 201)
            self.assertEqual((await client.post(endpoint, json={**query, "entities": ["unknown"]})).status_code, 422)
            self.assertEqual((await client.post(endpoint, json={**query, "entities": ["openai", "openai"]})).status_code, 422)
            with patch("dashboard.intelligence_api.time.time", return_value=100):
                feed = endpoint.replace("/analytics", "/anomalies")
                self.assertEqual((await client.post(feed, json=query)).json(), [])
                self.assertEqual((await client.post(feed, json={**query, "revision_id": 999})).status_code, 404)
                first = (await client.post(endpoint, json=query)).json()
                self.assertEqual(first["total_mentions"], 0)
                with patch("intelligence.analytics.snapshot", side_effect=AssertionError("expected cache hit")):
                    self.assertEqual((await client.post(endpoint, json=query)).json(), first)
                await self.writer.write(self.conn, [self.post(1, when)])
                result = (await client.post(endpoint, json=query)).json()
                self.assertEqual(result["total_mentions"], 2)
                self.assertEqual(len(result["posts"]), 1)
                self.assertEqual(result["sentiment"]["unavailable"], 2)
                self.assertTrue(all("posts" not in json.loads(value) for value in cached.values()))
                update = RevisionUpdate(**self.payload.model_dump(), expected_revision=self.revision)
                await save_watchlist(self.conn, update, watchlist_id=self.head["id"])
                self.assertEqual((await client.post(endpoint, json=query)).json()["total_mentions"], 0)
