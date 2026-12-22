import asyncio
import json
import os
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import asyncpg
import httpx
from fastapi import FastAPI
from pydantic import ValidationError

from dashboard.research_api import router
from evaluation.research import Fixture, INJECTION, MockProvider, question
from intelligence.config import Watchlist
from intelligence.matching import bluesky_post
from intelligence.store import BatchWriter, create_project, save_watchlist
from research.config import Settings
from research.data import ResearchData, ScopeError
from research.evidence import validate
from research.graph import investigate
from research.schemas import Plan
from research.tools import build_tools


def model_plan(*names):
    return json.dumps({"intent": "report", "calls": [{"tool": name} for name in names]})


class ResearchTests(unittest.IsolatedAsyncioTestCase):
    async def test_structured_plan(self):
        provider = MockProvider(model_plan("comparison", "previous"))
        result = await investigate(question(), Fixture(), Settings(provider=True), provider)
        self.assertEqual(result.status, "complete")
        self.assertEqual(result.execution.tokens, 24)
        self.assertEqual(result.execution.steps, ["context", "coverage", "comparison", "previous"])
        self.assertIn("60.0%", result.summary)
        self.assertEqual(result.evidence[-2].values["delta_pp"], 40)

    async def test_invalid_tool_or_arguments(self):
        for call in ({"tool":"shell"}, {"tool":"activity", "args":{"limit":11}},
                     {"tool":"topics", "args":{"source":"github"}},
                     {"tool":"semantic", "args":{"revision_id":4}},
                     {"tool":"topics", "args":{"limit":"4"}}):
            with self.assertRaises(ValidationError):
                Plan(intent="report", calls=[call])
        data = Fixture()
        tools = build_tools(data, await data.resolve(question()))
        with self.assertRaises(ValidationError):
            await tools["activity"].ainvoke({"project_id":2})
        self.assertFalse(data.calls)

    async def test_scope(self):
        for invalid in (dict(entities=["unknown"]), dict(project_id=8), dict(watchlist_id=4), dict(revision_id=2)):
            result = await investigate(question(**invalid), Fixture(), Settings())
            self.assertEqual(result.status, "clarification_required")
            self.assertEqual(result.evidence, [])
        result = await investigate(question("Rail mentions"), Fixture(), Settings())
        self.assertEqual(result.scope.query.entities, ["rail"])

    async def test_real_resolver_checks_membership(self):
        data = ResearchData(None, None)
        conn = AsyncMock()
        with patch.object(data, "reader") as reader, patch("research.data.store.watchlist_info",
                AsyncMock(return_value={"project_id":1})), patch("research.data.store.revision_config",
                AsyncMock(return_value={"entities":[{"key":"bus","name":"Bus"}]})):
            reader.return_value.__aenter__.return_value = conn
            with self.assertRaises(ScopeError):
                await data.resolve(question())
            conn.fetchrow.assert_not_awaited()

    async def test_source_and_period(self):
        data = Fixture()
        result = await investigate(question("Compare competitors on Bluesky", source="github"), data, Settings())
        self.assertTrue(data.calls)
        self.assertTrue(all(row[2]=="github" for row in data.calls))
        self.assertEqual(data.calls[-1][0], result.scope.previous_start)

    async def test_ambiguous(self):
        result = await investigate(question("Compare mentions and sentiment"), Fixture(), Settings())
        self.assertEqual(result.status, "complete")
        for text in ["How is it?", "Compare Foo versus Bar", "What happened?"]:
            result = await investigate(question(text), Fixture(), Settings())
            self.assertEqual(result.status, "clarification_required")

    async def test_history(self):
        data = Fixture("history")
        data.semantic_posts = AsyncMock()
        result = await investigate(question("Sentiment and evidence"), data, Settings())
        self.assertEqual(result.status, "partial")
        self.assertIn("historical", [r.kind for r in result.evidence])
        self.assertFalse(any(r.kind=="text" for r in result.evidence))
        data.semantic_posts.assert_not_awaited()

    async def test_empty(self):
        result = await investigate(question("Show mentions"), Fixture("empty"), Settings())
        self.assertEqual(result.status, "insufficient_evidence")
        self.assertFalse(result.findings)

    async def test_injection_is_only_data(self):
        provider = MockProvider(model_plan("semantic"))
        result = await investigate(question("Find recent posts"), Fixture(), Settings(provider=True), provider)
        self.assertEqual(result.evidence[-1].values["excerpt"], INJECTION)
        self.assertNotIn(INJECTION, str(provider.messages))
        self.assertNotIn("github.com", str(provider.messages))
        self.assertNotIn("999", result.summary)

    async def test_invalid_claims(self):
        result = await investigate(question(), Fixture(), Settings())
        registry = {e.id:e for e in result.evidence}
        for changes in ({"citation":"made-up"}, {"statement":"Rail gained 99%."}, {"section":"semantic"}):
            with self.assertRaises(ValueError):
                validate(result.findings[0].model_copy(update=changes), registry, result.scope)
        provider = MockProvider(model_plan("comparison"), '{"citations":["FAKE"]}')
        rejected = await investigate(question(), Fixture(), Settings(provider=True), provider)
        self.assertEqual(rejected.status, "provider_unavailable")
        self.assertNotIn("FAKE", rejected.model_dump_json())

    async def test_malformed_or_unavailable(self):
        for plan in ("bad JSON", model_plan("write"), TimeoutError("secret")):
            p = MockProvider(plan)
            r = await investigate(question(), Fixture(), Settings(provider=True), p)
            self.assertEqual(r.status, "provider_unavailable")
            self.assertEqual(r.execution.plan_attempts, 2 if isinstance(plan, TimeoutError) else 1)
            self.assertNotIn("secret", r.model_dump_json())
            self.assertTrue(r.findings)
        r = await investigate(question(), Fixture(), Settings(provider=True))
        self.assertEqual(r.status, "provider_unavailable")

    async def test_multi_step(self):
        result = await investigate(question("Why did negative sentiment increase?"), Fixture(), Settings())
        self.assertEqual(result.execution.iterations, 3)
        self.assertTrue({"sentiment","anomalies","semantic","topics"} <= set(result.execution.steps))
        self.assertIn("do not establish causation", result.conclusion)
        result = await investigate(question("Why did sentiment decline?"), Fixture(), Settings())
        self.assertEqual(result.status, "partial")
        self.assertTrue(any("cause" in item for item in result.limitations))

    async def test_synthesis_attempt_cap(self):
        provider = MockProvider(model_plan("comparison"), TimeoutError())
        result = await investigate(question(), Fixture(), Settings(provider=True), provider)
        self.assertEqual(result.status, "provider_unavailable")
        self.assertEqual(result.execution.synthesis_attempts, 2)
        self.assertTrue(result.findings)

    async def test_limits(self):
        q = question("Explain negative sentiment")
        result = await investigate(q, Fixture(), Settings(iterations=1))
        self.assertEqual(result.execution.iterations, 1)
        self.assertEqual(result.status, "partial")
        result = await investigate(q, Fixture(), Settings(calls=3))
        self.assertEqual(len(result.execution.steps), 3)
        self.assertIn("Research calls budget reached.", result.limitations)

    async def test_failure_and_timeout(self):
        data = Fixture("failure")
        result = await investigate(question("Topics and mentions"), data, Settings())
        self.assertEqual(result.status, "partial")
        self.assertNotIn("private diagnostics", result.model_dump_json())
        data.topics = lambda *args: asyncio.sleep(1)
        result = await investigate(question("Topics and mentions"), data, Settings(tool_timeout=0.05))
        self.assertIn("topics_timeout", result.execution.failures)
        self.assertTrue(result.findings)

    async def test_deadline_and_cancel(self):
        data = Fixture()
        data.resolve = lambda *args: asyncio.sleep(10)
        result = await investigate(question(), data, Settings(deadline=0.03))
        self.assertEqual(result.status, "error")
        self.assertIn("Research deadline budget reached.", result.limitations)
        task = asyncio.create_task(investigate(question(), data, Settings()))
        await asyncio.sleep(0.02)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task


@unittest.skipUnless(os.getenv("INTELLIGENCE_TEST_DATABASE_URL"), "isolated PostgreSQL required")
class ResearchDatabaseTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        url = os.environ["INTELLIGENCE_TEST_DATABASE_URL"]
        schema = "research_test_" + uuid4().hex
        conn = await asyncpg.connect(url)
        self.addAsyncCleanup(conn.close)
        await conn.execute(f"CREATE SCHEMA {schema}; SET search_path TO {schema}")
        self.addAsyncCleanup(conn.execute, f"DROP SCHEMA {schema} CASCADE")
        await conn.execute("CREATE TABLE semantic_topic_runs(window_start timestamptz)")
        for path in ("sql/init.sql", "sql/migrations/002_intelligence.sql", "intelligence/003_signals.sql",
                     "sql/migrations/004_history.sql"):
            await conn.execute(Path(path).read_text(encoding="utf-8"))
        self.pool = await asyncpg.create_pool(url, min_size=1, max_size=2,
                                             server_settings={"search_path": schema})
        self.addAsyncCleanup(self.pool.close)
        project = await create_project(conn, "Transport")
        saved = await save_watchlist(conn, Watchlist(name="Services", entities=[
            dict(name="Rail", key="rail", rules=[dict(phrase="Rail")]),
            dict(name="Bus", key="bus", rules=[dict(phrase="Bus")])]), project_id=project)
        self.now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
        self.rid = saved["revision_id"]
        self.args = dict(project_id=project, watchlist_id=saved["id"], revision_id=self.rid)
        await conn.execute("UPDATE bi_revisions SET effective_at=$1", self.now-timedelta(days=160))
        await conn.execute("UPDATE ts_lifecycle SET sealed_before=$1", self.now-timedelta(hours=24))
        self.db = conn

    async def test_finalized_grains_and_sources(self):
        month = (self.now.replace(day=1,hour=0)-timedelta(days=1)).replace(day=1)
        if (self.now-month).days < 31:
            month = (month-timedelta(days=1)).replace(day=1)
        for grain, end in [("hour",month+timedelta(hours=1)), ("day",month+timedelta(days=1)),
                           ("month",(month+timedelta(days=32)).replace(day=1))]:
            await self.db.execute("""
                INSERT INTO ts_history VALUES
                ($1,$2,'github','mentions',$3,'rail',8,3,2,3),
                ($1,$2,'github','mentions',$3,'bus',2,0,1,1),
                ($1,$2,'bluesky','mentions',$3,'rail',90,0,0,0),
                ($1,$2,'github','anomaly',$3,'rail:surge',1,0,0,0)
            """, grain, month, self.rid)
            q = question("Compare sentiment and anomalies", grain=grain, source="github",
                         start=month, end=end, **self.args)
            report = await investigate(q, ResearchData(self.pool, None), Settings())
            self.assertFalse(report.execution.failures, report)
            self.assertTrue(next(e for e in report.evidence if e.kind=="coverage").values["finalized_matches"])
            self.assertEqual([e.values["share_pct"] for e in report.evidence if e.tool=="comparison"], [80,20])
            self.assertTrue(any(e.tool=="anomalies" and e.kind=="historical" for e in report.evidence))
            self.assertFalse(any(e.kind=="text" for e in report.evidence))

    async def test_recent_revision_and_live_activity(self):
        stamp = self.now-timedelta(minutes=15)
        await BatchWriter().write(self.db, [bluesky_post("did:plc:test", "a", stamp, "Rail", [], ["en"])],
                                  revision_id=self.rid)
        q = question("Rail mentions", start=self.now-timedelta(hours=1), end=self.now, **self.args)
        report = await investigate(q, ResearchData(self.pool, None), Settings())
        self.assertFalse(report.execution.failures)
        self.assertEqual(report.evidence[2].values["mentions"], 1)
        await self.db.execute("INSERT INTO bi_revisions(watchlist_id,effective_at) VALUES($1,$2)",
                              q.watchlist_id, stamp-timedelta(minutes=1))
        report = await investigate(q, ResearchData(self.pool, None), Settings())
        self.assertEqual(report.status, "insufficient_evidence")


class ApiTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        app = FastAPI()
        app.include_router(router)
        self.state = app.state
        from accounts.security import Gate, Policy
        app.add_middleware(Gate)
        self.state.policy = Policy()
        session = AsyncMock(return_value=dict(uid=1,space="fixture",role="editor"))
        self.state.analytics = SimpleNamespace(pool=SimpleNamespace(fetchrow=session))
        self.enterContext(patch("dashboard.research_api.authorized"))
        self.enterContext(patch("dashboard.research_api.target",return_value={"id":3}))
        self.enterContext(patch("dashboard.research_api.save_report",return_value=1))
        self.state.semantic = None
        self.state.research_settings = Settings(enabled=True)
        self.state.research_slots = asyncio.Semaphore(1)
        self.state.research_provider = None
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1",
            cookies={self.state.policy.cookie:"x"*43},headers={"X-TrendStream":"1"})
        self.addAsyncCleanup(self.client.aclose)
        self.body = question().model_dump(mode="json")

    async def test_api(self):
        with patch("dashboard.research_api.ResearchData",return_value=Fixture()):
            response = await self.client.post("/api/research", json=self.body)
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json()["status"], "complete")
            self.assertEqual(response.headers["cache-control"], "no-store")
        for change in ({"source":"*"},{"entities":[]},{"question":" "},{"end":"2035-01-01T00:00:00Z"},
                       {"start":"2020-01-01T00:00:00Z"},{"sql":"read"}):
            response = await self.client.post("/api/research", json={**self.body, **change})
            self.assertEqual(response.status_code, 422)
        response = await self.client.post("/api/research", json=self.body, headers={"Origin":"https://outside.test"})
        self.assertEqual(response.status_code, 403)
        self.state.research_settings = Settings()
        self.assertEqual((await self.client.post("/api/research",json=self.body)).status_code, 503)

    async def test_concurrency_and_cleanup(self):
        waiting = asyncio.Event()
        async def stall(*args):
            waiting.set()
            await asyncio.sleep(10)
        with patch("dashboard.research_api.investigate",stall):
            first = asyncio.create_task(self.client.post("/api/research",json=self.body))
            await asyncio.wait_for(waiting.wait(), 2)
            second = await self.client.post("/api/research",json=self.body)
            self.assertEqual(second.status_code, 429)
            first.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await first
            self.assertFalse(self.state.research_slots.locked())
