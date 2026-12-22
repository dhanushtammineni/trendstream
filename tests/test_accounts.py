"""M13 runs entirely inside a random test schema. No provider, network or model required."""
import asyncio
import json
import os
from datetime import UTC,datetime,timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase, TestCase, skipUnless
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import asyncpg
import httpx
from argon2 import PasswordHasher

from accounts import worker
from accounts.admin import assign
from accounts.alerts import measure, process_alert
from accounts.models import Alert,Schedule,next_time
from accounts.security import HASHER,Policy,digest,valid
from intelligence.scope import Principal
from intelligence.web import app
from research.config import Settings

PASSWORD = "synthetic test account 02"
H = timedelta(hours=1)
TARGET = dict(project_id=1,watchlist_id=1,revision_id=1,entities=["rail"])
SCHEMA = Path("sql/migrations/005_workspaces.sql").read_text(encoding="utf-8")


class Unit(TestCase):
    def test_password(self):
        encoded = HASHER.hash(PASSWORD)
        self.assertTrue(encoded.startswith("$argon2id$"))
        self.assertTrue(HASHER.verify(encoded,PASSWORD))

    def test_production(self):
        with patch.dict(os.environ,AUTH_MODE="production",AUTH_ORIGIN=""):
            with self.assertRaises(ValueError):
                Policy.load()
            os.environ["AUTH_ORIGIN"]="https://example.test"
            self.assertTrue(Policy.load().cookie.startswith("__Host-"))

    def test_dst(self):
        q = Schedule(**TARGET,timezone="America/New_York",cadence="daily",clock="02:30")
        self.assertEqual(next_time(q,datetime(2025,3,9,tzinfo=UTC)),datetime(2025,3,10,6,30,tzinfo=UTC))
        q.clock="01:30"
        self.assertEqual(next_time(q,datetime(2025,11,2,5,31,tzinfo=UTC)),datetime(2025,11,3,6,30,tzinfo=UTC))
        q.cadence="weekly"
        self.assertEqual(next_time(q,datetime(2025,3,1,tzinfo=UTC)).weekday(),0)

    def test_alert_metrics(self):
        cur = dict(mentions=10,total=20,positive=2,neutral=1,negative=7)
        prior = dict(mentions=5,total=20,positive=4,neutral=0,negative=1)
        for k,n in dict(volume=10,growth=100,negative=70,deterioration=110,mention_change=5,
                        share_change=25,anomaly=2).items():
            q=Alert(**{**TARGET,"entities":["rail","bus"]},metric=k)
            self.assertAlmostEqual(measure(q,cur,prior,2),n)
            self.assertIsNone(measure(q,{**cur,"mentions":1},prior,2))
        q=Alert(**TARGET,metric="volume",minimum=0,operator="lt",threshold=1)
        self.assertEqual(measure(q,{**cur,"mentions":0},prior,0),0)
        self.assertIsNone(measure(Alert(**TARGET,metric="negative"),{**cur,"negative":0},prior,0))


@skipUnless(os.getenv("INTELLIGENCE_TEST_DATABASE_URL"),"isolated PostgreSQL required")
class Integration(IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        url=os.environ["INTELLIGENCE_TEST_DATABASE_URL"]
        name="accounts_"+uuid4().hex
        self.c=c=await asyncpg.connect(url)
        self.addAsyncCleanup(c.close)
        await c.execute(f"CREATE SCHEMA {name}; SET search_path TO {name}")
        self.addAsyncCleanup(c.execute,f"DROP SCHEMA {name} CASCADE")
        await c.execute("CREATE TABLE semantic_topic_runs(window_start timestamptz)")
        for file in ("sql/init.sql","sql/migrations/002_intelligence.sql","intelligence/003_signals.sql",
                     "sql/migrations/004_history.sql"):
            await c.execute(Path(file).read_text(encoding="utf-8"))
        if self._testMethodName=="test_upgrade":
            from intelligence.config import Watchlist
            from intelligence.store import save_watchlist
            await c.execute("INSERT INTO bi_projects(name) VALUES('Legacy')")
            payload = Watchlist(name="Services",entities=[dict(key="rail",name="Rail",rules=[dict(phrase="Rail")])])
            await save_watchlist(c,payload,project_id=1)
            await c.execute("INSERT INTO bi_mentions_hourly VALUES(1,'rail',date_trunc('hour',now()),7)")
        await c.execute(SCHEMA)
        await c.execute(SCHEMA)
        self.pool=await asyncpg.create_pool(url,min_size=1,max_size=6,server_settings={"search_path":name})
        self.addAsyncCleanup(self.pool.close)
        cache={}
        async def get(key):
            return cache.get(key)
        async def put(key,value,ex):
            cache[key]=value
        ph = PasswordHasher(time_cost=1,memory_cost=8192,parallelism=1)
        self.enterContext(patch("accounts.identity.HASHER",ph))
        state=SimpleNamespace(policy=Policy(register=True),dummy_hash=ph.hash(PASSWORD),
            analytics=SimpleNamespace(pool=self.pool,redis=SimpleNamespace(get=get,set=put)),
            password_slots=asyncio.Semaphore(2),research_settings=Settings(enabled=True),
            research_provider=None,research_slots=asyncio.Semaphore(2),semantic=None)
        self.enterContext(patch.object(app,"state",state))
        self.a,self.b=self.client(),self.client()
        self.space=await self.signup(self.a,"alice")
        self.other=await self.signup(self.b,"bruno")
        self.now=datetime.now(UTC).replace(minute=0,second=0,microsecond=0)
        self.query=dict(**TARGET,start=(self.now-2*H).isoformat(),end=self.now.isoformat(),question="Show mentions")

    def client(self):
        obj=httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url="http://127.0.0.1",
                              headers={"X-TrendStream":"1"})
        self.addAsyncCleanup(obj.aclose)
        return obj

    async def signup(self,client,user):
        body=dict(login=user,password=PASSWORD)
        self.assertEqual((await client.post("/api/auth/register",json=body)).status_code,202)
        result=await client.post("/api/auth/login",json=body)
        self.assertEqual(result.status_code,200)
        self.assertIn("HttpOnly",result.headers["set-cookie"])
        return result.json()["space"]

    async def setup_project(self):
        self.assertEqual((await self.a.post("/api/intelligence/projects",json={"name":"Mobility"})).status_code,201)
        body=dict(name="Services",entities=[dict(key="rail",name="Rail",rules=[dict(phrase="Rail")])])
        self.assertEqual((await self.a.post("/api/intelligence/projects/1/watchlists",json=body)).status_code,201)
        await self.c.execute("UPDATE bi_revisions SET effective_at=$1",self.now-200*H)

    async def test_upgrade(self):
        self.assertEqual((await self.a.get("/api/intelligence/projects")).json(),[])
        with self.assertRaises(ValueError):
            await assign(self.c,1,self.space,1)
        await self.c.execute("UPDATE ts_users SET admin=true WHERE id=1")
        await assign(self.c,1,self.space,1)
        await self.c.execute(SCHEMA)
        self.assertEqual(await self.c.fetchval("SELECT mentions FROM bi_mentions_hourly WHERE revision_id=1"),7)
        path="/api/intelligence/watchlists/1/revisions/1"
        self.assertEqual((await self.a.get(path)).status_code,200)
        self.assertEqual((await self.b.get(path)).status_code,404)
        self.assertEqual((await self.a.get("/api/intelligence/projects")).json()[0]["name"],"Legacy")
        self.assertEqual((await self.b.get("/api/intelligence/projects")).json(),[])

    async def test_https_and_defaults(self):
        await self.setup_project()
        prefs=dict(space=self.space,project_id=1,watchlist_id=1,hours=48,source="github",
                   timezone="Europe/London",notifications=False)
        self.assertEqual((await self.a.put("/api/preferences",json=prefs)).json(),prefs)
        self.assertEqual((await self.a.get("/api/preferences")).json(),prefs)
        app.state.policy=Policy(origin="https://app.test")
        self.assertEqual((await self.a.get("/api/auth/me")).status_code,403)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url="https://app.test",
                                     headers={"X-TrendStream":"1"}) as client:
            response=await client.post("/api/auth/login",json=dict(login="alice",password=PASSWORD))
            self.assertEqual(response.status_code,200)
            cookie=next(iter(client.cookies.jar))
            self.assertTrue(cookie.secure and cookie.name.startswith("__Host-"))
            self.assertEqual((await client.get("/api/auth/me")).status_code,200)

    async def test_auth(self):
        client=self.client()
        for path in ["/api/intelligence/projects","/api/events","/api/reports"]:
            self.assertEqual((await client.get(path)).status_code,401)
        with patch.dict(os.environ,INTELLIGENCE_LOCAL_MANAGEMENT="1"):
            self.assertEqual((await client.post("/api/intelligence/projects",json={"name":"no"})).status_code,401)
        bad=await client.post("/api/auth/register",json={"login":"bad","password":"short"})
        self.assertEqual(bad.status_code,422)
        self.assertNotIn("short",bad.text)
        app.state.policy.register=False
        body=dict(login="alice",password=PASSWORD)
        self.assertEqual((await client.post("/api/auth/register",json=body)).status_code,403)
        self.assertEqual((await self.a.post("/api/auth/logout",json={},headers={"origin":"http://evil.test"})).status_code,403)
        self.assertEqual((await self.a.post("/api/auth/logout",json={},headers={"X-TrendStream":"0"})).status_code,403)
        token=self.a.cookies.get("trendstream_local")
        self.assertIsNotNone(await self.c.fetchval("SELECT uid FROM ts_sessions WHERE digest=$1",digest(token)))
        self.assertEqual((await self.a.post("/api/auth/logout",json={})).status_code,200)
        client.cookies.set("trendstream_local",token)
        self.assertEqual((await client.get("/api/auth/me")).status_code,401)
        await self.c.execute("UPDATE ts_sessions SET expires=now()")
        self.assertEqual((await self.b.get("/api/auth/me")).status_code,401)

    async def test_throttle_password(self):
        client=self.client()
        bad=dict(login="absent",password=PASSWORD)
        for _ in range(10):
            self.assertEqual((await client.post("/api/auth/login",json=bad)).status_code,401)
        self.assertEqual((await client.post("/api/auth/login",json=bad)).status_code,429)
        await client.post("/api/auth/login",json=dict(login="alice",password=PASSWORD))
        url="/api/auth/password"
        self.assertEqual((await self.a.post(url,json=dict(current="wrong",password=PASSWORD))).status_code,401)
        self.assertEqual((await self.a.post(url,json=dict(current=PASSWORD,password=PASSWORD+"new"))).status_code,200)
        for session in (client,self.a):
            self.assertEqual((await session.get("/api/auth/me")).status_code,401)

    async def test_nested_access_and_cache(self):
        await self.setup_project()
        path="/api/intelligence/watchlists/1"
        data=dict(self.query)
        for k in ("project_id","watchlist_id","question"):
            del data[k]
        for suffix in ("/analytics","/anomalies"):
            self.assertEqual((await self.a.post(path+suffix,json=data)).status_code,200)
            self.assertEqual((await self.b.post(path+suffix,json=data)).status_code,404)
        for suffix in ("","/revisions/1"):
            self.assertEqual((await self.b.get(path+suffix)).status_code,404)
        self.assertEqual((await self.b.put("/api/intelligence/projects/1",json={"name":"Fake"})).status_code,404)
        history="/api/intelligence/history?revision=1&start=2025-01-01T00:00Z&end=2025-01-02T00:00Z"
        self.assertEqual((await self.a.get(history)).status_code,200)
        self.assertEqual((await self.b.get(history)).status_code,404)
        self.assertEqual((await self.b.post("/api/research",json=self.query)).status_code,404)
        self.assertEqual((await self.b.put("/api/preferences",json=dict(space=self.other,project_id=1))).status_code,404)
        self.assertEqual((await self.b.post("/api/alerts",json=dict(**TARGET,metric="volume"))).status_code,404)
        self.assertEqual((await self.b.post("/api/workspaces/"+self.space+"/select",json={})).status_code,404)

    async def test_roles_and_revocation(self):
        await self.setup_project()
        self.assertEqual((await self.a.request("DELETE","/api/members/1",json={})).status_code,409)
        for role in ("viewer","editor"):
            self.assertEqual((await self.a.put("/api/members",json=dict(login="bruno",role=role))).status_code,200)
            if role=="editor":
                self.assertEqual((await self.b.get("/api/auth/me")).status_code,401)
                await self.b.post("/api/auth/login",json=dict(login="bruno",password=PASSWORD))
            self.assertEqual((await self.b.post("/api/workspaces/"+self.space+"/select",json={})).status_code,200)
            self.assertEqual((await self.b.get("/api/intelligence/watchlists/1")).status_code,200)
            self.assertEqual((await self.b.put("/api/members",json=dict(login="bruno",role="owner"))).status_code,403)
            self.assertEqual((await self.b.post("/api/intelligence/projects",json={"name":"Second"})).status_code,
                             403 if role=="viewer" else 201)
        key=digest(self.b.cookies.get("trendstream_local"))
        member=Principal(2,self.space,"editor")
        from dashboard.main import events
        from intelligence.scope import principal
        async def feed(window):
            yield "first"
            yield "second"
        token = principal.set(member)
        try:
            response = await events(SimpleNamespace(state=SimpleNamespace(digest=key)),
                                    SimpleNamespace(pool=self.pool,events=feed),15)
        finally:
            principal.reset(token)
        self.assertEqual(await anext(response.body_iterator),"first")
        self.assertTrue(await valid(self.pool,key,member))
        self.assertEqual((await self.a.request("DELETE","/api/members/2",json={})).status_code,200)
        self.assertFalse(await valid(self.pool,key,member))
        with self.assertRaises(StopAsyncIteration):
            await anext(response.body_iterator)

    async def test_reports(self):
        await self.setup_project()
        result=await self.a.post("/api/research",json=self.query)
        self.assertEqual(result.status_code,200)
        rid=result.headers["x-report-id"]
        path="/api/reports/"+rid
        self.assertEqual((await self.a.get("/api/reports?project=1")).json()[0]["query"],(await self.a.get(path)).json()["query"])
        self.assertEqual((await self.b.get(path)).status_code,404)
        self.assertEqual((await self.b.request("DELETE",path,json={})).status_code,404)
        self.assertEqual((await self.a.request("DELETE",path,json={})).status_code,200)
        self.assertEqual((await self.a.get("/api/intelligence/watchlists/1")).status_code,200)

    async def test_archived_alert_replay(self):
        await self.setup_project()
        end=self.now-30*H
        now=end+H/10
        rule=dict(**TARGET,source="github",metric="negative",threshold=50,cooldown=0)
        self.assertEqual((await self.a.post("/api/alerts",json=rule)).status_code,200)
        await self.c.execute("UPDATE ts_lifecycle SET sealed_before=$1",end)
        await self.c.execute("INSERT INTO bi_live_progress VALUES('test',0,10,$1,$2,now())",end-2*H,end)
        await self.c.execute("""INSERT INTO ts_history VALUES
            ('hour',$1,'github','coverage',0,'active_minutes',60,0,0,0),
            ('hour',$1,'github','mentions',1,'rail',10,1,2,7),
            ('hour',$1,'bluesky','mentions',1,'rail',100,100,0,0)""",end-H)
        for status in ("triggered","duplicate"):
            await self.c.execute("UPDATE ts_rules SET due=$1",now)
            await process_alert(self.pool,now=now)
            self.assertEqual(await self.c.fetchval("SELECT last_status FROM ts_rules"),status)
        self.assertEqual(await self.c.fetchval("SELECT count(*) FROM ts_notifications"),1)
        item=(await self.a.get("/api/occurrences")).json()[0]
        self.assertEqual(item["data"]["measurement"],70)
        self.assertEqual((await self.b.get("/api/occurrences")).json(),[])

    async def test_alerts(self):
        await self.setup_project()
        self.now -= H
        rule=dict(**TARGET,metric="volume",minimum=0,operator="lt",threshold=1,cooldown=120)
        self.assertEqual((await self.a.post("/api/alerts",json=rule)).status_code,200)
        now=self.now+H/10
        await self.c.execute("UPDATE ts_rules SET due=$1",now)
        await process_alert(self.pool,now=now)
        self.assertEqual(await self.c.fetchval("SELECT last_status FROM ts_rules"),"insufficient")
        await self.c.execute("INSERT INTO bi_live_progress VALUES('fixture',0,10,$1,$2,now())",now-4*H,now+2*H)
        await self.c.execute("""INSERT INTO post_counts SELECT t,1 FROM generate_series(
            $1::timestamptz,$2::timestamptz,interval '1 minute') t""",self.now-H,self.now+H)
        await self.c.execute("UPDATE ts_rules SET due=$1",now)
        await asyncio.gather(process_alert(self.pool,now=now),process_alert(self.pool,now=now))
        await process_alert(self.pool,now=now+H)
        self.assertEqual(await self.c.fetchval("SELECT count(*) FROM ts_occurrences"),1)
        self.assertEqual(await self.c.fetchval("SELECT last_status FROM ts_rules"),"cooldown")
        self.assertEqual((await self.a.get("/api/notifications")).json()["unread"],1)
        self.assertEqual((await self.b.get("/api/notifications")).json()["unread"],0)
        self.assertEqual((await self.b.post("/api/notifications/1/read",json={})).status_code,404)
        await self.a.post("/api/notifications/read",json={})
        self.assertEqual((await self.a.get("/api/notifications")).json()["unread"],0)

    async def schedule(self):
        await self.setup_project()
        body=dict(**TARGET,cadence="daily",clock="10:00")
        self.assertEqual((await self.a.post("/api/schedules",json=body)).status_code,200)
        self.assertEqual((await self.b.post("/api/schedules/1/run",json={})).status_code,404)
        self.assertEqual((await self.a.post("/api/schedules/1/run",json={})).status_code,202)
        self.assertEqual((await self.a.post("/api/schedules/1/run",json={})).status_code,409)

    async def test_retry_exhaustion(self):
        await self.schedule()
        with patch.object(worker,"investigate",AsyncMock(side_effect=TimeoutError())):
            for expected in ("retry","retry","failed"):
                job = await worker.claim(self.pool,datetime.now(UTC)+H)
                self.assertEqual(await worker.execute(self.pool,job),expected)
        self.assertIsNone(await worker.claim(self.pool,datetime.now(UTC)+2*H))
        self.assertEqual(await self.c.fetchval("SELECT count(*) FROM ts_reports"),0)

    async def test_jobs(self):
        await self.schedule()
        now=datetime.now(UTC)
        jobs=await asyncio.gather(worker.claim(self.pool,now),worker.claim(self.pool,now))
        self.assertEqual(jobs.count(None),1)
        first=next(j for j in jobs if j)
        job=await worker.claim(self.pool,now+worker.LEASE)
        self.assertEqual(await worker.execute(self.pool,first),"stale")
        self.assertIn((await worker.run_job(self.pool,job))[0],("partial","insufficient_evidence","complete"))
        self.assertEqual(await worker.execute(self.pool,job),"stale")
        self.assertEqual(await self.c.fetchval("SELECT count(*) FROM ts_reports"),1)
        self.assertEqual((await self.a.get("/api/notifications")).json()["unread"],1)
        self.assertEqual((await self.b.get("/api/executions")).json(),[])
        await self.a.request("DELETE","/api/reports/1",json={})
        self.assertEqual(await self.c.fetchval("SELECT count(*) FROM ts_jobs"),1)

    async def test_missed_and_revoked(self):
        await self.schedule()
        await self.c.execute("UPDATE ts_jobs SET state='failed'; UPDATE ts_rules SET due=now()-interval '10 days'")
        now=datetime.now(UTC)
        await asyncio.gather(worker.enqueue(self.pool,now),worker.enqueue(self.pool,now))
        job=await worker.claim(self.pool,now+H/60)
        self.assertLess(now-job["scheduled_for"],25*H)
        self.assertEqual(await self.c.fetchval("SELECT count(*) FROM ts_jobs"),2)
        await self.c.execute("UPDATE ts_members SET role='viewer' WHERE uid=1")
        self.assertEqual(await worker.execute(self.pool,job),"revoked")
        self.assertEqual(await self.c.fetchval("SELECT count(*) FROM ts_reports"),0)
