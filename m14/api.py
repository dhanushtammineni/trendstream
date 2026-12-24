"""In-process FastAPI overhead only. No network, database or Redis timings."""
import asyncio
import csv
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from time import perf_counter, process_time
from unittest.mock import patch

import httpx
from accounts.security import Policy, digest
from dashboard.analytics import Snapshot
from dashboard.live import AnalyticsService
from intelligence.web import app


class Memory:
    def __init__(self):
        self.users = {digest(str(i)*43): dict(uid=i,space=f"space{i}",role="viewer") for i in (1,2)}
        self.hits = self.reads = 0
        self.value = None

    @asynccontextmanager
    async def acquire(self, **kwargs):
        yield self

    transaction = acquire

    async def fetchrow(self, sql, key):
        await asyncio.sleep(0)
        return self.users.get(key)

    async def fetch(self, sql, key, *args):
        await asyncio.sleep(0)
        if "ts_workspaces" in sql:
            return [dict(id=f"space{key}",name="fixture",role="viewer")]
        if "ts_notifications" in sql or "ts_reports" in sql:
            if key not in ("space1","space2"):
                raise AssertionError("scope")
            return []
        raise AssertionError("unexpected query")

    async def fetchval(self,sql,space,uid):
        if space!=f"space{uid}" or "ts_notifications" not in sql:
            raise AssertionError("notification scope")
        return 0

    async def get(self, key):
        self.reads += 1
        self.hits += int(self.value is not None)
        return self.value

    async def set(self, *args, **kwargs):
        pass


async def api(root):
    from m14.offline import distribution
    now = datetime.now(UTC)
    snap = Snapshot(window_minutes=15,start=now-timedelta(minutes=15),end=now,updated_at=now,
                    total_posts=4,active_users=2,hashtags=[],languages=[],volume=[],spikes=[])
    db = Memory()
    app.state.policy = Policy()
    app.state.analytics = service = AnalyticsService(db,db,[15],10,1,1)
    rows = []

    async def read(*args):
        await asyncio.sleep(0)
        return snap

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url="http://127.0.0.1") as client:
        async def get(path,i):
            return await client.get("/api/"+path,headers={"cookie":app.state.policy.cookie+"="+str(i)*43})

        async def worker(i,count):
            timings = []
            for j in range(count):
                uid = 1+(i+j)%2
                t = perf_counter()
                try:
                    async with asyncio.timeout(3):
                        r = await get(path,uid)
                    ok = r.status_code==200
                    if ok and path=="workspaces" and r.json()[0]["id"]!=f"space{uid}":
                        raise AssertionError("context leakage")
                    timings.append(((perf_counter()-t)*1000,int(not ok),0))
                except TimeoutError:
                    timings.append((3000,1,1))
            return timings

        with patch("dashboard.live.read_snapshot",read):
            for path in ("snapshot","posts/total","languages","reports","notifications","workspaces"):
                for cache in (["miss","hit"] if path in ("snapshot","posts/total","languages") else ["none"]):
                    db.value = snap.model_dump_json() if cache=="hit" else None
                    for users in (1,10,25,50):
                        t = perf_counter()
                        await worker(0,2)
                        warm = perf_counter()-t
                        db.reads = db.hits = 0
                        t,cpu = perf_counter(),process_time()
                        batches = await asyncio.gather(*(worker(i,100//users) for i in range(users)))
                        elapsed = perf_counter()-t
                        lat,errors,timeouts = zip(*(v for b in batches for v in b))
                        rows.append(dict(path=path,cache=cache,users=users,n=len(lat),warm_s=warm,
                                         seconds=elapsed,cpu_pct=100*(process_time()-cpu)/elapsed,
                                         rps=len(lat)/elapsed,errors=sum(errors),timeouts=sum(timeouts),
                                         hit_ratio=db.hits/db.reads if db.reads else None,**distribution(lat)))
        policy_checks = {}
        cookie = {"cookie":app.state.policy.cookie+"="+"2"*43}
        for name,method,path,headers,expected in [
            ("foreign_space","GET","workspaces",{**cookie,"x-workspace":"space1"},409),
            ("unknown_session","GET","workspaces",{"cookie":app.state.policy.cookie+"="+"3"*43},401),
            ("cross_origin","POST","workspaces",{**cookie,"origin":"https://example.invalid"},403),
            ("missing_guard","POST","workspaces",cookie,403),
            ("length_limit","POST","workspaces",{**cookie,"x-trendstream":"1","content-length":"131073"},413)]:
            response = await client.request(method,"/api/"+path,headers=headers,json={})
            policy_checks[name] = response.status_code
            if response.status_code!=expected:
                raise AssertionError(name)
        closed = []
        async def stream(window):
            try:
                yield "data: first\n\n"
                db.users.pop(digest("1"*43))
                yield "data: revoked\n\n"
            finally:
                closed.append(True)
        service.events = stream
        first = await get("events",1)
        reconnect = await get("events",1)
        if "first" not in first.text or "revoked" in first.text or reconnect.status_code!=401 or not closed:
            raise AssertionError("SSE revocation")
    with (root/"requests.csv").open("x",newline="") as f:
        writer = csv.DictWriter(f,fieldnames=rows[0])
        writer.writeheader()
        writer.writerows(rows)
    if any(r["errors"] or (r["cache"]!="none" and r["hit_ratio"]!=int(r["cache"]=="hit")) for r in rows):
        raise AssertionError("review requests.csv")
    return dict(checks=policy_checks,rows=rows, revoked_reconnect=reconnect.status_code,stream_closed=bool(closed))
