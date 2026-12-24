"""Opt-in local PostgreSQL suite. Reuses M13's throwaway schema per test."""
import asyncio
import csv
import json
import os
import sys
import unittest
from datetime import UTC, datetime
from pathlib import Path
from time import perf_counter
from urllib.parse import urlsplit
from uuid import uuid4


def main():
    url = os.getenv("INTELLIGENCE_TEST_DATABASE_URL","")
    target = urlsplit(url)
    if (target.scheme not in ("postgres","postgresql") or target.hostname not in ("127.0.0.1","::1")
            or target.query or not target.path.startswith("/m14_")):
        raise SystemExit("Set an explicit loopback INTELLIGENCE_TEST_DATABASE_URL for an isolated m14_ database")
    from m14.run import git, space, memory
    if min(space().values())<5*2**30:
        raise SystemExit("Drive reserve reached")
    sys.path.insert(0,str(Path("tests").resolve()))
    from test_accounts import Integration, worker, app
    from m14.offline import distribution
    root = Path("data/m14")/uuid4().hex
    root.mkdir(parents=True)
    print(root)
    (root/"environment.json").write_text(json.dumps(dict(commit=git("rev-parse","HEAD"),
        status=git("status","--short"),ram=memory(),free=space(),utc=datetime.now(UTC).isoformat(),
        services=("loopback HTTP, PostgreSQL, Redis DB 14, provider disabled" if "--http" in sys.argv
                  else "local PostgreSQL, synthetic ASGI fixtures, fake Redis, provider disabled"))))
    rows = []
    live = "--http" in sys.argv

    class Checks(Integration):
        async def test_concurrent_scopes(self):
            await self.setup_project()
            if live:
                import socket, httpx, uvicorn
                from redis.asyncio import Redis
                asyncio.get_running_loop().set_debug(False)
                cache = Redis(host="127.0.0.1", db=14, decode_responses=True)
                self.addAsyncCleanup(cache.aclose)
                await cache.ping()
                app.state.analytics.redis = cache
                sock = self.enterContext(socket.socket())
                sock.bind(("127.0.0.1",0))
                url = f"http://127.0.0.1:{sock.getsockname()[1]}"
                server = uvicorn.Server(uvicorn.Config(app,lifespan="off",access_log=False,log_level="error"))
                task = asyncio.create_task(server.serve(sockets=[sock]))
                async def shutdown():
                    server.should_exit = True
                    await task
                self.addAsyncCleanup(shutdown)
                async with asyncio.timeout(10):
                    while not server.started:
                        await asyncio.sleep(.01)
                def client(old):
                    c = httpx.AsyncClient(base_url=url,trust_env=False,cookies=old.cookies,
                                          headers={"X-TrendStream":"1"})
                    self.addAsyncCleanup(c.aclose)
                    return c
                self.a,self.b = client(self.a),client(self.b)
            query = {k:v for k,v in self.query.items() if k not in ("project_id","watchlist_id","question")}
            history = "/api/intelligence/history?revision=1&start=2025-01-01T00:00Z&end=2025-01-02T00:00Z"
            redis = app.state.analytics.redis
            original = redis.get
            hits = []
            async def lookup(key):
                value = await original(key)
                hits.append(bool(value))
                return value
            redis.get = lookup

            for path,body,private in [
                ("/api/intelligence/watchlists/1/analytics",query,True),(history,None,True),
                ("/api/reports",None,False),("/api/notifications",None,False),
                ("/api/workspaces",None,False),("/api/intelligence/projects",None,False)]:
                async def request(client):
                    t = perf_counter()
                    async with asyncio.timeout(10):
                        r = await (client.post(path,json=body) if body else client.get(path))
                    elapsed = (perf_counter()-t)*1000
                    self.assertEqual(r.status_code,404 if private and client is self.b else 200)
                    if path.endswith("projects"):
                        self.assertEqual(len(r.json()),int(client is self.a))
                    return elapsed

                await request(self.a)
                await request(self.b)
                for users in (1,10,25,50):
                    hits.clear()
                    start = perf_counter()
                    samples = []
                    for _ in range(100//users):
                        samples.extend(await asyncio.gather(*(request(self.a) for _ in range(users))))
                    rows.append(dict(endpoint=path.split("?")[0],users=users,n=len(samples),
                                     seconds=perf_counter()-start,hits=sum(hits),lookups=len(hits),
                                     **distribution(samples)))
                    if private:
                        await asyncio.gather(*(request(self.b if i%2 else self.a) for i in range(20)))

        async def test_claim_race(self):
            await self.schedule()
            start = perf_counter()
            now = datetime.now(UTC)
            jobs = await asyncio.gather(*(worker.claim(self.pool,now) for _ in range(12)))
            self.assertEqual(jobs.count(None),11)
            lost = next(j for j in jobs if j)
            pending = await self.c.fetchval("SELECT count(*) FROM ts_jobs WHERE state='running'")
            self.assertEqual(pending,1)
            await self.c.execute("UPDATE ts_jobs SET lease_until=now()-interval '1 second'")
            recovery = perf_counter()
            fresh = await worker.claim(self.pool,datetime.now(UTC))
            self.assertIsNotNone(fresh)
            claimed = perf_counter()
            self.assertEqual(await worker.execute(self.pool,lost),"stale")
            statuses = await asyncio.gather(*(worker.execute(self.pool,fresh) for _ in range(2)))
            self.assertEqual(statuses.count("stale"),1)
            reports = await self.c.fetchval("SELECT count(*) FROM ts_reports")
            notices = await self.c.fetchval("SELECT count(*) FROM ts_notifications WHERE uid=1")
            self.assertEqual((reports,notices),(1,1))
            self.assertEqual((await self.b.get("/api/notifications")).json()["unread"],0)
            (root/"race.json").write_text(json.dumps(dict(seconds=perf_counter()-start,claims=1,
                claimants=12,simulated_expiry_reclaim_s=claimed-recovery,reports=reports,
                owner_notifications=notices,states=statuses)))

    with (root/"suite.log").open("x") as log:
        result = unittest.TextTestRunner(stream=log,verbosity=2).run(
            unittest.TestSuite(Checks(name) for name in
                (["test_concurrent_scopes"] if live else ["test_claim_race","test_concurrent_scopes"])))
    (root/"timings.json").write_text(json.dumps(rows,indent=2))
    if rows:
        with (root/"timings.csv").open("x",newline="") as f:
            w = csv.DictWriter(f,fieldnames=rows[0])
            w.writeheader()
            w.writerows(rows)
    raise SystemExit(int(not result.wasSuccessful() or bool(result.skipped)))


if __name__=="__main__":
    main()
