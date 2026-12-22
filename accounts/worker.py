"""One lightweight scheduler loop per process. PostgreSQL owns jobs and leases."""
import asyncio
import os
from datetime import UTC, datetime, timedelta
from time import monotonic
from uuid import uuid4

import asyncpg
from dotenv import load_dotenv
from fastapi import HTTPException

from intelligence.scope import Principal, principal
from research.config import Settings
from research.data import ResearchData
from research.graph import investigate
from research.schemas import Question
from telemetry import serve

from . import metrics
from .alerts import process_alert
from .models import Schedule, next_time
from .storage import can_edit, notify, save_report, target

ATTEMPTS = 3
LEASE = timedelta(seconds=150)


async def enqueue(pool, now):
    async with pool.acquire() as c, c.transaction():
        due = await c.fetch("""SELECT * FROM ts_rules WHERE enabled AND kind='schedule' AND due<=$1
            ORDER BY due,id FOR UPDATE SKIP LOCKED LIMIT 20""",now)
        for item in due:
            cfg = Schedule.model_validate_json(item["config"])
            # Collapse missed ticks into the latest due wall time. An existing active job wins.
            instant = item["due"]
            if now-instant>timedelta(hours=23):
                latest = next_time(cfg,now-timedelta(days=16))
                while latest<=now:
                    instant = max(instant,latest)
                    latest = next_time(cfg,latest)
            await c.execute("""INSERT INTO ts_jobs(space,rule_id,version,scheduled_for,requested_by)
                VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING""",
                item["space"],item["id"],item["version"],instant,item["creator"])
            await c.execute("UPDATE ts_rules SET due=$1 WHERE id=$2",next_time(cfg,now),item["id"])


async def claim(pool, now):
    async with pool.acquire() as c, c.transaction():
        job = await c.fetchrow("""SELECT * FROM ts_jobs WHERE (state='queued' AND available<=$1)
            OR (state='running' AND lease_until<=$1) ORDER BY available,id FOR UPDATE SKIP LOCKED LIMIT 1""",now)
        if not job:
            return None
        if job["attempts"]>=ATTEMPTS:
            await finish(c,job,"failed",now)
            metrics.JOBS.labels("failed").inc()
            return None
        return await c.fetchrow("""UPDATE ts_jobs SET state='running',attempts=attempts+1,
            lease_until=$1,lease=$2 WHERE id=$3 RETURNING *""",now+LEASE,uuid4(),job["id"])


async def finish(c,job,status,now,rid=None):
    await c.execute("""UPDATE ts_jobs SET state=$1,finished=$2,lease_until=NULL,lease=NULL,report_id=$3
        WHERE id=$4""",status,now,rid,job["id"])
    await c.execute("""UPDATE ts_rules SET last_status=$1,last_at=$2 WHERE id=$3 AND version=$4""",
                    status,now,job["rule_id"],job["version"])


async def check(c,job):
    rule = await c.fetchrow("""SELECT * FROM ts_rules WHERE space=$1 AND id=$2 AND enabled
        AND version=$3 AND kind='schedule' FOR SHARE""",job["space"],job["rule_id"],job["version"])
    if not rule or not await can_edit(c,job["space"],rule["creator"]):
        return None
    role = await can_edit(c,job["space"],job["requested_by"])
    if not role:
        return None
    cfg = Schedule.model_validate_json(rule["config"])
    try:
        await target(c,cfg,job["space"])
    except HTTPException:
        return None
    return cfg,Principal(job["requested_by"],job["space"],role)


async def locked(c,job):
    return await c.fetchval("""SELECT true FROM ts_jobs WHERE id=$1 AND state='running' AND lease=$2
        AND lease_until>clock_timestamp() FOR UPDATE""",job["id"],job["lease"])


async def run_job(pool, job):
    async with pool.acquire() as c,c.transaction():
        if not await locked(c,job):
            return "stale",0
        context = await check(c,job)
        if not context:
            await finish(c,job,"revoked",datetime.now(UTC))
            return "revoked",0
    cfg,user = context
    end = job["scheduled_for"]
    query = Question(**cfg.model_dump(include={"project_id","watchlist_id","revision_id","entities","source"}),
                     start=end-timedelta(days=7 if cfg.cadence=="weekly" else 1),end=end,
                     question="Generate a competitive intelligence report.")
    marker = principal.set(user)
    try:
        report = await investigate(query,ResearchData(pool,None),Settings(provider=False))
    finally:
        principal.reset(marker)
    if report.status=="error" or (report.execution.failures and not report.findings):
        raise RuntimeError("Report execution unavailable")
    async with pool.acquire() as c,c.transaction():
        if not await locked(c,job):
            return "stale",0
        if not await check(c,job):
            await finish(c,job,"revoked",datetime.now(UTC))
            return "revoked",0
        rid = await save_report(c,user,query,report,"scheduled-deterministic")
        notices = await notify(c,user.space,report=rid)
        await finish(c,job,report.status,datetime.now(UTC),rid)
        return report.status,notices


async def execute(pool,job):
    try:
        async with asyncio.timeout(110):
            result,n = await run_job(pool,job)
    except Exception:
        result,n = "stale",0
        async with pool.acquire() as c,c.transaction():
            if await locked(c,job):
                now = datetime.now(UTC)
                if job["attempts"]>=ATTEMPTS:
                    await finish(c,job,"failed",now)
                    result = "failed"
                else:
                    await c.execute("""UPDATE ts_jobs SET state='queued',lease=NULL,lease_until=NULL,
                        available=$1 WHERE id=$2""",now+timedelta(seconds=15*2**(job["attempts"]-1)),job["id"])
                    result = "retry"
    metrics.JOBS.labels(result).inc()
    metrics.NOTICES.labels("report").inc(n)
    return result


async def alerts(pool,interval):
    while True:
        start = monotonic()
        try:
            async with asyncio.timeout(25):
                found = await process_alert(pool,interval)
            if found:
                metrics.ALERT_TIME.observe(monotonic()-start)
        except Exception:
            metrics.ALERTS.labels("error").inc()
            found = False
        await asyncio.sleep(0.2 if found else min(interval,15))


async def reports(pool,poll):
    while True:
        job = None
        try:
            await enqueue(pool,datetime.now(UTC))
            metrics.BACKLOG.set(await pool.fetchval("""SELECT
                (SELECT count(*) FROM ts_rules WHERE enabled AND due<=now())+
                (SELECT count(*) FROM ts_jobs WHERE state='queued' OR (state='running' AND lease_until<=now()))"""))
            job = await claim(pool,datetime.now(UTC))
            if job:
                await execute(pool,job)
            await pool.execute("""DELETE FROM ts_login_limits WHERE bucket IN
                (SELECT bucket FROM ts_login_limits WHERE since<now()-interval '1 day' LIMIT 200)""")
        except Exception:
            metrics.JOBS.labels("error").inc()
            job = None
        await asyncio.sleep(0.2 if job else poll)


async def main():
    load_dotenv()
    serve()
    interval = int(os.getenv("ALERT_INTERVAL_SECONDS",300))
    poll = int(os.getenv("SCHEDULE_POLL_SECONDS",15))
    if not 30<=interval<=3600 or not 5<=poll<=300:
        raise ValueError("Invalid worker intervals")
    async with asyncpg.create_pool(os.environ["DATABASE_URL"],min_size=1,max_size=5,
                                   command_timeout=10,timeout=5) as pool:
        await asyncio.gather(alerts(pool,interval),reports(pool,poll))


if __name__=="__main__":
    asyncio.run(main())
