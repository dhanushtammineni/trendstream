"""Competitive intelligence routes on the existing dashboard."""
import hashlib
from datetime import UTC, datetime, timedelta
from typing import Literal
import ipaddress
import json
import os
import time
from typing import Annotated

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, Path, Request
from fastapi.encoders import jsonable_encoder
from redis.exceptions import RedisError

from intelligence import analytics, store
from intelligence.config import AnalyticsQuery, Project, RevisionUpdate, Watchlist
from telemetry import counter

from .live import DATABASE_ERRORS

router = APIRouter(prefix="/api/intelligence", tags=["intelligence"])
ID = Annotated[int, Path(gt=0, le=2**63 - 1)]
CACHE = counter("intelligence_cache", "Intelligence cache lookups by outcome", "outcome")
LOCAL_HOSTS = {"127.0.0.1", "::1", "localhost"}


def local_management(request: Request):
    if os.getenv("INTELLIGENCE_LOCAL_MANAGEMENT") != "1":
        raise HTTPException(403, "Local Intelligence management is disabled")
    local_client(request)


def local_client(request: Request):
    if request.url.hostname not in LOCAL_HOSTS:
        raise HTTPException(403, "Use a loopback dashboard URL")
    origin = request.headers.get("origin")
    if origin and origin != f"{request.url.scheme}://{request.url.netloc}":
        raise HTTPException(403, "Management requires a same-origin request")
    # Docker's port forward reaches the container through a private bridge.
    if request.client is None:
        raise HTTPException(403, "Local client required")
    try:
        address = ipaddress.ip_address(request.client.host)
    except ValueError as exc:
        raise HTTPException(403, "Local client required") from exc
    if not address.is_loopback and not (
        os.getenv("INTELLIGENCE_DOCKER_BRIDGE") == "1"
        and address.version == 4 and address in ipaddress.ip_network("172.16.0.0/12")
        and address.packed[-1] == 1
    ):
        raise HTTPException(403, "Local client required")
    if any(header in request.headers for header in ("forwarded", "x-forwarded-for", "x-real-ip")):
        raise HTTPException(403, "Forwarded management requests are disabled")
    if request.headers.get("content-type", "").split(";")[0].strip().lower() != "application/json":
        raise HTTPException(415, "Management requires application/json")


async def connection(request: Request):
    try:
        async with request.app.state.analytics.pool.acquire(timeout=3) as conn:
            yield conn
    except store.Conflict as exc:
        raise HTTPException(409, str(exc)) from exc
    except asyncpg.UniqueViolationError as exc:
        raise HTTPException(409, "A configuration with that name already exists") from exc
    except DATABASE_ERRORS as exc:
        raise HTTPException(503, "Intelligence database unavailable") from exc


DB = Annotated[asyncpg.Connection, Depends(connection)]
WRITE = [Depends(local_management)]


@router.get("/projects")
async def projects(conn: DB):
    return await store.catalog(conn)


@router.post("/projects", dependencies=WRITE, status_code=201)
async def create_project(body: Project, conn: DB):
    return {"id": await store.create_project(conn, body.name)}


@router.put("/projects/{project_id}", dependencies=WRITE)
async def rename_project(project_id: ID, body: Project, conn: DB):
    result = await conn.fetchval("""
        UPDATE bi_projects SET name=$3 WHERE id=$1 AND workspace_key=$2 RETURNING id
    """, project_id, store.WORKSPACE, body.name)
    if result is None:
        raise HTTPException(404, "Project not found")
    return {"id": result}


@router.post("/projects/{project_id}/watchlists", dependencies=WRITE, status_code=201)
async def create_watchlist(project_id: ID, body: Watchlist, conn: DB):
    result = await store.save_watchlist(conn, body, project_id=project_id)
    if result is None:
        raise HTTPException(404, "Project not found")
    return result


@router.put("/watchlists/{watchlist_id}", dependencies=WRITE)
async def update_watchlist(watchlist_id: ID, body: RevisionUpdate, conn: DB):
    result = await store.save_watchlist(conn, body, watchlist_id=watchlist_id)
    if result is None:
        raise HTTPException(404, "Watchlist not found")
    return result


async def require_watchlist(conn, watchlist_id):
    result = await store.watchlist_info(conn, watchlist_id)
    if result is None:
        raise HTTPException(404, "Watchlist not found")
    return result


@router.get("/watchlists/{watchlist_id}")
async def watchlist(watchlist_id: ID, conn: DB):
    async with conn.transaction(isolation="repeatable_read", readonly=True):
        item = await require_watchlist(conn, watchlist_id)
        revisions = await conn.fetch("""
            SELECT id,effective_at FROM bi_revisions WHERE watchlist_id=$1 ORDER BY effective_at DESC LIMIT 100
        """, watchlist_id)
        return {"id": item["id"], "name": item["name"], "revisions": [dict(row) for row in revisions],
                "configuration": await store.revision_config(conn, watchlist_id)}


@router.get("/watchlists/{watchlist_id}/revisions/{revision_id}")
async def revision(watchlist_id: ID, revision_id: ID, conn: DB):
    await require_watchlist(conn, watchlist_id)
    result = await store.revision_config(conn, watchlist_id, revision_id)
    if result is None:
        raise HTTPException(404, "Revision not found")
    return result


@router.post("/watchlists/{watchlist_id}/analytics")
async def report(watchlist_id: ID, query: AnalyticsQuery, request: Request, conn: DB):
    redis = request.app.state.analytics.redis
    async with conn.transaction(isolation="repeatable_read", readonly=True):
        item = await require_watchlist(conn, watchlist_id)
        revision = await store.revision_config(conn, watchlist_id, query.revision_id)
        if revision is None:
            raise HTTPException(404, "Revision not found")
        if set(query.entities) - {entity["key"] for entity in revision["entities"]}:
            raise HTTPException(422, "Entities must belong to this revision")
        retention = await conn.fetchrow("SELECT facts_from,hours_from FROM bi_state")
        cutoff = datetime.now(UTC) - timedelta(hours=int(os.getenv("RAW_HOURS", 24)))
        token = (item["data_version"], revision["id"], tuple(map(str, retention)),
                 int(time.time() // 10), query.model_dump_json())
        key = "trendstream:intelligence:v2:" + hashlib.sha256(repr(token).encode()).hexdigest()
        try:
            cached = await redis.get(key)
            if cached:
                CACHE.labels("hit").inc()
                result = json.loads(cached)
                result["posts"] = jsonable_encoder(await analytics.evidence(conn, revision["id"], query, max(retention[0], cutoff)))
                return result
            CACHE.labels("miss").inc()
        except (RedisError, ValueError):
            CACHE.labels("error").inc()
        result = jsonable_encoder(await analytics.snapshot(conn, revision, query, cutoff=cutoff))
        # Cache only derived analytics. Evidence stays in the retention-controlled database.
        try:
            if query.start - (query.end - query.start) < cutoff + timedelta(seconds=10):
                return result
            await redis.set(key, json.dumps({k: v for k, v in result.items() if k != "posts"}), ex=10)
        except RedisError:
            CACHE.labels("error").inc()
        return result


Source = Literal["all", "bluesky", "hackernews", "github"]


@router.get("/activity")
async def activity(conn: DB, source: Source = "all"):
    """Observed minute activity. A missing stream has unknown coverage."""
    rows = await conn.fetch("""
        WITH totals AS (
            SELECT window_start,post_count FROM post_counts
            WHERE window_start >= date_trunc('minute',now())-interval '1439 minutes'
              AND window_start <= now()
        ), counts AS (
            SELECT window_start,source,n FROM ts_source_minutes JOIN totals USING(window_start)
            UNION ALL
            SELECT window_start,'bluesky',post_count-coalesce(sum(n),0)
            FROM totals LEFT JOIN ts_source_minutes USING(window_start) GROUP BY window_start,post_count
        )
        SELECT source,max(window_start) AS latest,sum(n)::bigint AS events
        FROM counts WHERE n>0 AND ($1::text='all' OR source=$1) GROUP BY source
    """, source)
    return {"coverage": "observed_only", "minutes": 1440, "sources": [dict(r) for r in rows]}


@router.get("/history")
async def history(request: Request, conn: DB, start: datetime, end: datetime,
                  grain: Literal["hour", "day", "month"] = "day",
                  source: Source = "all", revision: int = 0):
    if not start.tzinfo or not end.tzinfo or not 0 <= revision < 2**63:
        raise HTTPException(422, "Supply UTC boundaries and a valid revision")
    start, end = start.astimezone(UTC), end.astimezone(UTC)
    if not start < end or end-start > timedelta(days={"hour": 31, "day": 366, "month": 3660}[grain]):
        raise HTTPException(422, "Narrow the requested range")
    for point in (start, end):
        if (point.minute or point.second or point.microsecond or (grain != "hour" and point.hour)
                or (grain == "month" and point.day != 1)):
            raise HTTPException(422, "Align the range to whole UTC buckets")
    async with conn.transaction(isolation="repeatable_read", readonly=True):
        fence = await conn.fetchval("SELECT nullif(sealed_before,'-infinity') FROM ts_lifecycle")
        if revision and not await conn.fetchval("SELECT id FROM bi_revisions WHERE id=$1", revision):
            raise HTTPException(404, "Revision unavailable")
        args = (grain, start, end, source, revision)
        key = "trendstream:history:" + hashlib.sha256(repr((args, fence)).encode()).hexdigest()
        redis = request.app.state.analytics.redis
        try:
            cached = await redis.get(key)
            if cached:
                return json.loads(cached)
        except (RedisError, ValueError):
            pass
        rows = await conn.fetch("""
            SELECT bucket,source,metric,dimension,n,positive,neutral,negative FROM ts_history
            WHERE grain=$1 AND bucket >= $2 AND bucket < $3 AND ($4='all' OR source=$4)
            AND revision=$5 AND metric IN ('events','mentions','anomaly','topics','coverage')
            ORDER BY bucket,metric,source,dimension LIMIT 10001
        """, *args)
        if len(rows) > 10000:
            raise HTTPException(422, "Too many results. Narrow the range")
        totals = {}
        items = [dict(row) for row in rows]
        for row in items:
            if row["metric"] == "mentions":
                group = (row["bucket"], row["source"])
                totals[group] = totals.get(group, 0) + row["n"]
        for row in items:
            if row["metric"] == "mentions":
                row["share_of_voice"] = row["n"] / totals[row["bucket"],row["source"]]
                row["classification_coverage"] = sum(row[k] for k in ("positive","neutral","negative")) / row["n"]
        result = jsonable_encoder(dict(grain=grain, source=source, start=start, end=end,
            revision=revision, sealed_before=fence, coverage="partial_observations",
            evidence="aggregate_only", rows=items))
        try:
            await redis.set(key, json.dumps(result), ex=10)
        except RedisError:
            pass
        return result
