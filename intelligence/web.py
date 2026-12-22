"""Extend the existing FastAPI dashboard and its Intelligence renderer."""
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

from fastapi import HTTPException, Response
from starlette.routing import Route

from dashboard.main import STATIC, app
from dashboard.intelligence_api import DB, ID, require_watchlist
from .config import AnalyticsQuery
from .distribution import feed
from .store import revision_config


@app.post("/api/intelligence/watchlists/{watchlist_id}/anomalies", tags=["intelligence"])
async def anomalies(watchlist_id: ID, query: AnalyticsQuery, conn: DB):
    async with conn.transaction(isolation="repeatable_read", readonly=True):
        await require_watchlist(conn, watchlist_id)
        revision = await revision_config(conn, watchlist_id, query.revision_id)
        if revision is None:
            raise HTTPException(404, "Revision not found")
        if set(query.entities) - {entity["key"] for entity in revision["entities"]}:
            raise HTTPException(422, "Entities must belong to this revision")
        facts = await conn.fetchval("SELECT facts_from FROM bi_state")
        facts = max(facts, datetime.now(UTC) - timedelta(hours=int(os.getenv("RAW_HOURS", 24))))
        return await feed(conn, revision["id"], query, facts)


def bundle():
    base = (STATIC / "intelligence.js").read_text(encoding="utf-8")
    extension = Path(__file__).with_name("signals.js").read_text(encoding="utf-8")
    hook = 'node("results").hidden = false;'
    if base.count(hook) != 1:
        raise RuntimeError("Missing Intelligence render hook")
    return base.replace(hook, hook + "\n" + extension)


SCRIPT = bundle()


async def javascript(request):
    return Response(SCRIPT, media_type="text/javascript", headers={"Cache-Control": "no-cache"})


# Serve this single extended asset ahead of the catch-all static mount.
app.router.routes.insert(0, Route("/static/intelligence.js", javascript, methods=["GET"]))
