"""Shared authorization, persistence and durable notifications."""
import json

from fastapi import HTTPException

from intelligence import store
from . import metrics
from .security import audit


async def target(c, body, space):
    item = await c.fetchval("""SELECT r.id FROM bi_revisions r JOIN bi_watchlists w ON r.watchlist_id=w.id
        JOIN bi_projects p ON p.id=w.project_id WHERE r.watchlist_id=$1 AND p.id=$2 AND p.workspace_key=$3
        AND ($4::bigint IS NULL OR r.id=$4) ORDER BY r.effective_at DESC LIMIT 1""",
        body.watchlist_id,body.project_id,space,body.revision_id)
    if not item:
        raise HTTPException(404,"Selection unavailable")
    revision = await store.revision_config(c,body.watchlist_id,item)
    if set(body.entities)-{e["key"] for e in revision["entities"]}:
        raise HTTPException(404,"Selection unavailable")
    return revision


async def save_report(c,user,query,report,generation):
    await target(c,query,user.space)
    record = report.model_dump(mode="json")
    for item in record["evidence"]:
        if item["kind"]=="text":
            item["values"].pop("excerpt",None)
            item["url"] = None
    record["limitations"].append("Saved snapshot. Original text is not stored here and may have expired.")
    try:
        rid = await c.fetchval("""INSERT INTO ts_reports(space,creator,revision,query,report,status,generation)
            VALUES($1,$2,$3,$4,$5,$6,$7) RETURNING id""", user.space,user.uid,query.revision_id,
            query.model_dump_json(),json.dumps(record),report.status,generation)
        await audit(c,"report_saved",user,rid)
        return rid
    except Exception:
        metrics.HISTORY.inc()
        raise


async def notify(c,space,*,occurrence=None,report=None):
    created = await c.fetch("""INSERT INTO ts_notifications(space,uid,occurrence,report_id)
        SELECT m.space,m.uid,$2,$3 FROM ts_members m LEFT JOIN ts_preferences p USING(uid)
        WHERE m.space=$1 AND coalesce((p.settings->>'notifications')::boolean,true)
        ON CONFLICT DO NOTHING RETURNING id""",space,occurrence,report)
    return len(created)


async def can_edit(c,space,uid):
    return await c.fetchval("""SELECT role FROM ts_members WHERE space=$1 AND uid=$2
        AND role IN ('editor','owner') FOR SHARE""",space,uid)
