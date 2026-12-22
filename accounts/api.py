"""Workspace-derived resources. Scope always comes from the authenticated session."""
import json
from datetime import UTC, datetime
from typing import Annotated, Literal

from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import AwareDatetime

from research.schemas import Status

from .models import Alert, ID, Preferences, Schedule, next_time
from .security import actor, audit, authorized, require
from .storage import target

router = APIRouter(prefix="/api")
Kind = Literal["alert","schedule"]
Page = Annotated[int,Query(ge=1,le=50)]
LAST = 2**63-1


def row(value):
    if not value:
        raise HTTPException(404,"Resource unavailable")
    result = dict(value)
    for key in ("config","data","report","query"):
        if isinstance(result.get(key),str):
            result[key] = json.loads(result[key])
    return result


async def preferences_valid(c,uid,p):
    if not await c.fetchval("SELECT true FROM ts_members WHERE uid=$1 AND space=$2 FOR SHARE",uid,p.space):
        return False
    if p.watchlist_id and not p.project_id:
        return False
    if p.project_id:
        return bool(await c.fetchval("""SELECT true FROM bi_projects p WHERE p.workspace_key=$1 AND p.id=$2
            AND ($3::bigint IS NULL OR EXISTS(SELECT FROM bi_watchlists WHERE project_id=p.id AND id=$3))""",
            p.space,p.project_id,p.watchlist_id))
    return True


@router.get("/preferences")
async def preferences(request:Request):
    u = actor()
    async with authorized(request) as c:
        settings = await c.fetchval("SELECT settings FROM ts_preferences WHERE uid=$1",u.uid)
        p = Preferences(**{"space":u.space,**json.loads(settings or "{}")})
        return p if await preferences_valid(c,u.uid,p) else Preferences(space=u.space)


@router.put("/preferences")
async def save_preferences(body:Preferences,request:Request):
    u = actor()
    async with authorized(request,write=True) as c:
        if not await preferences_valid(c,u.uid,body):
            raise HTTPException(404,"Selection unavailable")
        await c.execute("""INSERT INTO ts_preferences(uid,defaults,settings) VALUES($1,$2,$3)
            ON CONFLICT(uid) DO UPDATE SET defaults=$2,settings=$3""",u.uid,body.space,body.model_dump_json())
    return body


@router.get("/rules/{kind}")
async def rules(kind:Kind, request:Request):
    async with authorized(request) as c:
        return [row(r) for r in await c.fetch("""SELECT id,config,version,enabled,due,last_status,last_at
            FROM ts_rules WHERE space=$1 AND kind=$2 ORDER BY id DESC LIMIT 100""",actor().space,kind)]


async def configure(request,body,rid=None):
    u = require()
    kind = "alert" if isinstance(body,Alert) else "schedule"
    now = datetime.now(UTC)
    due = next_time(body,now) if kind=="schedule" else now
    async with authorized(request,write=True) as c:
        await target(c,body,u.space)
        args = (u.space,u.uid,body.revision_id,kind,body.model_dump_json(),body.enabled,due)
        if rid is None:
            await c.fetchval("SELECT id FROM ts_workspaces WHERE id=$1 FOR UPDATE",u.space)
            if await c.fetchval("SELECT count(*) FROM ts_rules WHERE space=$1 AND kind=$2",u.space,kind)>=100:
                raise HTTPException(409,"Rule limit reached")
            saved = await c.fetchrow("""INSERT INTO ts_rules(space,creator,revision,kind,config,enabled,due)
                VALUES($1,$2,$3,$4,$5,$6,$7) RETURNING id,version""",*args)
        else:
            saved = await c.fetchrow("""UPDATE ts_rules SET creator=$2,revision=$3,config=$5,enabled=$6,
                due=$7,version=version+1,cooldown_until=NULL,last_status=NULL,last_at=NULL
                WHERE space=$1 AND kind=$4 AND id=$8 RETURNING id,version""",*args,rid)
        result = row(saved)
        await audit(c,kind+"_configured",u,result["id"])
        return result


@router.post("/alerts")
async def add_alert(body:Alert,request:Request):
    return await configure(request,body)


@router.put("/alerts/{rid}")
async def edit_alert(rid:ID,body:Alert,request:Request):
    return await configure(request,body,rid)


@router.post("/schedules")
async def add_schedule(body:Schedule,request:Request):
    return await configure(request,body)


@router.put("/schedules/{rid}")
async def edit_schedule(rid:ID,body:Schedule,request:Request):
    return await configure(request,body,rid)


@router.post("/schedules/{rid}/run",status_code=202)
async def manual(rid:ID,request:Request):
    u = require()
    async with authorized(request,write=True) as c:
        rule = row(await c.fetchrow("""SELECT * FROM ts_rules WHERE space=$1 AND kind='schedule'
                                     AND id=$2 FOR UPDATE""",u.space,rid))
        if not rule["enabled"]:
            raise HTTPException(409,"Enable the schedule first")
        await target(c,Schedule(**rule["config"]),u.space)
        job = await c.fetchval("""INSERT INTO ts_jobs(space,rule_id,version,scheduled_for,manual,requested_by)
            VALUES($1,$2,$3,clock_timestamp(),true,$4) ON CONFLICT DO NOTHING RETURNING id""",
            u.space,rid,rule["version"],u.uid)
        if not job:
            raise HTTPException(409,"Execution already pending")
        await audit(c,"manual_execution",u,job)
        return {"id":job}


@router.get("/executions")
async def executions(request:Request,before:ID=LAST,limit:Page=20):
    async with authorized(request) as c:
        return [dict(r) for r in await c.fetch("""SELECT id,rule_id,version,scheduled_for,manual,state,
            attempts,finished,report_id FROM ts_jobs WHERE space=$1 AND id<$2 ORDER BY id DESC LIMIT $3""",
            actor().space,before,limit)]


@router.get("/occurrences")
async def occurrences(request:Request,before:ID=LAST,limit:Page=20):
    async with authorized(request) as c:
        return [row(r) for r in await c.fetch("""SELECT id,rule_id,version,window_end,data FROM ts_occurrences
            WHERE space=$1 AND id<$2 ORDER BY id DESC LIMIT $3""",actor().space,before,limit)]


@router.get("/notifications")
async def inbox(request:Request,before:ID=LAST,limit:Page=20):
    u = actor()
    async with authorized(request) as c:
        unread = await c.fetchval("SELECT count(*) FROM ts_notifications WHERE space=$1 AND uid=$2 AND read_at IS NULL",
                                  u.space,u.uid)
        items = await c.fetch("""SELECT n.id,n.created_at,n.read_at,n.report_id,n.occurrence,o.data
            FROM ts_notifications n LEFT JOIN ts_occurrences o ON (n.space,n.occurrence)=(o.space,o.id)
            WHERE n.space=$1 AND n.uid=$2 AND n.id<$3 ORDER BY n.id DESC LIMIT $4""",u.space,u.uid,before,limit)
        return {"unread":unread,"items":[row(r) for r in items]}


@router.post("/notifications/read")
async def read_all(request:Request):
    u = actor()
    async with authorized(request,write=True) as c:
        await c.execute("UPDATE ts_notifications SET read_at=now() WHERE space=$1 AND uid=$2 AND read_at IS NULL",
                        u.space,u.uid)
    return {"ok":True}


@router.post("/notifications/{nid}/read")
async def mark(nid:ID,request:Request):
    u = actor()
    async with authorized(request,write=True) as c:
        return row(await c.fetchrow("""UPDATE ts_notifications SET read_at=coalesce(read_at,now())
            WHERE space=$1 AND uid=$2 AND id=$3 RETURNING id""",u.space,u.uid,nid))


@router.get("/reports")
async def reports(request:Request,before:ID=LAST,limit:Page=20,project:ID|None=None,
                  status:Status|None=None,since:AwareDatetime|None=None,until:AwareDatetime|None=None):
    async with authorized(request) as c:
        return [row(r) for r in await c.fetch("""SELECT h.id,h.query,h.status,h.generation,h.created_at
            FROM ts_reports h JOIN bi_revisions r ON r.id=h.revision JOIN bi_watchlists w ON w.id=r.watchlist_id
            JOIN bi_projects p ON p.id=w.project_id
            WHERE h.space=$1 AND p.workspace_key=$1 AND h.id<$2 AND ($4::bigint IS NULL OR p.id=$4)
            AND ($5::text IS NULL OR status=$5) AND ($6::timestamptz IS NULL OR h.created_at>=$6)
            AND ($7::timestamptz IS NULL OR h.created_at<$7) ORDER BY h.id DESC LIMIT $3""",
            actor().space,before,limit,project,status,since,until)]


@router.get("/reports/{rid}")
async def report(rid:ID,request:Request):
    async with authorized(request) as c:
        return row(await c.fetchrow("""SELECT id,query,report,status,generation,created_at FROM ts_reports
                                     WHERE space=$1 AND id=$2""",actor().space,rid))


@router.delete("/reports/{rid}")
async def delete(rid:ID,request:Request):
    u = require()
    async with authorized(request,write=True) as c:
        result = row(await c.fetchrow("DELETE FROM ts_reports WHERE space=$1 AND id=$2 RETURNING id",u.space,rid))
        await audit(c,"report_deleted",u,rid)
        return result
