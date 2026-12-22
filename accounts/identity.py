import secrets
from typing import Literal

from fastapi import APIRouter, HTTPException, Request, Response
from pydantic import Field, SecretStr, field_validator

from intelligence.config import Input, Project
from intelligence.scope import Principal
from . import metrics
from .security import (HASHER, actor, audit, authorized, create_space, create_user, digest,
                       password_op, require, throttle)

router = APIRouter(prefix="/api")
Role = Literal["owner","editor","viewer"]


class Login(Input):
    login: str = Field(pattern=r"^[a-zA-Z0-9][a-zA-Z0-9._-]{2,63}$")

    @field_validator("login")
    @classmethod
    def lowercase(cls, value):
        return value.lower()


class Credentials(Login):
    password: SecretStr = Field(min_length=15, max_length=128)

    @field_validator("password")
    @classmethod
    def meaningful(cls, value):
        if not value.get_secret_value().strip():
            raise ValueError("Blank password")
        return value


class Change(Input):
    current: SecretStr = Field(min_length=1, max_length=128)
    password: SecretStr = Field(min_length=15, max_length=128)


class Member(Login):
    role: Role


@router.post("/auth/register",status_code=202)
async def register(body: Credentials, request: Request):
    state = request.app.state
    if not state.policy.register:
        raise HTTPException(403,"Registration disabled")
    pool = state.analytics.pool
    await throttle(pool, "register:"+request.client.host, 10)
    encoded = await password_op(state, HASHER.hash, body.password.get_secret_value())
    async with pool.acquire() as c:
        await create_user(c, body.login, encoded)
    metrics.AUTH.labels("registration").inc()
    return {"detail":"If available, the account is ready for login."}


@router.post("/auth/login")
async def login(body: Credentials, request: Request, response: Response):
    state = request.app.state
    pool, policy = state.analytics.pool, state.policy
    await throttle(pool, "client:"+request.client.host, 60)
    await throttle(pool, "login:"+body.login, 10)
    row = await pool.fetchrow("SELECT id,password_hash FROM ts_users WHERE login=$1",body.login)
    ok = await password_op(state,HASHER.verify,row["password_hash"] if row else state.dummy_hash,
                           body.password.get_secret_value())
    if not row or not ok:
        metrics.AUTH.labels("invalid").inc()
        raise HTTPException(401,"Invalid login or password")
    token = secrets.token_urlsafe(32)
    async with pool.acquire() as c, c.transaction():
        uid = row["id"]
        if not await c.fetchval("SELECT id FROM ts_users WHERE id=$1 AND password_hash=$2 FOR UPDATE",
                                uid,row["password_hash"]):
            raise HTTPException(401,"Invalid login or password")
        space = await c.fetchval("""SELECT space FROM ts_members LEFT JOIN ts_preferences USING(uid)
            WHERE uid=$1 ORDER BY (space=defaults) DESC NULLS LAST,space LIMIT 1""",uid)
        if not space:
            raise HTTPException(403,"Workspace unavailable")
        await c.execute("UPDATE ts_sessions SET revoked=now() WHERE digest=$1 AND revoked IS NULL",
                        digest(request.cookies.get(policy.cookie,"")))
        await c.execute("""INSERT INTO ts_sessions(digest,uid,space,expires)
            VALUES($1,$2,$3,now()+$4*interval '1 second')""",digest(token),uid,space,policy.lifetime)
        await audit(c,"login",Principal(uid,space,""))
    response.set_cookie(policy.cookie,token,httponly=True,secure=bool(policy.origin),
                        samesite="strict",max_age=policy.lifetime,path="/")
    metrics.AUTH.labels("success").inc()
    metrics.SESSIONS.labels("created").inc()
    return {"space":space}


@router.post("/auth/logout")
async def logout(request: Request, response: Response):
    async with authorized(request) as c:
        await c.execute("UPDATE ts_sessions SET revoked=now() WHERE digest=$1",request.state.digest)
        await audit(c,"logout",actor())
    p = request.app.state.policy
    response.delete_cookie(p.cookie,httponly=True,secure=bool(p.origin),samesite="strict")
    metrics.SESSIONS.labels("logout").inc()
    return {"ok":True}


@router.post("/auth/password")
async def change(body: Change, request: Request):
    state, user = request.app.state, actor()
    pool = state.analytics.pool
    await throttle(pool,"password:"+str(user.uid),8)
    encoded = await pool.fetchval("SELECT password_hash FROM ts_users WHERE id=$1",user.uid)
    if not await password_op(state,HASHER.verify,encoded,body.current.get_secret_value()):
        raise HTTPException(401,"Password verification failed")
    if body.password == body.current or not body.password.get_secret_value().strip():
        raise HTTPException(422,"Choose a different password")
    new = await password_op(state,HASHER.hash,body.password.get_secret_value())
    async with authorized(request) as c:
        if not await c.fetchval("UPDATE ts_users SET password_hash=$1 WHERE id=$2 AND password_hash=$3 RETURNING id",
                                new,user.uid,encoded):
            raise HTTPException(409,"Account changed")
        await c.execute("UPDATE ts_sessions SET revoked=now() WHERE uid=$1 AND revoked IS NULL",user.uid)
        await audit(c,"password_changed",user)
    metrics.SESSIONS.labels("password_change").inc()
    return {"ok":True}


@router.get("/auth/me")
async def me(request: Request):
    user = actor()
    async with authorized(request) as c:
        name = await c.fetchval("SELECT login FROM ts_users WHERE id=$1",user.uid)
    return {"login":name,"id":user.uid,"space":user.space,"role":user.role}


@router.get("/workspaces")
async def spaces(request: Request):
    async with authorized(request) as c:
        return [dict(row) for row in await c.fetch("""SELECT w.id,w.name,m.role FROM ts_members m
            JOIN ts_workspaces w ON w.id=m.space WHERE uid=$1 ORDER BY w.name,w.id LIMIT 100""",actor().uid)]


@router.post("/workspaces")
async def new_space(body: Project, request: Request):
    async with authorized(request, write=True) as c:
        await c.fetchval("SELECT id FROM ts_users WHERE id=$1 FOR UPDATE",actor().uid)
        if await c.fetchval("SELECT count(*) FROM ts_members WHERE uid=$1",actor().uid) >= 100:
            raise HTTPException(409,"Workspace limit reached")
        return {"id":await create_space(c,actor().uid,body.name)}


@router.post("/workspaces/{space}/select")
async def select(space: str, request: Request):
    async with authorized(request) as c:
        if not await c.fetchval("SELECT true FROM ts_members WHERE uid=$1 AND space=$2 FOR SHARE",actor().uid,space):
            raise HTTPException(404,"Workspace unavailable")
        if not await c.fetchval("""UPDATE ts_sessions SET space=$1 WHERE digest=$2
                AND revoked IS NULL AND space=$3 RETURNING true""",space,request.state.digest,actor().space):
            raise HTTPException(409,"Session changed")
        await audit(c,"workspace_selected",Principal(actor().uid,space,""))
    return {"space":space}


@router.get("/members")
async def members(request: Request):
    user = require("owner")
    async with authorized(request) as c:
        return [dict(r) for r in await c.fetch("""SELECT uid,login,role FROM ts_members JOIN ts_users ON id=uid
            WHERE space=$1 ORDER BY login LIMIT 200""",user.space)]


async def membership(request, body=None, uid=None):
    owner = require("owner")
    async with authorized(request) as c:
        await c.fetchval("SELECT id FROM ts_workspaces WHERE id=$1 FOR UPDATE",owner.space)
        if not await c.fetchval("SELECT true FROM ts_members WHERE space=$1 AND uid=$2 AND role='owner'",
                                owner.space,owner.uid):
            raise HTTPException(403,"Access changed")
        if body:
            uid = await c.fetchval("SELECT id FROM ts_users WHERE login=$1 FOR UPDATE",body.login)
        if not uid:
            raise HTTPException(404,"Member unavailable")
        role = await c.fetchval("SELECT role FROM ts_members WHERE space=$1 AND uid=$2",owner.space,uid)
        if role == "owner" and (not body or body.role != "owner"):
            if await c.fetchval("SELECT count(*) FROM ts_members WHERE space=$1 AND role='owner'",owner.space) <= 1:
                raise HTTPException(409,"Add another owner first")
        if body:
            if not role and (await c.fetchval("SELECT count(*) FROM ts_members WHERE space=$1",owner.space)>=200
                    or await c.fetchval("SELECT count(*) FROM ts_members WHERE uid=$1",uid)>=100):
                raise HTTPException(409,"Membership limit reached")
            await c.execute("""INSERT INTO ts_members VALUES($1,$2,$3) ON CONFLICT(space,uid)
                               DO UPDATE SET role=excluded.role""",owner.space,uid,body.role)
        elif role:
            await c.execute("DELETE FROM ts_members WHERE space=$1 AND uid=$2",owner.space,uid)
            await c.execute("""UPDATE ts_preferences SET defaults=NULL,settings='{}'
                               WHERE uid=$1 AND defaults=$2""",uid,owner.space)
        else:
            raise HTTPException(404,"Member unavailable")
        if role and (not body or role != body.role):
            await c.execute("UPDATE ts_sessions SET revoked=now() WHERE uid=$1 AND space=$2",uid,owner.space)
            if not body or body.role == "viewer":
                await c.execute("""UPDATE ts_rules SET enabled=false,version=version+1,last_status='revoked',
                    config=jsonb_set(config,'{enabled}','false') WHERE space=$1 AND creator=$2 AND enabled""",
                    owner.space,uid)
        await audit(c,"member_"+(body.role if body else "removed"),owner,uid)
    return {"ok":True}


@router.put("/members")
async def set_member(body: Member, request: Request):
    return await membership(request,body)


@router.delete("/members/{uid}")
async def remove_member(uid: int,request: Request):
    return await membership(request,uid=uid)
