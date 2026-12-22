"""Server-side sessions and same-origin browser policy. Never trust forwarded identities."""
import asyncio
import hashlib
import ipaddress
import os
import secrets
from contextlib import asynccontextmanager
from dataclasses import dataclass
from urllib.parse import urlsplit
from uuid import uuid4

import asyncpg
from argon2 import PasswordHasher, Type
from argon2.exceptions import VerificationError
from fastapi import HTTPException, Request
from starlette.responses import JSONResponse, RedirectResponse

from intelligence.scope import Principal, principal
from . import metrics

HASHER = PasswordHasher(time_cost=3, memory_cost=65536, parallelism=1, type=Type.ID)
SESSION = """SELECT s.uid,s.space,m.role FROM ts_sessions s JOIN ts_members m USING(uid,space)
             WHERE s.digest=$1 AND s.expires>clock_timestamp() AND revoked IS NULL"""
PUBLIC = {"/api/auth/register", "/api/auth/login"}


@dataclass
class Policy:
    origin: str = ""
    register: bool = False
    lifetime: int = 28800
    bridge: bool = False

    @classmethod
    def load(cls):
        mode = os.getenv("AUTH_MODE", "local")
        origin = os.getenv("AUTH_ORIGIN", "")
        url = urlsplit(origin)
        if mode not in {"production","local"} or (mode == "production" and not origin):
            raise ValueError("Production requires AUTH_ORIGIN")
        if origin and (url.scheme != "https" or not url.hostname or url.username or
                       origin != "https://" + url.netloc or mode != "production"):
            raise ValueError("Configure one exact HTTPS origin in production")
        lifetime = int(os.getenv("SESSION_SECONDS", "28800"))
        if not 300 <= lifetime <= 86400:
            raise ValueError("SESSION_SECONDS must be 300..86400")
        return cls(origin, os.getenv("PUBLIC_REGISTRATION") == "1", lifetime,
                   os.getenv("INTELLIGENCE_DOCKER_BRIDGE") == "1")

    @property
    def cookie(self):
        return "__Host-trendstream" if self.origin else "trendstream_local"


def digest(value):
    return hashlib.sha256(value.encode()).digest()


def actor():
    user = principal.get()
    if user is None:
        raise HTTPException(401, "Sign in required")
    return user


def require(level="editor"):
    user = actor()
    if user.role != "owner" and (level == "owner" or user.role != "editor"):
        metrics.DENIED.labels("role").inc()
        raise HTTPException(403, "Insufficient workspace permission")
    return user


async def audit(c, action, user, resource=None):
    await c.execute("INSERT INTO ts_audit(actor,space,action,resource) VALUES($1,$2,$3,$4)",
                    user.uid, user.space, action, resource)


async def create_space(c, uid, name):
    space = str(uuid4())
    await c.execute("INSERT INTO ts_workspaces(id,name) VALUES($1,$2)", space, name)
    await c.execute("INSERT INTO ts_members VALUES($1,$2,'owner')", space, uid)
    await audit(c, "workspace_created", Principal(uid, space, "owner"))
    return space


async def create_user(c, login, encoded, admin=False):
    async with c.transaction():
        uid = await c.fetchval("""INSERT INTO ts_users(login,password_hash,admin) VALUES($1,$2,$3)
                                 ON CONFLICT DO NOTHING RETURNING id""", login, encoded, admin)
        if uid:
            space = await create_space(c, uid, "Personal")
            await c.execute("INSERT INTO ts_preferences(uid,defaults) VALUES($1,$2)", uid, space)
            return space


async def throttle(pool, key, limit):
    # Database clock and atomic counters work across web processes.
    hits = await pool.fetchval("""
        INSERT INTO ts_login_limits AS l VALUES($1,now(),1)
        ON CONFLICT(bucket) DO UPDATE SET
          hits=CASE WHEN l.since<now()-interval '5 minutes' THEN 1 ELSE l.hits+1 END,
          since=CASE WHEN l.since<now()-interval '5 minutes' THEN now() ELSE l.since END
        RETURNING hits""", digest(key))
    if hits > limit:
        metrics.AUTH.labels("limited").inc()
        raise HTTPException(429, "Try again later", headers={"Retry-After":"300"})


async def password_op(state, func, *args):
    if state.password_slots.locked():
        raise HTTPException(429, "Try again later")
    # Cancellation cannot stop an Argon2 thread. Keep the slot until it exits.
    await state.password_slots.acquire()
    async def run():
        try:
            return await asyncio.to_thread(func, *args)
        except VerificationError:
            return False
        finally:
            state.password_slots.release()
    return await asyncio.shield(run())


def check_origin(req, policy):
    origin = policy.origin or f"{req.url.scheme}://{req.url.netloc}"
    if policy.origin:
        if req.url.scheme != "https" or f"https://{req.url.netloc}" != origin:
            raise HTTPException(403, "HTTPS origin required")
    else:
        try:
            ip = ipaddress.ip_address(req.client.host)
        except (ValueError, AttributeError):
            raise HTTPException(403, "Local access only") from None
        if req.url.hostname not in {"localhost", "127.0.0.1", "::1"} or not (
            ip.is_loopback or policy.bridge and ip.version == 4 and ip.is_private and ip.packed[-1] == 1
        ):
            raise HTTPException(403, "Local access only")
    if req.headers.get("origin", origin) != origin or req.headers.get("sec-fetch-site", "same-origin") not in (
        "same-origin", "none"
    ):
        raise HTTPException(403, "Cross-origin request denied")
    if req.method not in {"GET","HEAD","OPTIONS"}:
        # Non-simple requests require a same-origin script. No CORS grants.
        if req.headers.get("x-trendstream") != "1":
            raise HTTPException(403, "Missing browser request guard")
        if req.headers.get("content-type","").split(";")[0].strip().lower() != "application/json":
            raise HTTPException(415, "JSON required")


async def valid(pool, key, user):
    row = await pool.fetchrow(SESSION, key)
    return row is not None and Principal(**dict(row)) == user


@asynccontextmanager
async def authorized(request, *, write=False):
    """Recheck locked session and membership for private transactions."""
    user = actor()
    async with request.app.state.analytics.pool.acquire(timeout=3) as c, c.transaction():
        row = await c.fetchrow(SESSION + (" FOR SHARE OF s,m" if write else ""), request.state.digest)
        if not row or Principal(**dict(row)) != user:
            raise HTTPException(403, "Access changed")
        yield c


class Gate:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["path"].startswith(("/static/", "/health/")):
            return await self.app(scope, receive, send)
        req = Request(scope)
        state = req.app.state
        path = scope["path"]

        async def private(message):
            if message["type"] == "http.response.start":
                from starlette.datastructures import MutableHeaders
                headers = MutableHeaders(scope=message)
                headers["Cache-Control"] = "no-store"
                headers["X-Content-Type-Options"] = "nosniff"
                headers["Content-Security-Policy"] = "default-src 'self'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'"
                headers["Referrer-Policy"] = "no-referrer"
            await send(message)

        user = None
        try:
            check_origin(req, state.policy)
            if req.method not in {"GET","HEAD"}:
                length = req.headers.get("content-length","")
                if not length.isdigit() or len(length)>6 or int(length)>131072 or "transfer-encoding" in req.headers:
                    raise HTTPException(413, "Bounded request body required")
            if path not in PUBLIC and path != "/login":
                token = req.cookies.get(state.policy.cookie, "")
                key = req.state.digest = digest(token)
                row = await state.analytics.pool.fetchrow(SESSION, key) if len(token)==43 else None
                if not row:
                    if path in ("/", "/intelligence", "/account"):
                        return await RedirectResponse("/login", 303)(scope, receive, private)
                    raise HTTPException(401, "Sign in required")
                user = Principal(**dict(row))
                if req.headers.get("x-workspace",user.space) != user.space:
                    raise HTTPException(409, "Workspace changed. Reload the page.")
        except HTTPException as exc:
            metrics.DENIED.labels("session" if exc.status_code == 401 else "policy").inc()
            return await JSONResponse({"detail":exc.detail}, exc.status_code)(scope, receive, private)
        except (asyncpg.PostgresError, OSError, TimeoutError):
            return await JSONResponse({"detail":"Session service unavailable"},503)(scope,receive,private)
        marker = principal.set(user)
        try:
            await self.app(scope, receive, private)
        finally:
            principal.reset(marker)
