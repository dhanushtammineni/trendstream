import asyncio
import os
import secrets
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path
from typing import Annotated, Literal

import asyncpg
import httpx
from dotenv import load_dotenv
from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from accounts.identity import router as identity_router
from accounts.api import router as workspace_router
from accounts.security import Gate, Policy, HASHER, actor, valid
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.exceptions import RedisError

from rag.provider import OpenAIProvider, ProviderSettings
from research.config import Settings
from telemetry import serve

from .analytics import AnalyticsWindow, Categories, Count, Snapshot, Spikes, Volume
from .intelligence_api import router as intelligence_router
from .live import DATABASE_ERRORS, AnalyticsService
from .metrics import RequestMetrics
from .rag_api import RAGService, router as rag_router
from .research_api import router as research_router
from .semantic_api import SemanticService, router as semantic_router

STATIC = Path(__file__).with_name("static")


def positive_setting(name, default):
    value = int(os.getenv(name, str(default)))
    if value < 1:
        raise ValueError(f"{name} must be a positive integer")
    return value


@asynccontextmanager
async def lifespan(app):
    load_dotenv()
    app.state.policy = Policy.load()
    app.state.password_slots = asyncio.Semaphore(2)
    app.state.dummy_hash = await asyncio.to_thread(HASHER.hash, secrets.token_urlsafe(32))
    await asyncio.to_thread(serve)
    windows = tuple(sorted(set(map(int, os.getenv(
        "ANALYTICS_WINDOWS_MINUTES", "15,60,360,1440"
    ).split(",")))))
    if len(windows) > 8 or not all(1 <= window <= 1440 for window in windows):
        raise ValueError("Configure up to eight analytics windows, each 1–1440 minutes")
    ttl = positive_setting("ANALYTICS_CACHE_TTL_SECONDS", 10)
    interval = positive_setting("ANALYTICS_SNAPSHOT_INTERVAL_SECONDS", 10)
    heartbeat = positive_setting("ANALYTICS_HEARTBEAT_SECONDS", 15)
    async with asyncpg.create_pool(
        dsn=os.environ["DATABASE_URL"], min_size=0, max_size=5, timeout=3, command_timeout=5
    ) as pool:
        async with Redis.from_url(
            os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0"),
            socket_connect_timeout=1, socket_timeout=1, retry=Retry(NoBackoff(), 0),
        ) as redis, httpx.AsyncClient(trust_env=False) as llm_client:
            service = AnalyticsService(pool, redis, windows, ttl, interval, heartbeat)
            app.state.analytics = service
            app.state.semantic = SemanticService()
            llm_settings = ProviderSettings.from_env()
            app.state.rag = RAGService(OpenAIProvider(llm_settings, llm_client) if llm_settings else None)
            cfg = app.state.research_settings = Settings.from_env()
            app.state.research_slots = asyncio.Semaphore(cfg.concurrency)
            app.state.research_provider = (
                OpenAIProvider(replace(llm_settings, attempts=1), llm_client)
                if cfg.provider and llm_settings else None
            )
            tasks = [asyncio.create_task(service.publish()), asyncio.create_task(service.subscribe())]
            try:
                yield
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)


app = FastAPI(title="TrendStream Analytics", lifespan=lifespan)
app.add_middleware(RequestMetrics)
app.add_middleware(Gate)
app.include_router(identity_router)
app.include_router(workspace_router)
app.include_router(semantic_router)
app.include_router(rag_router)
app.include_router(intelligence_router)
app.include_router(research_router)
app.mount("/static", StaticFiles(directory=STATIC), name="static")


@app.exception_handler(RequestValidationError)
async def invalid_request(request, exc):
    return JSONResponse({"detail":"Check the submitted fields and bounds."},422)


@app.get("/login", include_in_schema=False)
async def login_page():
    return FileResponse(STATIC / "login.html")


@app.get("/account", include_in_schema=False)
async def account_page():
    return FileResponse(STATIC / "account.html")


async def service_for(request: Request) -> AnalyticsService:
    return request.app.state.analytics


Service = Annotated[AnalyticsService, Depends(service_for)]


class WindowOptions(BaseModel):
    windows: tuple[int, ...]
    default: int
    stale_after_seconds: int


class Readiness(BaseModel):
    status: Literal["ready", "degraded", "unavailable"]
    postgres: bool
    redis: bool


def default_window(service):
    return 60 if 60 in service.windows else service.windows[0]


async def select_window(service: Service, minutes: Annotated[int | None, Query(ge=1, le=1440)] = None):
    if minutes is None:
        return default_window(service)
    if minutes not in service.windows:
        raise HTTPException(422, detail={"allowed_minutes": service.windows})
    return minutes


Window = Annotated[int, Depends(select_window)]


async def load_snapshot(service: Service, window: Window,
                        source: Literal["all", "bluesky", "hackernews", "github"] = "all") -> Snapshot:
    try:
        return await service.snapshot(window) if source == 'all' else await service.snapshot(window, source)
    except DATABASE_ERRORS as exc:
        raise HTTPException(503, "Analytics database unavailable") from exc


CurrentSnapshot = Annotated[Snapshot, Depends(load_snapshot)]


@app.get("/", include_in_schema=False)
async def index():
    return FileResponse(STATIC / "index.html")


@app.get("/intelligence", include_in_schema=False)
async def intelligence():
    return FileResponse(STATIC / "intelligence.html")


@app.get("/health/live")
async def liveness() -> dict[str, str]:
    return {"status": "alive"}


@app.get("/health/ready", responses={503: {"model": Readiness}})
async def readiness(service: Service, response: Response) -> Readiness:
    async def postgres_available():
        try:
            async with service.pool.acquire(timeout=3) as conn:
                return await conn.fetchval(
                    """
                    SELECT to_regclass('post_counts') IS NOT NULL
                       AND to_regclass('active_users') IS NOT NULL
                       AND to_regclass('hashtag_counts') IS NOT NULL
                       AND to_regclass('language_counts') IS NOT NULL
                    """, timeout=3,
                )
        except DATABASE_ERRORS:
            return False

    async def redis_available():
        try:
            return bool(await service.redis.ping())
        except RedisError:
            return False

    postgres, redis = await asyncio.gather(postgres_available(), redis_available())
    if not postgres:
        response.status_code = 503
        return Readiness(status="unavailable", postgres=postgres, redis=redis)
    return Readiness(status="ready" if redis else "degraded", postgres=postgres, redis=redis)


@app.get("/api/windows")
async def windows(service: Service) -> WindowOptions:
    return WindowOptions(
        windows=service.windows, default=default_window(service),
        stale_after_seconds=max(30, service.ttl + 3 * service.interval),
    )


@app.get("/api/snapshot")
async def snapshot(data: CurrentSnapshot) -> Snapshot:
    return data


def window_fields(data: Snapshot) -> dict:
    return data.model_dump(include=set(AnalyticsWindow.model_fields))


@app.get("/api/posts/total")
async def total_posts(data: CurrentSnapshot) -> Count:
    return Count(**window_fields(data), count=data.total_posts)


@app.get("/api/users/active")
async def active_users(data: CurrentSnapshot) -> Count:
    return Count(**window_fields(data), count=data.active_users)


@app.get("/api/hashtags/trending")
async def trending_hashtags(data: CurrentSnapshot) -> Categories:
    return Categories(**window_fields(data), items=data.hashtags)


@app.get("/api/languages")
async def language_distribution(data: CurrentSnapshot) -> Categories:
    return Categories(**window_fields(data), items=data.languages)


@app.get("/api/posts/volume")
async def post_volume(data: CurrentSnapshot) -> Volume:
    return Volume(**window_fields(data), items=data.volume)


@app.get("/api/trends/spikes")
async def trend_spikes(data: CurrentSnapshot) -> Spikes:
    return Spikes(**window_fields(data), items=data.spikes)


@app.get("/api/events", response_class=StreamingResponse, responses={
    200: {"content": {"text/event-stream": {}}},
})
async def events(request: Request, service: Service, window: Window):
    user = actor()

    async def checked():
        stream = service.events(window)
        try:
            async for message in stream:
                if not await valid(service.pool, request.state.digest, user):
                    break
                yield message
        finally:
            await stream.aclose()

    return StreamingResponse(checked(), media_type="text/event-stream", headers={
        "Cache-Control": "no-cache, no-transform",
        "X-Accel-Buffering": "no",
    })
