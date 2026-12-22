import asyncio
import os
import logging
from datetime import UTC, datetime, timedelta
from typing import Annotated, Literal

from fastapi import APIRouter, HTTPException, Query, Request, Response
from pydantic import AwareDatetime, BaseModel, Field, computed_field

from semantic.config import ModelSettings, retention_days
from semantic.embedding import Embedder, preprocess
from semantic.store import search_embeddings
from telemetry import counter, histogram, measure

from .live import DATABASE_ERRORS

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api", tags=["Semantic analytics"])
SEARCH_DURATION = histogram("semantic_search_seconds", "Semantic retrieval including query embedding")
SEARCH_FAILURES = counter("semantic_search_failures", "Failed semantic retrieval calls")


class SemanticService:
    def __init__(self):
        self.model = ModelSettings.from_env()
        self.days = retention_days()
        self.embedder = Embedder(self.model)
        self.query_slot = asyncio.Lock()


class SearchRequest(BaseModel):
    source: Literal["all", "bluesky", "github", "hackernews"] = "all"
    query: str = Field(min_length=1, max_length=500)
    top_k: int = Field(default=10, ge=1, le=100)
    start: AwareDatetime | None = None
    end: AwareDatetime | None = None


class PostResult(BaseModel):
    event_id: str
    source_url: str | None = None
    post_text: str
    occurred_at: AwareDatetime


    @computed_field
    @property
    def source(self) -> str:
        prefix = self.event_id.partition(":")[0]
        return prefix if prefix in ("github", "hackernews") else "bluesky"


class SearchMatch(PostResult):
    similarity: float


class SearchResults(BaseModel):
    evidence_status: Literal["recent", "clipped", "expired"] = "recent"
    model_name: str
    model_revision: str
    start: AwareDatetime
    end: AwareDatetime
    matches: list[SearchMatch]


class TopicResult(BaseModel):
    cluster_index: int
    label: str
    member_count: int
    representatives: list[PostResult]


class RunResult(BaseModel):
    run_id: int
    window_start: AwareDatetime
    window_end: AwareDatetime
    created_at: AwareDatetime
    status: Literal["empty", "insufficient_samples", "complete"]
    sample_count: int
    noise_count: int
    topics: list[TopicResult]


@router.post("/search")
async def search(body: SearchRequest, request: Request, response: Response) -> SearchResults:
    response.headers["Cache-Control"] = "no-store"
    return await retrieve(body, request.app.state.semantic, request.app.state.analytics.pool)


async def retrieve(body: SearchRequest, service: SemanticService, pool) -> SearchResults:
    with measure(SEARCH_DURATION, SEARCH_FAILURES):
        return await retrieve_matches(body, service, pool)


async def retrieve_matches(body: SearchRequest, service: SemanticService, pool) -> SearchResults:
    text = preprocess(body.query)
    if not text:
        raise HTTPException(422, "Enter a search query")
    now = datetime.now(UTC)
    cutoff = now - min(timedelta(days=service.days), timedelta(hours=int(os.getenv("RAW_HOURS", 24))))
    start = body.start if body.start is not None else cutoff
    end = body.end if body.end is not None else now
    if start >= end:
        raise HTTPException(422, "Search start must precede end")
    start = max(start, cutoff)
    end = min(end, now)
    matches = []
    if start < end:
        try:
            await asyncio.wait_for(service.query_slot.acquire(), timeout=5)
        except TimeoutError as exc:
            raise HTTPException(503, "Search is busy. Try again shortly.") from exc
        try:
            vector = (await service.embedder.encode([text]))[0]
        except Exception as exc:
            logger.warning("Query embedding unavailable (%s)", type(exc).__name__)
            raise HTTPException(503, "Search model unavailable") from exc
        finally:
            service.query_slot.release()
        try:
            matches = await search_embeddings(pool, service.model.key, vector, start, end, body.top_k, **({} if body.source == 'all' else {'source': body.source}))
        except DATABASE_ERRORS as exc:
            raise HTTPException(503, "Semantic database unavailable") from exc
    return SearchResults(
        evidence_status="expired" if end <= cutoff else "clipped" if body.start and body.start < cutoff else "recent",
        model_name=service.model.name, model_revision=service.model.revision,
        start=start if start < end else (body.start or cutoff),
        end=end if start < end else (body.end or now),
        matches=[SearchMatch(**match) for match in matches],
    )


@router.get("/topics")
async def latest_topics(
    request: Request, response: Response, limit: Annotated[int, Query(ge=1, le=50)] = 12,
) -> RunResult | None:
    response.headers["Cache-Control"] = "no-store"
    return await load_topics(request, limit)


async def load_topics(request, limit, *, run_id=None, cluster_index=None):
    service = request.app.state.semantic
    pool = request.app.state.analytics.pool
    cutoff = datetime.now(UTC) - min(timedelta(days=service.days), timedelta(hours=int(os.getenv("RAW_HOURS", 24))))
    try:
        async with pool.acquire(timeout=5) as conn:
            async with conn.transaction(readonly=True, isolation="repeatable_read"):
                run = await conn.fetchrow(
                    """
                    SELECT run_id, window_start, window_end, created_at, status, sample_count, noise_count
                    FROM semantic_topic_runs
                    WHERE model_key = $1 AND window_start >= $2
                        AND ($3::bigint IS NULL OR run_id = $3)
                    ORDER BY run_id DESC LIMIT 1
                    """, service.model.key, cutoff, run_id,
                )
                if run is None:
                    return None
                rows = await conn.fetch(
                    """
                    WITH selected AS (
                        SELECT cluster_index, label, member_count FROM semantic_topics
                        WHERE run_id = $1 AND ($3::integer IS NULL OR cluster_index = $3)
                        ORDER BY member_count DESC, cluster_index LIMIT $2
                    )
                    SELECT t.*, e.source_url, e.event_id, e.post_text, e.occurred_at
                    FROM selected t
                    LEFT JOIN semantic_topic_members m ON m.run_id = $1
                        AND m.cluster_index = t.cluster_index AND m.representative_rank IS NOT NULL
                    LEFT JOIN semantic_embeddings e ON e.model_key = m.model_key AND e.event_id = m.event_id
                    ORDER BY t.member_count DESC, t.cluster_index, m.representative_rank
                    """, run["run_id"], limit, cluster_index,
                )
    except DATABASE_ERRORS as exc:
        raise HTTPException(503, "Semantic database unavailable") from exc
    topics = {}
    for row in rows:
        index = row["cluster_index"]
        if index not in topics:
            topics[index] = TopicResult(
                cluster_index=index, label=row["label"], member_count=row["member_count"], representatives=[],
            )
        if row["event_id"] is not None:
            topics[index].representatives.append(PostResult(
                event_id=row["event_id"], source_url=row.get("source_url"), post_text=row["post_text"], occurred_at=row["occurred_at"],
            ))
    return RunResult(**run, topics=list(topics.values()))
