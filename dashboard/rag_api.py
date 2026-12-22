"""HTTP entry points for grounded questions and topic summaries."""
import asyncio
import hashlib
from collections import OrderedDict
from dataclasses import replace
from time import monotonic, perf_counter
from typing import Annotated, Literal

from fastapi import APIRouter, HTTPException, Path, Request, Response
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

from rag.pipeline import ContextSettings, Result, answer, select_context
from rag.provider import setting
from semantic.embedding import preprocess
from telemetry import histogram

from .semantic_api import SearchRequest, load_topics, retrieve

router = APIRouter(prefix="/api", tags=["Grounded AI"])
RETRIEVAL = histogram("rag_retrieval_seconds", "Time spent retrieving RAG evidence", "operation")


class AskRequest(BaseModel):
    source: Literal["all", "bluesky", "github", "hackernews"] = "all"
    model_config = ConfigDict(extra="forbid")
    question: str = Field(min_length=1, max_length=500)
    start: AwareDatetime | None = None
    end: AwareDatetime | None = None
    top_k: int | None = Field(default=None, ge=1, le=100)

    @model_validator(mode="after")
    def validate_question(self):
        self.question = preprocess(self.question)
        if not self.question:
            raise ValueError("Enter a question")
        if self.start is not None and self.end is not None and self.start >= self.end:
            raise ValueError("Start must precede end")
        return self


class Retrieval(BaseModel):
    evidence_status: str = "recent"
    start: AwareDatetime | None = None
    end: AwareDatetime | None = None
    embedding_model: str | None = None
    embedding_revision: str | None = None
    top_k: int
    min_similarity: float | None = None
    context_budget: int
    retrieved: int
    selected: int


class AskResult(Result):
    retrieval: Retrieval


class SummaryResult(AskResult):
    run_id: int
    cluster_index: int
    label: str


class RAGService:
    def __init__(self, provider, context=None, ttl=None):
        self.provider = provider
        self.context = context if context is not None else ContextSettings.from_env()
        self.ttl = ttl if ttl is not None else setting("RAG_SUMMARY_TTL_SECONDS", 900, 0, 86400)
        self.cache = OrderedDict()
        self.locks = tuple(asyncio.Lock() for _ in range(32))

    async def summarize(self, run, topic):
        posts = [post.model_dump() for post in topic.representatives]
        sources, evidence = select_context(posts, self.context, ranked=False)
        # Topic runs are immutable, but representatives can disappear during retention.
        key = (run.run_id, topic.cluster_index, topic.label, tuple(
            (post.event_id, hashlib.sha256(post.post_text.encode()).digest(), post.occurred_at) for post in topic.representatives
        ))
        async with self.locks[hash(key) % len(self.locks)]:
            for expired in list(self.cache):
                if self.cache[expired][0] <= monotonic():
                    del self.cache[expired]
            entry = self.cache.get(key)
            if entry and monotonic() < entry[0]:
                self.cache.move_to_end(key)
                return entry[1].model_copy(update={"cached": True})
            result = await answer(
                "Summarize the main shared themes in these representative posts. "
                "Describe disagreements if evidenced. Refer only to this sample.",
                sources, evidence, self.provider,
            )
            if self.ttl and result.status in {"answered", "insufficient_evidence"}:
                deadline = monotonic() + self.ttl
                self.cache[key] = (deadline, result)

                def expire():
                    if self.cache.get(key, (None,))[0] == deadline:
                        self.cache.pop(key)

                asyncio.get_running_loop().call_later(self.ttl, expire)
                self.cache.move_to_end(key)
                if len(self.cache) > 256:
                    self.cache.popitem(last=False)
            return result


@router.post("/ask")
async def ask(body: AskRequest, request: Request, response: Response) -> AskResult:
    started = perf_counter()
    response.headers["Cache-Control"] = "no-store"
    service = request.app.state.rag
    config = service.context
    top_k = body.top_k if body.top_k is not None else config.top_k
    metadata = Retrieval(top_k=top_k, min_similarity=config.min_similarity, context_budget=config.budget,
                         start=body.start, end=body.end, retrieved=0, selected=0)
    sources, evidence = [], []
    if service.provider is not None:
        with RETRIEVAL.labels("ask").time():
            found = await retrieve(
                SearchRequest(source=body.source, query=body.question, start=body.start, end=body.end, top_k=top_k),
                request.app.state.semantic, request.app.state.analytics.pool,
            )
        sources, evidence = select_context(
            [match.model_dump() for match in found.matches], replace(config, top_k=top_k),
        )
        metadata = metadata.model_copy(update=dict(
            start=found.start, end=found.end, evidence_status=found.evidence_status, embedding_model=found.model_name,
            embedding_revision=found.model_revision, retrieved=len(found.matches), selected=len(sources),
        ))
    result = await answer(body.question, sources, evidence, service.provider)
    return AskResult(**result.model_dump(exclude={"total_ms"}), retrieval=metadata,
                     total_ms=(perf_counter() - started) * 1000)


@router.post("/topics/{run_id}/{cluster_index}/summary")
async def topic_summary(
    request: Request, response: Response,
    run_id: Annotated[int, Path(ge=1, le=9223372036854775807)],
    cluster_index: Annotated[int, Path(ge=0, le=2147483647)],
) -> SummaryResult:
    started = perf_counter()
    response.headers["Cache-Control"] = "no-store"
    service = request.app.state.rag
    with RETRIEVAL.labels("summary").time():
        run = await load_topics(request, 1, run_id=run_id, cluster_index=cluster_index)
    if run is None or not run.topics:
        raise HTTPException(404, "Topic unavailable")
    topic = run.topics[0]
    result = await service.summarize(run, topic)
    model = request.app.state.semantic.model
    return SummaryResult(
        **result.model_dump(exclude={"total_ms"}), total_ms=(perf_counter() - started) * 1000,
        run_id=run_id, cluster_index=cluster_index, label=topic.label,
        retrieval=Retrieval(start=run.window_start, end=run.window_end, embedding_model=model.name,
                            embedding_revision=model.revision, top_k=service.context.top_k,
                            context_budget=service.context.budget, retrieved=len(topic.representatives),
                            selected=len(result.sources)),
    )
