import asyncio
from time import monotonic

from fastapi import APIRouter, HTTPException, Request, Response

from accounts.security import authorized, require
from accounts.storage import save_report, target

from research import metrics
from research.data import ResearchData
from research.graph import investigate
from research.schemas import Question, Report


router = APIRouter()


@router.post("/api/research", response_model=Report, tags=["research"])
async def research(body: Question, request: Request, response: Response):
    state = request.app.state
    cfg = state.research_settings
    if not cfg.enabled:
        metrics.REQUESTS.labels("disabled").inc()
        raise HTTPException(503, "Research is disabled")
    user = require()
    async with authorized(request) as c:
        rev = await target(c,body,user.space)
        body = body.model_copy(update={"revision_id":rev["id"]})
    if state.research_slots.locked():
        metrics.REQUESTS.labels("busy").inc()
        metrics.BUDGET.labels("concurrency").inc()
        raise HTTPException(429, "Research capacity reached", headers={"Retry-After": "5"})
    response.headers["Cache-Control"] = "no-store"
    async with state.research_slots:
        started = monotonic()
        metrics.ACTIVE.inc()
        outcome = "cancelled"
        job = asyncio.create_task(investigate(body, ResearchData(state.analytics.pool, state.semantic),
                                              cfg, state.research_provider))
        try:
            while not job.done():
                await asyncio.wait({job}, timeout=0.25)
                if not job.done() and await request.is_disconnected():
                    raise HTTPException(499, "Research cancelled")
            report = await job
            outcome = report.status
            async with authorized(request,write=True) as c:
                mode = "provider-assisted" if report.execution.synthesis_attempts and outcome != "provider_unavailable" else "deterministic"
                saved = await save_report(c,user,body,report,mode)
                response.headers["X-Report-ID"] = str(saved)
            if not report.findings:
                metrics.ABSTAIN.inc()
            if outcome == "error":
                response.status_code = 503
            return report
        finally:
            job.cancel()
            await asyncio.gather(job, return_exceptions=True)
            metrics.ACTIVE.dec()
            metrics.REQUESTS.labels(outcome).inc()
            metrics.LATENCY.observe(monotonic()-started)
