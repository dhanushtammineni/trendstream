import asyncio
from time import monotonic

from . import metrics
from .evidence import register
from .schemas import Result


def exhausted(run, budget):
    metrics.BUDGET.labels(budget).inc()
    run.limits.append(f"Research {budget} budget reached.")


async def execute(run, tools, calls, cfg):
    for call in calls:
        if len(run.execution.steps) >= cfg.calls:
            exhausted(run, "calls")
            break
        name = call.tool
        run.execution.steps.append(name)
        metrics.CALLS.labels(name).inc()
        started = monotonic()
        try:
            async with asyncio.timeout(cfg.tool_timeout):
                result = Result.model_validate(await tools[name].ainvoke(call.args.model_dump()))
            run.results[name] = [register(run.registry, item) for item in result.records]
            run.limits.extend(result.limits)
        except Exception as exc:
            metrics.FAILURES.labels(name).inc()
            reason = "timeout" if isinstance(exc, TimeoutError) else "unavailable"
            run.execution.failures.append(f"{name}_{reason}")
            run.limits.append(f"{name} {reason}.")
        finally:
            metrics.TOOLS.labels(name).observe(monotonic()-started)
