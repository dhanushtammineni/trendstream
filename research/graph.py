"""A finite graph per request. No checkpoints, conversation memory or background jobs."""
import asyncio
from time import monotonic

from langgraph.graph import END, START, StateGraph
from langsmith import tracing_context

from rag.provider import ProviderError

from . import metrics
from .data import ScopeError
from .evidence import candidates, findings
from .execution import execute, exhausted
from .planning import follow_up, local_plan, resolve_entities, unsupported
from .provider import structured
from .report import render
from .schemas import Call, Question
from .state import Run, State
from .tools import build_tools


def build_graph(data, cfg, provider):
    tools = {}

    async def resolve(state):
        run = state["run"]
        try:
            async with asyncio.timeout(cfg.tool_timeout):
                run.scope = resolve_entities(await data.resolve(Question.model_validate(run.query)))
                if not run.scope:
                    raise ScopeError
        except ScopeError:
            run.status = "clarification_required"
            run.limits.append("Select a valid project, watchlist, revision and entity set.")
        return state

    async def assess(state):
        run = state["run"]
        tools.update(build_tools(data, run.scope))
        await execute(run, tools, [Call(tool="context"), Call(tool="coverage")], cfg)
        limitation = unsupported(run.scope)
        if limitation:
            run.status = "insufficient_evidence"
            run.limits.append(limitation)
        return state

    async def model(run, phase, options=None):
        if not cfg.provider:
            return None
        if provider is None:
            run.status = "provider_unavailable"
            return None
        for attempt in range(getattr(cfg, phase)):
            if phase == "planning":
                run.execution.plan_attempts += 1
            else:
                run.execution.synthesis_attempts += 1
            try:
                result = await structured(provider, phase, run, options)
                if options is not None:
                    if set(result.citations) - options.keys():
                        raise ValueError("Invalid citation")
                    findings(result.citations, run.registry, run.scope)
                return result
            except (TimeoutError, ProviderError) as exc:
                metrics.PROVIDER.labels(phase).inc()
                if isinstance(exc, ProviderError) and exc.reason not in (
                        "provider_timeout", "provider_connection_error", "provider_rate_limited"):
                    break
                if attempt + 1 < getattr(cfg, phase):
                    await asyncio.sleep(0.1 * 2**attempt)
            except ValueError:
                metrics.PROVIDER.labels(phase).inc()
                if options is not None:
                    metrics.CITATIONS.inc()
                break
            except Exception:
                metrics.PROVIDER.labels(phase).inc()
                break
        run.execution.failures.append(phase + "_provider")
        run.limits.append("Provider output unavailable or rejected. Using verified local results.")
        run.status = "provider_unavailable"
        return None

    async def plan(state):
        run = state["run"]
        started = monotonic()
        try:
            fallback = local_plan(run.scope)
            if fallback.intent == "clarify":
                run.plan = fallback
            else:
                run.plan = await model(run, "planning") or fallback
                if run.status == "provider_unavailable" and not run.limits:
                    run.limits.append("No research provider configured. Using the local planner.")
        finally:
            metrics.PLANNING.observe(monotonic()-started)
        return state

    async def validate_plan(state):
        run = state["run"]
        run.pending = [c for c in run.plan.calls if c.tool not in {"context", "coverage"}]
        if not run.pending and run.plan.intent != "clarify":
            run.plan = local_plan(run.scope)
            run.pending = run.plan.calls
            run.limits.append("The proposed plan lacked analytical tools. Used the local plan.")
        if run.plan.intent == "clarify" or not run.pending:
            run.status = "clarification_required"
            run.pending = []
        return state

    async def research(state):
        run = state["run"]
        run.execution.iterations += 1
        await execute(run, tools, run.pending, cfg)
        return state

    async def evaluate(state):
        run = state["run"]
        run.pending = follow_up(run.scope, set(run.execution.steps), run.registry.values())
        if run.pending:
            if run.execution.iterations >= cfg.iterations:
                exhausted(run, "iterations")
                run.pending = []
            elif len(run.execution.steps) >= cfg.calls:
                exhausted(run, "calls")
                run.pending = []
        return state

    async def synthesize(state):
        run = state["run"]
        keys = candidates(run.registry)
        if keys and not run.status:
            options = {key: {"tool": run.registry[key].tool, "kind": run.registry[key].kind,
                             "source": run.registry[key].source} for key in keys}
            selected = await model(run, "synthesis", options)
            run.selected = selected.citations if selected else []
        return state

    async def verify(state):
        run = state["run"]
        run.report = render(run)
        return state

    graph = StateGraph(State)
    for node in (resolve, assess, plan, validate_plan, research, evaluate, synthesize, verify):
        graph.add_node(node.__name__, node)
    graph.add_edge(START, "resolve")
    graph.add_conditional_edges("resolve", lambda s: "verify" if s["run"].status else "assess")
    graph.add_conditional_edges("assess", lambda s: "verify" if s["run"].status else "plan")
    graph.add_edge("plan", "validate_plan")
    graph.add_conditional_edges("validate_plan", lambda s: "research" if s["run"].pending else "verify")
    graph.add_edge("research", "evaluate")
    graph.add_conditional_edges("evaluate", lambda s: "research" if s["run"].pending else "synthesize")
    graph.add_edge("synthesize", "verify")
    graph.add_edge("verify", END)
    return graph.compile()


async def investigate(query, data, cfg, provider=None):
    run = Run(query)
    try:
        with tracing_context(enabled=False):
            async with asyncio.timeout(cfg.deadline):
                await build_graph(data, cfg, provider).ainvoke({"run": run}, {"recursion_limit": 24})
    except TimeoutError:
        exhausted(run, "deadline")
        run.status = "partial" if candidates(run.registry) else "error"
    except Exception:
        run.limits.append("Research service unavailable.")
        run.status = "partial" if candidates(run.registry) else "error"
    finally:
        metrics.ITERATIONS.observe(run.execution.iterations)
    return run.report or render(run)
