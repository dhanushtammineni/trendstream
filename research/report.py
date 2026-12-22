import re
from time import monotonic

from .evidence import candidates, findings
from .schemas import Report


def render(run):
    usable = candidates(run.registry)
    if "gain" in run.query.question.lower():
        usable.sort(key=lambda key: run.registry[key].tool != "previous")
    order = list(dict.fromkeys(run.selected + usable))[:10]
    claims = findings(order, run.registry, run.scope)
    if claims and re.search(r"\b(why|cause|caused|causes)\b", run.query.question.lower()):
        run.limits.append("The evidence can describe changes and coincident themes but cannot identify a cause.")
    status = run.status
    if not status:
        if not claims:
            status = "insufficient_evidence"
        elif run.limits or run.execution.failures:
            status = "partial"
        else:
            status = "complete"
    if status == "clarification_required":
        summary = "Specify the tracked entities, metric and period using the filters and question."
    elif claims:
        summary = claims[0].statement + " [" + claims[0].citation + "]"
    else:
        summary = "No supported finding for this selection."
    run.execution.elapsed_ms = round((monotonic()-run.started)*1000)
    limits = list(dict.fromkeys(run.limits))
    if run.scope:
        limits.append("Observed matches only. Missing intervals are unknown. Voice share is not market share.")
        if run.query.start < run.scope.recent_from:
            limits.append("Finalized statistics cannot recover expired text or exact historical authors.")
    return Report(status=status, question=run.query.question, scope=run.scope, plan=run.plan,
                  summary=summary, findings=claims, evidence=list(run.registry.values()),
                  limitations=limits, execution=run.execution,
                  conclusion="These observations do not establish causation." if claims else
                  "No conclusion can be drawn from the available evidence.")
