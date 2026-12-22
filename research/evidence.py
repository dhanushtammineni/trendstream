"""Only server-rendered statements can become findings."""
import hashlib

from .schemas import Finding


def register(registry, record):
    key = "E" + hashlib.sha256(record.model_dump_json(exclude={"id"}).encode()).hexdigest()[:16]
    registry[key] = record.model_copy(update={"id": key})
    return key


def statement(item, scope):
    values = item.values
    prefix = ", ".join(scope.names[k] for k in item.entities) if len(item.entities) == 1 else "Selection"
    prefix += f" ({item.source})"
    if item.tool == "comparison":
        return (f"{prefix} accounted for {values['mentions']} of {values['denominator']} "
                f"selected mentions ({values['share_pct']}%).")
    if item.tool == "previous":
        delta = values["delta_pp"]
        text = (f"{prefix} had {values['mentions']} mentions versus {values['previous']} previously. "
                f"Observed share changed by {delta:+g} percentage points.")
        if "current_classified" in values:
            text += (f" Negative classifications were {values['current_negative']} of "
                     f"{values['current_classified']} now and {values['previous_negative']} of "
                     f"{values['previous_classified']} previously.")
        return text
    if item.tool == "activity":
        return (f"{prefix} recorded {values['mentions']} entity mentions from "
                f"{item.start:%Y-%m-%d %H:%M} to {item.end:%Y-%m-%d %H:%M} UTC.")
    if item.tool == "sentiment":
        return (f"{prefix} had {values['positive']} positive, {values['neutral']} neutral and "
                f"{values['negative']} negative classifications across {values['mentions']} mentions "
                f"from {item.start:%Y-%m-%d %H:%M} to {item.end:%Y-%m-%d %H:%M} UTC.")
    if item.tool == "anomalies":
        if item.kind == "historical":
            return f"{prefix} · {item.metric} count {values['count']} for the {values['grain']} starting {values['bucket']}."
        return (f"{prefix} · {item.metric} at {item.start:%Y-%m-%d %H:%M} UTC. "
                f"Observed {values['observed']:g} against baseline {values['baseline']:g}.")
    if item.kind == "text":
        return f"{prefix} · A recent matched post is available for review."
    if item.kind == "topic":
        return f"{prefix} · {item.metric} “{values['phrase']}” in {values['posts']} sampled posts."
    raise ValueError("No supported rendering")


def validate(finding, registry, scope):
    item = registry.get(finding.citation)
    if (not item or item.kind in {"context", "coverage"} or item.tool != finding.section
            or finding.statement != statement(item, scope)):
        raise ValueError("Unsupported claim")
    return finding


def candidates(registry):
    # Round-robin avoids crowded time series displacing other sections.
    groups = {}
    for key, item in registry.items():
        if item.kind not in {"context", "coverage"}:
            groups.setdefault((item.tool, item.source), []).append(key)
    return [keys[i] for i in range(max(map(len, groups.values()), default=0))
            for keys in groups.values() if i < len(keys)][:32]


def findings(order, registry, scope):
    if len(set(order)) != len(order) or any(key not in registry for key in order):
        raise ValueError("Unknown or duplicate citation")
    return [validate(Finding(section=registry[key].tool, citation=key,
                             statement=statement(registry[key], scope)), registry, scope)
            for key in order]
