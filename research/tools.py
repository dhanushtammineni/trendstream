"""LangChain tools bind all authority to the resolved request, never model arguments."""
from collections import Counter, defaultdict

from langchain.tools import tool

from .schemas import Arguments, Evidence, Result

DESCRIPTIONS = {
    "context": "Resolve the selected project, watchlist revision and entities.",
    "coverage": "Inspect the retention fence and observed data availability.",
    "activity": "Measure observed mention counts over time.",
    "comparison": "Compute share of mentions among selected entities.",
    "previous": "Compare mentions and voice share to the previous equal interval.",
    "sentiment": "Inspect attributable tone counts and trends.",
    "anomalies": "Find retained alerts and finalized anomaly counts.",
    "semantic": "Find matching recent posts by local vector similarity.",
    "topics": "Identify repeated or emerging phrases in scoped recent matches.",
}


def sources(scope):
    if scope.query.source != "all":
        return [scope.query.source]
    text = scope.query.question.lower()
    selected = [key for key, words in (("hackernews", ("hacker news", "hackernews")),
                ("github", ("github",)), ("bluesky", ("bluesky",))) if any(w in text for w in words)]
    return selected or (["bluesky", "hackernews", "github"]
                        if "sources" in text or "platforms" in text else ["all"])


def totals(points):
    counts = Counter()
    for _, _, key, n, *_ in points:
        counts[key] += n
    return counts


async def analyze(name, data, scope, limit, source):
    q = scope.query
    result = Result()
    start, end = q.start, q.end

    def add(metric, values, *, kind="statistic", keys=None, lo=start, hi=end, **kwargs):
        result.records.append(Evidence(tool=name, kind=kind, metric=metric, values=values,
            source=source, start=lo, end=hi, entities=keys or q.entities,
            revision_id=q.revision_id, **kwargs))

    if name == "context":
        add("Selected entities", scope.names, kind="context")
    elif name == "coverage":
        available = await data.availability(scope, source)
        add("Retention boundaries", {"recent_from": scope.recent_from.isoformat(),
            "sealed_before": scope.sealed_before.isoformat() if scope.sealed_before else None,
            **available},
            kind="coverage")
    elif name in ("semantic", "topics"):
        lo = max(start, scope.recent_from, scope.effective_at)
        hi = min(end, scope.superseded_at or end)
        if lo >= hi:
            result.limits.append("No retained text in this revision and period.")
        else:
            if lo > start or hi < end:
                result.limits.append("Text covers only the retained revision overlap.")
            narrowed = scope.model_copy(update={"query": q.model_copy(update={"source": source})})
            if name == "semantic":
                for row in await data.semantic_posts(narrowed, lo, hi, limit):
                    add("Recent matching post", {"excerpt": row["body"][:400],
                        "similarity": round(row["similarity"], 4), "platform": row["source"]},
                        kind="text", lo=lo, hi=hi, url=row["source_url"], occurred_at=row["occurred_at"])
            else:
                for row in await data.topics(narrowed, lo, hi, limit):
                    add("Repeated phrase" if row["change"] is None else "Emerging phrase",
                        row, kind="topic", lo=lo, hi=hi, coverage="Up to 20 matching posts per interval")
    elif name == "anomalies":
        narrowed = scope.model_copy(update={"query": q.model_copy(update={"source": source})})
        recent, history = await data.anomalies(narrowed, limit)
        for row in recent:
            add(row["kind"], {k: row[k] for k in ("observed", "baseline", "severity")},
                keys=[row["entity_key"]], kind="anomaly", lo=row["hour_start"], hi=row["hour_end"])
        for row in history[:limit-len(recent)]:
            key, kind = row["dimension"].split(":", 1)
            add("Finalized " + kind, {"count": row["n"], "grain": q.grain,
                "bucket": row["bucket"].isoformat()}, keys=[key], kind="historical")
        if source == "bluesky":
            result.limits.append("The combined anomaly baseline cannot isolate Bluesky.")
    else:
        points, limits = await data.period(scope, start, end, source)
        result.limits.extend(limits)
        counts = totals(points)
        total = sum(counts.values())
        history = any(p[-1] for p in points)
        kind = "historical" if history and all(p[-1] for p in points) else "statistic"
        if name == "comparison":
            for key, n in counts.most_common():
                add("Share of selected mentions", {"mentions": n, "denominator": total,
                    "share_pct": round(100*n/total, 3)}, kind=kind, keys=[key])
        elif name == "previous" and total:
            old, gaps = await data.period(scope, scope.previous_start, start, source)
            result.limits.extend(gaps)
            prior = totals(old)
            before = sum(prior.values())
            changes = []
            for key, n in counts.items():
                if prior[key]:
                    change = 100*(n/total-prior[key]/before)
                    changes.append((change, key, n))
            for change, key, n in sorted(changes, reverse=True):
                current_scores = [p for p in points if p[2] == key]
                previous_scores = [p for p in old if p[2] == key]
                tone = {}
                if any(word in q.question.lower() for word in ("sentiment", "negative", "positive", "tone")):
                    for label, sample in (("current", current_scores), ("previous", previous_scores)):
                        tone[label + "_negative"] = sum(p[6] for p in sample)
                        tone[label + "_classified"] = sum(sum(p[4:7]) for p in sample)
                add("Observed share change", {"mentions": n, "previous": prior[key],
                    "denominator": total, "previous_denominator": before,
                    "delta_pp": round(change, 3), "split": start.isoformat(), **tone},
                    lo=scope.previous_start, kind=kind, keys=[key])
            if len(changes) < len(q.entities):
                result.limits.append("Some entities lack observations in both comparison windows.")
            if history != any(p[-1] for p in old):
                result.limits.append("Comparison combines finalized and recent observations.")
        elif name == "activity" and total:
            add("Observed entity mentions", {"mentions": total}, kind=kind)
            buckets = Counter()
            for lo, hi, key, n, *_, sealed in points:
                buckets[lo, hi, sealed] += n
            for (lo, hi, sealed), n in sorted(buckets.items())[-limit:]:
                add("Mentions in bucket", {"mentions": n}, lo=lo, hi=hi,
                    kind="historical" if sealed else "statistic")
        elif name == "sentiment":
            scores = defaultdict(Counter)
            for lo, hi, key, n, pos, neu, neg, sealed in points:
                scores[key].update(positive=pos, neutral=neu, negative=neg)
            for key, scores_for_key in scores.items():
                classified = sum(scores_for_key.values())
                if classified:
                    add("Attributed post tone", {**scores_for_key, "classified": classified,
                        "mentions": counts[key], "negative_pct": round(100*scores_for_key["negative"]/classified, 3)},
                        kind=kind, keys=[key])
                if classified < counts[key]:
                    result.limits.append("Unclassified or ambiguous matches are excluded from tone shares.")
            scored = [p for p in points if sum(p[4:7])]
            for lo, hi, key, n, pos, neu, neg, sealed in scored[-limit:]:
                add("Tone in bucket", dict(positive=pos, neutral=neu, negative=neg, mentions=n),
                    lo=lo, hi=hi, keys=[key], kind="historical" if sealed else "statistic")
    if not result.records:
        result.limits.append(f"No usable {name} evidence for {source}.")
    return result


def build_tools(data, scope):
    def bind(name, description):
        @tool(name, args_schema=Arguments, description=description)
        async def execute(limit: int = 5) -> Result:
            result = Result()
            for source in ([scope.query.source] if name == "context" else sources(scope)):
                part = await analyze(name, data, scope, limit, source)
                result.records.extend(part.records)
                result.limits.extend(part.limits)
            return Result.model_validate(result.model_dump())
        return execute
    return {key: bind(key, desc) for key, desc in DESCRIPTIONS.items()}
