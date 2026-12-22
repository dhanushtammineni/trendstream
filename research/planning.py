"""Local intent routing also provides a safe fallback for invalid model plans."""
import re

from .schemas import Call, Plan

NEEDS = {
    "comparison": ["comparison", "previous"],
    "change": ["activity", "previous", "comparison"],
    "sentiment": ["sentiment", "previous"],
    "anomalies": ["anomalies"],
    "themes": ["topics"],
    "report": ["activity", "comparison", "previous", "sentiment", "anomalies", "topics"],
    "activity": ["activity"],
    "sources": ["activity", "comparison", "topics"],
    "evidence": ["semantic"],
    "clarify": [],
}


def resolve_entities(scope):
    """Explicit names can narrow a selection, never add another entity."""
    text = scope.query.question.casefold()
    matches = {}
    for key, name in scope.names.items():
        for alias in {key, name.casefold()}:
            for match in re.finditer(r"(?<!\w)" + re.escape(alias) + r"(?!\w)", text):
                matches.setdefault(match.span(), set()).add(key)
    if any(len(keys) > 1 for keys in matches.values()):
        return None
    named = {key for keys in matches.values() for key in keys}
    pair = re.search(r"\b(?:versus|vs)\b|\bcompare\s+.+?\s+(?:and|against)\s+", text)
    filters = ("period", "source", "hacker news", "bluesky", "github", "mentions", "sentiment",
               "activity", "volume", "themes", "watchlist", "competitors", "anomalies")
    if pair and len(named) < 2 and not any(w in text for w in filters):
        return None
    if not named or "share of voice" in text:
        return scope
    names = {key: name for key, name in scope.names.items() if key in named}
    return scope.model_copy(update={"query": scope.query.model_copy(update={"entities": list(names)}),
                                    "names": names})


def local_plan(scope):
    text = scope.query.question.casefold()
    intents = []
    for intent, pattern in (
        ("report", r"report|briefing|overview"),
        ("sentiment", r"sentiment|negative|positive|tone"),
        ("anomalies", r"anomal|spike|unusual|outlier|surge"),
        ("themes", r"themes?|topics?|launch|phrases?"),
        ("sources", r"platforms|sources|discussions differ|how do .* differ"),
        ("comparison", r"compet|compar|share of voice|versus|\bvs\b"),
        ("change", r"prior|previous|change|grew|increas|declin|gain"),
        ("activity", r"activit|trend|mentions?|volum"),
        ("evidence", r"posts?|examples?|evidence|comments?|semantic"),
    ):
        if re.search(pattern, text):
            intents.append(intent)
    if not intents or re.search(r"\b(it|that product|this company)\b", text) and len(scope.names) > 1:
        return Plan(intent="clarify", calls=[])
    tools = dict.fromkeys(tool for intent in intents for tool in NEEDS[intent])
    return Plan(intent=intents[0], calls=[Call(tool=t) for t in tools])


def unsupported(scope):
    text = scope.query.question.casefold()
    if re.search(r"\b(unique|distinct)\s+(users|authors|people)\b", text):
        return "Exact unique authors cannot be reconstructed from additive history."
    if re.search(r"\b(revenue|sales figures|market share|stock price)\b", text):
        return "Mention and sentiment data cannot measure sales, price or market share."
    return None


def follow_up(scope, attempted, records):
    """Only investigate gaps that could change this answer."""
    why = re.search(r"\b(why|explain|drivers?|causes?)\b", scope.query.question.casefold())
    available = {item.tool for item in records}
    if why and available.intersection({"sentiment", "activity", "anomalies", "comparison"}):
        if "anomalies" not in attempted:
            return [Call(tool="anomalies")]
        if scope.query.end > scope.recent_from:
            return [Call(tool=t) for t in ("topics", "semantic") if t not in attempted]
    if "topics" in attempted - available and scope.query.end > scope.recent_from:
        return [Call(tool="semantic")] if "semantic" not in attempted else []
    return []
