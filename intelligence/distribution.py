"""Post tone is only a proxy for the single matched entity in a revision."""
from collections import Counter, defaultdict
from datetime import timedelta

from .sentiment import LABELS, PROFILE

# Check every match in the revision even when a user filters to one competitor.
CLASSIFIED = """
    SELECT m.entity_key,m.occurred_at,m.source,m.event_id,s.label
    FROM bi_matches m JOIN bi_sentiment s USING(source,event_id)
    WHERE m.revision_id=$1 AND m.entity_key=ANY($2::text[])
      AND m.occurred_at >= $3 AND m.occurred_at < $4 AND s.profile=$5 AND s.status='classified'
      AND NOT EXISTS (SELECT FROM bi_matches other
        WHERE (other.revision_id,other.source,other.event_id)=(m.revision_id,m.source,m.event_id)
        AND other.entity_key<>m.entity_key)
"""


def distribution(counts, total):
    n = sum(counts.values())
    return {
        "classified": n, "unavailable": total - n,
        "coverage": n / total if total else None,
        "counts": {key: counts[key] for key in LABELS},
        "shares": {key: counts[key] / n if n else None for key in LABELS},
        "net": (counts["positive"] - counts["negative"]) / n if n else None,
    }


async def enrich(conn, result, keys, facts_from, comparable):
    start, end = result["start"], result["end"]
    step = "day" if end - start > timedelta(days=3) else "hour"
    rows = await conn.fetch(f"""
        WITH scored AS ({CLASSIFIED})
        SELECT entity_key,date_trunc($6::text,occurred_at,'UTC') AS bucket,
               occurred_at < $7 AS previous,label,count(*) AS n
        FROM scored WHERE ($8::text='all' OR source=$8) GROUP BY 1,2,3,4
    """, result["revision_id"], keys, max(result["previous_start"], facts_from), end, PROFILE, step, start, result.get('source','all'))
    totals, buckets = defaultdict(Counter), defaultdict(Counter)
    for key, bucket, previous, label, n in rows:
        totals[key, previous][label] += n
        if not previous:
            buckets[key, bucket][label] += n
    result["sentiment_profile"] = PROFILE
    result["sentiment"] = distribution(sum((totals[k, False] for k in keys), Counter()), result["total_mentions"])
    for entity in result["entities"]:
        key = entity["key"]
        now = entity["sentiment"] = distribution(totals[key, False], entity["mentions"])
        old = entity["previous_sentiment"] = distribution(totals[key, True], entity["previous_mentions"])
        valid = comparable and result["previous_start"] >= facts_from and all(
            item["classified"] and item["coverage"] >= 0.8 for item in (now, old))
        entity["net_change"] = now["net"] - old["net"] if valid else None
    for point in result["trend"]:
        point["sentiment"] = {k: distribution(buckets[k, point["start"]], point["counts"][k]) for k in keys}


async def feed(conn, revision, query, facts_from):
    profile = PROFILE if query.source in ("all","bluesky") else PROFILE + "/" + query.source
    rows = await conn.fetch("""
        SELECT entity_key,kind,hour_start,hour_start+interval '1 hour' AS hour_end,
               baseline,observed,severity,detected_at,evidence
        FROM bi_anomalies WHERE revision_id=$1 AND profile=$2 AND entity_key=ANY($3::text[])
        AND hour_start >= $4 AND hour_start+interval '1 hour' <= $5
        ORDER BY hour_start DESC,severity DESC,entity_key,kind LIMIT 50
    """, revision, profile, query.entities, max(query.start, facts_from), query.end)
    return [dict(row) for row in rows]
