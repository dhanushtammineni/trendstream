"""Reconcile closed event-time hours, including late arrivals and revised scores."""
from collections import Counter, defaultdict
from datetime import timedelta
from statistics import median

from .analytics import HOUR, coverage, sources
from .distribution import CLASSIFIED, distribution
from .sentiment import PROFILE


def detect(history, current, role, minimum=10, threshold=3.5):
    """Yield type, median, observation, robust distance in scaled MAD units."""
    if len(history) < 6 or any(item is None for item in [*history, current]):
        return

    def deviation(values, value, floor):
        center = median(values)
        mad = median(abs(x - center) for x in values)
        distance = abs(value - center) / max(floor, 1.4826 * mad)
        return center, value, distance

    counts = [item["total"] for item in history]
    center, value, score = deviation(counts, current["total"], max(1, median(counts) ** 0.5))
    if center >= minimum and abs(value - center) >= minimum and score >= threshold:
        kind = "mention_drop" if value < center else (
            "competitor_surge" if role == "competitor" else "mention_surge")
        yield kind, center, value, score
    if any(x["classified"] < minimum or x["coverage"] < .8 for x in [*history, current]):
        return
    for kind, field in (("negative_spike", lambda x: x["shares"]["negative"]),
                        ("net_shift", lambda x: x["net"])):
        center, value, score = deviation([field(x) for x in history], field(current), .05)
        if score >= threshold and abs(value - center) >= .2 and (kind == "net_shift" or value > center):
            yield kind, center, value, score


async def reconcile(conn, revision, start, end, history, minimum, threshold):
    """One revision and at most one day of candidate hours per transaction."""
    rid = revision["id"]
    lower = start - HOUR * history
    facts, hours = await conn.fetchrow("SELECT facts_from,hours_from FROM bi_state")
    live, ranges = await sources(conn, revision, lower, end)
    roles = dict(await conn.fetch("SELECT entity_key,role FROM bi_entities WHERE revision_id=$1", rid))
    counts = {(h, k): n for h, k, n in await conn.fetch("""
        SELECT hour_start,entity_key,mentions FROM bi_mentions_hourly
        WHERE revision_id=$1 AND hour_start >= $2 AND hour_start < $3
    """, rid, lower, end)}
    scores = defaultdict(Counter)
    for h, key, label, n in await conn.fetch(f"""
        WITH scored AS ({CLASSIFIED})
        SELECT date_trunc('hour',occurred_at,'UTC'),entity_key,label,count(*) FROM scored GROUP BY 1,2,3
    """, rid, list(roles), max(lower, facts), end, PROFILE):
        scores[h, key][label] = n
    existing = {tuple(r) for r in await conn.fetch("""
        SELECT hour_start,entity_key,kind FROM bi_anomalies
        WHERE revision_id=$1 AND profile=$2 AND hour_start >= $3 AND hour_start < $4
    """, rid, PROFILE, start, end)}
    series = defaultdict(list)
    h = lower
    written = 0
    while h < end:
        span = coverage(ranges, h, h + HOUR, facts, hours, live)
        valid = h >= facts and span["aggregate_range_available"] and span["source_status"] != "incomplete"
        for key, role in roles.items():
            total = counts.get((h, key), 0)
            point = dict(total=total, **distribution(scores[h, key], total)) if valid else None
            past = series[key]
            if h >= start:
                for kind, base, value, score in detect(past[-history:], point, role, minimum, threshold):
                    urls = await evidence(conn, rid, key, h, kind)
                    await conn.execute("""
                        INSERT INTO bi_anomalies(revision_id,profile,hour_start,entity_key,kind,
                                                baseline,observed,severity,evidence)
                        VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)
                        ON CONFLICT(revision_id,profile,hour_start,entity_key,kind)
                        DO UPDATE SET baseline=excluded.baseline,observed=excluded.observed,
                                      severity=excluded.severity,evidence=excluded.evidence
                    """, rid, PROFILE, h, key, kind, base, value, score, urls)
                    if (h, key, kind) not in existing:
                        written += 1
                    existing.discard((h, key, kind))
            past.append(point)
        h += HOUR
    await conn.executemany("""
        DELETE FROM bi_anomalies WHERE revision_id=$1 AND profile=$2 AND hour_start=$3
        AND entity_key=$4 AND kind=$5
    """, [(rid, PROFILE, *item) for item in existing])
    return written, len(existing)


async def evidence(conn, rid, key, hour, kind):
    if kind in ("negative_spike", "net_shift"):
        rows = await conn.fetch(f"""
            WITH scored AS ({CLASSIFIED})
            SELECT p.source_url FROM scored JOIN bi_posts p USING(source,event_id)
            WHERE ($6::text='net_shift' OR label='negative') ORDER BY p.occurred_at DESC,p.event_id LIMIT 3
        """, rid, [key], hour, hour + HOUR, PROFILE, kind)
    else:
        rows = await conn.fetch("""
            SELECT p.source_url FROM bi_matches m JOIN bi_posts p USING(source,event_id)
            WHERE revision_id=$1 AND entity_key=$2 AND m.occurred_at >= $3 AND m.occurred_at < $4
            ORDER BY p.occurred_at DESC,p.event_id LIMIT 3
        """, rid, key, hour, hour + HOUR)
    return [row[0] for row in rows]
