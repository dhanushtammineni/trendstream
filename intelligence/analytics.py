"""Bounded analytics for one immutable watchlist revision."""
import re
from collections import Counter
from datetime import timedelta

from .matching import normalize
from .sentiment import PROFILE
from .distribution import enrich

STOP = frozenset("the and that this with from have has are was were will for you your our their about into just can how what all out not but new more they been using use than these when who get like its now".split())
PHRASE_WORD = re.compile(r"[^\W\d_]{3,}", re.UNICODE)
HOUR = timedelta(hours=1)

COUNTS = """
WITH selected AS (
    SELECT hour_start,entity_key,mentions FROM bi_mentions_hourly
    WHERE revision_id=$1 AND entity_key=ANY($2::text[]) AND hour_start >= $3
      AND hour_start < $4
    UNION ALL
    SELECT date_trunc('hour',occurred_at,'UTC'),entity_key,count(*)
    FROM bi_matches WHERE revision_id=$1 AND entity_key=ANY($2::text[])
      AND occurred_at >= greatest($5::timestamptz,$7::timestamptz) AND occurred_at < $6
      AND (occurred_at < $3 OR occurred_at >= $4) GROUP BY 1,2
)
SELECT hour_start,entity_key,sum(mentions)::bigint AS mentions FROM selected GROUP BY 1,2
"""

POST_SAMPLE = """
SELECT p.source,p.event_id,p.occurred_at,p.source_url,p.body,p.hashtags,
       (SELECT label FROM bi_sentiment s WHERE s.source=p.source AND s.event_id=p.event_id
        AND s.profile=$5) AS sentiment,
       (SELECT status FROM bi_sentiment s WHERE s.source=p.source AND s.event_id=p.event_id
        AND s.profile=$5) AS inference_status,
       array_agg(DISTINCT m.entity_key ORDER BY m.entity_key) AS entities
FROM bi_matches m JOIN bi_posts p USING(source,event_id)
WHERE m.revision_id=$1 AND m.entity_key=ANY($2::text[])
  AND m.occurred_at >= $3 AND m.occurred_at < $4 AND ($6::text='all' OR m.source=$6)
GROUP BY p.source,p.event_id ORDER BY p.occurred_at DESC,p.source,p.event_id LIMIT 501
"""


def floor_hour(value):
    return value.replace(minute=0, second=0, microsecond=0)


async def period_counts(conn, revision, keys, start, end, facts_from, hours_from, source='all'):
    first = floor_hour(start)
    full_start = max(first if first == start else first + HOUR, hours_from)
    full_end = floor_hour(end)
    if source == "all":
        rows = await conn.fetch(COUNTS, revision, keys, full_start, full_end, start, end, facts_from)
    else:
        rows = await conn.fetch("""
            SELECT date_trunc('hour',occurred_at,'UTC') hour_start,entity_key,count(*) mentions
            FROM bi_matches WHERE revision_id=$1 AND entity_key=ANY($2::text[])
            AND occurred_at >= $3 AND occurred_at < $4 AND source=$5 GROUP BY 1,2
        """, revision, keys, max(start, facts_from), end, source)
    total = Counter()
    buckets = {}
    step = HOUR if end - start <= timedelta(days=3) else timedelta(days=1)
    cursor = first if step == HOUR else first.replace(hour=0)
    while cursor < end:
        buckets[cursor] = dict.fromkeys(keys, 0)
        cursor += step
    for row in rows:
        point = row["hour_start"] if step == HOUR else row["hour_start"].replace(hour=0)
        buckets[point][row["entity_key"]] += row["mentions"]
        total[row["entity_key"]] += row["mentions"]
    return total, [{"start": point, "end": min(point + step, end), "counts": counts}
                   for point, counts in buckets.items()]


def coverage(archive_ranges, start, end, facts_from, hours_from, live):
    archived = any(lower <= start and upper >= end for lower, upper in archive_ranges)
    status = "archive_scanned" if archived else "incomplete"
    if not archived and live["observed_from"] is not None and live["observed_through"] is not None:
        # Observations are inclusive microsecond timestamps. Revision windows are [start, successor).
        lower = max(live["effective_at"], live["observed_from"])
        upper = live["observed_through"] + timedelta(microseconds=1)
        if live["next_effective_at"] is not None:
            upper = min(upper, live["next_effective_at"])
        if lower <= start and upper >= end:
            status = "live_observed"
        elif lower < upper:
            # Explicit scans may extend either edge, including beyond the live cutover.
            cursor = start
            for left, right in sorted([*archive_ranges, (lower, upper)]):
                if left > cursor:
                    break
                cursor = max(cursor, right)
                if cursor >= end:
                    status = "mixed"
                    break
    complete_hours = start >= hours_from and all(
        point >= facts_from or point == floor_hour(point) for point in (start, end)
    )
    return {
        "source_status": status,
        "aggregate_range_available": complete_hours,
        "exact_authors_available": start >= facts_from,
        "evidence_available": end > facts_from,
    }


def evidence_rows(rows):
    fields = ("source", "source_url", "body", "occurred_at", "entities", "sentiment", "inference_status")
    return [{key: row[key] for key in fields} for row in rows[:20]]


async def evidence(conn, revision, query, facts_from):
    sql = POST_SAMPLE.replace("LIMIT 501", "LIMIT 20")
    rows = await conn.fetch(sql, revision, query.entities, max(query.start, facts_from), query.end, PROFILE, query.source)
    return evidence_rows(rows)


def phrases(rows):
    counts = Counter()
    for row in rows:
        words = PHRASE_WORD.findall(normalize(row["body"]))
        counts.update({f"{a} {b}" for a, b in zip(words, words[1:]) if a not in STOP and b not in STOP})
    return counts


def emerging(current, previous):
    old = phrases(previous)
    result = []
    for phrase, count in phrases(current).items():
        previous_rate = old[phrase] / len(previous) if previous else 0
        change = count / len(current) - previous_rate
        if count >= 2 and change > 0:
            result.append({"phrase": phrase, "posts": count, "change": round(change, 4)})
    return sorted(result, key=lambda item: (-item["change"], -item["posts"], item["phrase"]))[:12]


async def sources(conn, revision, prior, end):
    rid = revision["id"]
    live = await conn.fetchrow("""
        SELECT min(observed_from) AS observed_from,max(observed_through) AS observed_through,
               max(updated_at) AS updated_at,
               (SELECT min(successor.effective_at)
                FROM bi_revisions selected JOIN bi_revisions successor USING (watchlist_id)
                WHERE selected.id=$1 AND successor.effective_at > selected.effective_at) AS next_effective_at
        FROM bi_live_progress
    """, rid)
    live = {**live, "effective_at": revision["effective_at"]}
    archive_ranges = await conn.fetch("""
        SELECT lower(span),upper(span) FROM (
            SELECT unnest(range_agg(tstzrange(range_start,range_end,'[)'))) AS span
            FROM bi_backfill_runs WHERE revision_id=$1 AND range_end > $2 AND range_start < $3
        ) merged
    """, rid, prior, end)
    return live, archive_ranges


async def snapshot(conn, revision, query, *, cutoff=None):
    rid = revision["id"]
    start, end, keys = query.start, query.end, query.entities
    prior = start - (end - start)
    facts_from, hours_from = await conn.fetchrow("SELECT facts_from,hours_from FROM bi_state")
    if cutoff:
        facts_from = max(facts_from, cutoff)
    live, archive_ranges = await sources(conn, revision, prior, end)
    mixed = await conn.fetchval("""
        SELECT EXISTS(SELECT FROM bi_matches WHERE revision_id=$1 AND source<>'bluesky'
                      AND occurred_at >= $2 AND occurred_at < $3)
    """, rid, max(prior, facts_from), end)
    if mixed or query.source != "all":
        # Mixed group offsets cannot establish per-platform completeness.
        if query.source != "all":
            hours_from = facts_from
        archive_ranges = []
        live["observed_from"] = None
    current = coverage(archive_ranges, start, end, facts_from, hours_from, live)
    previous = coverage(archive_ranges, prior, start, facts_from, hours_from, live)
    counts, trend = await period_counts(conn, rid, keys, start, end, facts_from, hours_from, query.source)
    for point in trend:
        point["coverage"] = coverage(archive_ranges, max(point["start"], start), point["end"],
                                     facts_from, hours_from, live)
    prior_counts, _ = await period_counts(conn, rid, keys, prior, start, facts_from, hours_from, query.source)
    authors = {}
    unique = None
    if current["exact_authors_available"]:
        rows = await conn.fetch("""
            SELECT m.entity_key,count(DISTINCT (p.source,p.author)) AS authors
            FROM bi_matches m JOIN bi_posts p USING(source,event_id)
            WHERE m.revision_id=$1 AND m.entity_key=ANY($2::text[])
            AND m.occurred_at >= $3 AND m.occurred_at < $4 AND ($5::text='all' OR m.source=$5) GROUP BY GROUPING SETS ((m.entity_key),())
        """, rid, keys, start, end, query.source)
        authors = {row["entity_key"]: row["authors"] for row in rows}
        unique = authors.get(None, 0)
    sample = await conn.fetch(POST_SAMPLE, rid, keys, max(start, facts_from), end, PROFILE, query.source)
    previous_sample = await conn.fetch(POST_SAMPLE, rid, keys, max(prior, facts_from), start, PROFILE, query.source)
    tags = Counter(tag for row in sample[:500] for tag in set(row["hashtags"]))
    denominator = sum(counts.values())
    comparable = all(item["aggregate_range_available"] and item["source_status"] != "incomplete"
                     for item in (current, previous))
    result = {
        "source": query.source, "revision_id": rid, "total_mentions": denominator, "unique_authors": unique,
        "start": start, "end": end, "previous_start": prior,
        "coverage": current, "previous_coverage": previous, "live_progress": live,
        "entities": [
            {"key": key, "mentions": counts[key], "previous_mentions": prior_counts[key],
             "unique_authors": authors.get(key, 0) if unique is not None else None,
             "change": counts[key] - prior_counts[key] if comparable else None,
             "growth": counts[key] / prior_counts[key] - 1 if comparable and prior_counts[key] else None,
             "share_of_voice": counts[key] / denominator if denominator else None}
            for key in keys
        ],
        "trend": trend,
        "hashtags": [{"tag": tag, "posts": count}
                     for tag, count in sorted(tags.items(), key=lambda x: (-x[1], x[0]))[:12]],
        "emerging_phrases": emerging(sample[:500], previous_sample[:500]) if previous_sample else [],
        "sampled": len(sample) > 500 or len(previous_sample) > 500,
        "posts": evidence_rows(sample),
    }
    await enrich(conn, result, keys, facts_from, comparable)
    return result
