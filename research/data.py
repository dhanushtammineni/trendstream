"""Read-only, request-local access to a single immutable Intelligence revision."""
import os
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta

from intelligence import analytics, distribution, store
from intelligence.config import AnalyticsQuery
from semantic.store import vector_parameter

from .schemas import Scope


class ScopeError(Exception):
    pass


def query_for(q, start, end, source):
    return AnalyticsQuery(start=start, end=end, revision_id=q.revision_id,
                          entities=q.entities, source=source)


class ResearchData:
    def __init__(self, pool, semantic):
        self.pool = pool
        self.semantic = semantic
        self.cache = {}

    @asynccontextmanager
    async def reader(self):
        async with self.pool.acquire(timeout=4) as conn:
            async with conn.transaction(isolation="repeatable_read", readonly=True):
                yield conn

    async def resolve(self, q):
        async with self.reader() as conn:
            item = await store.watchlist_info(conn, q.watchlist_id)
            if not item or item["project_id"] != q.project_id:
                raise ScopeError
            revision = await store.revision_config(conn, q.watchlist_id, q.revision_id)
            if not revision:
                raise ScopeError
            names = {e["key"]: e["name"] for e in revision["entities"] if e["key"] in q.entities}
            if set(q.entities) != set(names):
                raise ScopeError
            successor, facts, sealed = await conn.fetchrow("""
                SELECT (SELECT min(effective_at) FROM bi_revisions
                        WHERE watchlist_id=$1 AND effective_at>$2),
                       facts_from, nullif(sealed_before,'-infinity')
                FROM bi_state CROSS JOIN ts_lifecycle
            """, q.watchlist_id, revision["effective_at"])
        cutoff = datetime.now(UTC) - timedelta(hours=int(os.getenv("RAW_HOURS", 24)))
        self.revision = revision
        return Scope(query=q.model_copy(update={"revision_id": revision["id"]}), names=names,
                     previous_start=q.start-(q.end-q.start), effective_at=revision["effective_at"],
                     superseded_at=successor, recent_from=max(facts, cutoff, sealed or cutoff),
                     sealed_before=sealed)

    async def period(self, scope, start, end, source):
        key = (start, end, source)
        if key not in self.cache:
            self.cache[key] = await self._period(scope, start, end, source)
        return self.cache[key]

    async def availability(self, scope, source):
        q = scope.query
        start, end = max(scope.effective_at, q.start), min(scope.superseded_at or q.end, q.end)
        async with self.reader() as conn:
            live, historical = await conn.fetchrow("""
                SELECT EXISTS(SELECT FROM bi_matches WHERE revision_id=$1 AND entity_key=ANY($2::text[])
                    AND ($3='all' OR source=$3) AND occurred_at>=greatest($4::timestamptz,$6)
                    AND occurred_at<$5),
                    EXISTS(SELECT FROM ts_history WHERE revision=$1 AND metric='mentions' AND grain=$7
                    AND dimension=ANY($2::text[]) AND ($3='all' OR source=$3) AND bucket>=$4
                    AND bucket<least($5::timestamptz,$8) AND n>0)
            """, q.revision_id, q.entities, source, start, end, scope.recent_from, q.grain,
                scope.sealed_before or start)
        return {"recent_matches": live, "finalized_matches": historical}

    async def _period(self, scope, start, end, source):
        q = scope.query
        points, limits = [], []
        sealed = scope.sealed_before
        if start < scope.effective_at or scope.superseded_at and end > scope.superseded_at:
            limits.append("Only the selected revision's effective interval is included.")
        start = max(start, scope.effective_at)
        end = min(end, scope.superseded_at or end)
        if start >= end:
            return [], limits
        async with self.reader() as conn:
            if sealed and start < sealed:
                until = min(sealed, end)
                # Never count part of a stored bucket as a whole observation.
                rows = await conn.fetch("""
                    SELECT bucket, least(bucket + CASE $1::text WHEN 'month' THEN interval '1 month'
                        WHEN 'day' THEN interval '1 day' ELSE interval '1 hour' END,
                        $7::timestamptz) AS stop, dimension, sum(n)::bigint,
                        sum(positive)::bigint,sum(neutral)::bigint,sum(negative)::bigint
                    FROM ts_history WHERE grain=$1 AND metric='mentions' AND revision=$2
                      AND dimension=ANY($3::text[]) AND ($4='all' OR source=$4)
                      AND bucket >= $5 AND bucket < $6
                    GROUP BY 1,2,3 ORDER BY 1,3 LIMIT 10001
                """, q.grain, q.revision_id, q.entities, source, start, until, sealed)
                if len(rows) > 10000:
                    raise ValueError("Narrow history")
                for bucket, stop, entity, n, pos, neu, neg in rows:
                    if stop <= until and n:
                        points.append((bucket, stop, entity, n, pos, neu, neg, True))
                if any(p != analytics.floor_hour(p) or q.grain != "hour" and p.hour
                       or q.grain == "month" and p.day != 1 for p in (start, until) if p != sealed):
                    limits.append("Partial historical buckets excluded. Align bounds to UTC grain.")
                if not points:
                    limits.append("No finalized matches at the selected grain. Missing buckets are unknown.")
            if start < scope.recent_from and (not sealed or sealed < min(end, scope.recent_from)):
                limits.append("Some data is outside raw retention and has no finalized coverage.")
            lo = max(start, scope.recent_from)
            if lo < end:
                snap = await analytics.snapshot(conn, self.revision, query_for(q, lo, end, source),
                                                cutoff=scope.recent_from)
                if snap["coverage"]["source_status"] == "incomplete":
                    limits.append("Source completeness is unknown for recent observations.")
                for row in snap["trend"]:
                    for entity, n in row["counts"].items():
                        if n:
                            scores = row["sentiment"][entity]["counts"]
                            points.append((max(row["start"], lo), row["end"], entity, n,
                                           scores["positive"], scores["neutral"], scores["negative"], False))
        return points, limits

    async def anomalies(self, scope, limit):
        q = scope.query
        start, end = max(q.start, scope.effective_at), min(q.end, scope.superseded_at or q.end)
        recent, history = [], []
        if start >= end:
            return recent, history
        async with self.reader() as conn:
            if q.source != "bluesky" and end > scope.recent_from:
                recent = await distribution.feed(conn, q.revision_id, query_for(q, start, end, q.source),
                                                 scope.recent_from)
            if scope.sealed_before and start < scope.sealed_before:
                history = await conn.fetch("""
                    SELECT bucket,dimension,n FROM ts_history
                    WHERE revision=$1 AND source=$2 AND metric='anomaly' AND grain=$3
                    AND split_part(dimension,':',1)=ANY($4::text[]) AND bucket >= $5
                    AND bucket + CASE $3::text WHEN 'month' THEN interval '1 month'
                        WHEN 'day' THEN interval '1 day' ELSE interval '1 hour' END <= $6
                    ORDER BY bucket DESC,dimension LIMIT $7
                """, q.revision_id, q.source, q.grain, q.entities, start,
                    min(end, scope.sealed_before), limit)
        return recent[:limit], history

    async def topics(self, scope, start, end, limit):
        q = scope.query
        async with self.reader() as conn:
            rows = await analytics.evidence(conn, q.revision_id, query_for(q, start, end, q.source), start)
            prior = max(start-(end-start), scope.effective_at, scope.recent_from)
            old = await analytics.evidence(conn, q.revision_id, query_for(q, prior, start, q.source),
                                           prior) if prior < start else []
        if old:
            return analytics.emerging(rows, old)[:limit]
        return [dict(phrase=p, posts=n, change=None) for p, n in
                analytics.phrases(rows).most_common(limit) if n >= 2]

    async def semantic_posts(self, scope, start, end, limit):
        service, q = self.semantic, scope.query
        if service is None:  # Scheduled reports do not load a query model.
            return []
        start = max(start, datetime.now(UTC) - timedelta(days=service.days))
        if start >= end:
            return []
        async with service.query_slot:
            vector = (await service.embedder.encode([q.question], local_only=True))[0]
        async with self.reader() as conn:
            return await conn.fetch("""
                SELECT p.source,p.source_url,p.occurred_at,p.body,
                       1-(s.embedding <=> $1::vector) AS similarity
                FROM semantic_embeddings s JOIN bi_posts p ON p.event_id=s.event_id
                WHERE s.model_key=$2 AND p.occurred_at >= $3 AND p.occurred_at < $4
                  AND s.occurred_at=p.occurred_at AND ($5='all' OR p.source=$5)
                  AND EXISTS (SELECT FROM bi_matches m WHERE (m.source,m.event_id)=(p.source,p.event_id)
                              AND m.revision_id=$6 AND m.entity_key=ANY($7::text[]))
                ORDER BY (s.embedding <=> $1::vector)+0,p.event_id LIMIT $8
            """, vector_parameter(vector), service.model.key, start, end, q.source,
                q.revision_id, q.entities, limit)
