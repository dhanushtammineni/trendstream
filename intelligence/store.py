"""Intelligence persistence. All writers take the same transaction lock."""
import json
from bisect import bisect_right
from collections import defaultdict
from datetime import timedelta

from .matching import Matcher, Post
from .scope import workspace

LOCK = "SELECT pg_advisory_xact_lock(2140083002)"
WORKSPACE = "local"


class Conflict(Exception):
    pass


async def catalog(conn):
    rows = await conn.fetch("""
        SELECT p.id, p.name, COALESCE(json_agg(json_build_object(
            'id', w.id, 'name', w.name, 'revision_id', r.id, 'effective_at', r.effective_at
        ) ORDER BY w.id) FILTER (WHERE w.id IS NOT NULL), '[]') AS watchlists
        FROM bi_projects p LEFT JOIN bi_watchlists w ON w.project_id=p.id
        LEFT JOIN LATERAL (SELECT id, effective_at FROM bi_revisions
            WHERE watchlist_id=w.id ORDER BY effective_at DESC LIMIT 1) r ON true
        WHERE p.workspace_key=$1 GROUP BY p.id ORDER BY p.id
    """, workspace())
    return [{**row, "watchlists": json.loads(row["watchlists"])} for row in rows]


async def create_project(conn, name):
    async with conn.transaction():
        await conn.execute(LOCK)
        if await conn.fetchval("SELECT count(*) FROM bi_projects WHERE workspace_key=$1", workspace()) >= 20:
            raise Conflict("Project limit reached")
        return await conn.fetchval("""
            INSERT INTO bi_projects(workspace_key,name) VALUES($1,$2) RETURNING id
        """, workspace(), name)


async def watchlist_info(conn, watchlist_id):
    return await conn.fetchrow("""
        SELECT w.* FROM bi_watchlists w JOIN bi_projects p ON p.id=w.project_id
        WHERE w.id=$1 AND p.workspace_key=$2
    """, watchlist_id, workspace())


async def save_watchlist(conn, payload, *, project_id=None, watchlist_id=None):
    async with conn.transaction():
        await conn.execute(LOCK)
        if watchlist_id is None:
            if not await conn.fetchval(
                "SELECT id FROM bi_projects WHERE id=$1 AND workspace_key=$2", project_id, workspace()
            ):
                return None
            if await conn.fetchval("""SELECT count(*) FROM bi_watchlists w JOIN bi_projects p
                    ON p.id=w.project_id WHERE p.workspace_key=$1""", workspace()) >= 32:
                raise Conflict("Watchlist limit reached")
            watchlist_id = await conn.fetchval("""
                INSERT INTO bi_watchlists(project_id,name) VALUES($1,$2) RETURNING id
            """, project_id, payload.name)
        else:
            if not await watchlist_info(conn, watchlist_id):
                return None
            head = await conn.fetchval("""
                SELECT id FROM bi_revisions WHERE watchlist_id=$1 ORDER BY effective_at DESC LIMIT 1
            """, watchlist_id)
            if head != payload.expected_revision:
                raise Conflict("Watchlist changed. Reload before saving.")
            await conn.execute("UPDATE bi_watchlists SET name=$2 WHERE id=$1", watchlist_id, payload.name)
        revision = await conn.fetchrow("""
            INSERT INTO bi_revisions(watchlist_id,effective_at)
            SELECT $1, greatest(clock_timestamp(), max(effective_at),
                                (SELECT max(observed_through) FROM bi_live_progress)) + interval '1 microsecond'
            FROM bi_revisions WHERE watchlist_id=$1 RETURNING id,effective_at
        """, watchlist_id)
        entities = sorted(payload.entities, key=lambda entity: entity.kind)
        await conn.executemany("""
            INSERT INTO bi_entities VALUES($1,$2,$3,$4,$5,$6)
        """, [(revision["id"], e.key, e.name, e.kind, e.role, e.parent_key) for e in entities])
        await conn.executemany("""
            INSERT INTO bi_rules VALUES($1,$2,$3,$4,$5,$6,$7)
        """, [(revision["id"], e.key, i, r.phrase, r.method, r.required, r.excluded)
              for e in entities for i, r in enumerate(e.rules)])
        return {"id": watchlist_id, "revision_id": revision["id"], "effective_at": revision["effective_at"]}


async def revision_config(conn, watchlist_id, revision_id=None):
    revision = await conn.fetchrow("""
        SELECT id, effective_at FROM bi_revisions WHERE watchlist_id=$1
        AND ($2::bigint IS NULL OR id=$2) ORDER BY effective_at DESC LIMIT 1
    """, watchlist_id, revision_id)
    if not revision:
        return None
    entities = await conn.fetch("""
        SELECT entity_key AS key, name, kind, role, parent_key FROM bi_entities
        WHERE revision_id=$1 ORDER BY role DESC, name
    """, revision["id"])
    rules = defaultdict(list)
    for row in await conn.fetch("""
        SELECT entity_key, phrase, method, required, excluded FROM bi_rules
        WHERE revision_id=$1 ORDER BY entity_key, rule_index
    """, revision["id"]):
        rules[row["entity_key"]].append({key: row[key] for key in row.keys() if key != "entity_key"})
    return {**revision, "entities": [{**e, "rules": rules[e["key"]]} for e in entities]}


MERGE = """
WITH candidates AS (
    SELECT * FROM jsonb_to_recordset($1::jsonb) AS x (
        revision_id bigint, entity_key text, source text, event_id text,
        rule_index int, confidence text, occurred_at timestamptz
    )
), accepted AS (
    INSERT INTO bi_matches
    SELECT revision_id, entity_key, source, event_id, rule_index, confidence, occurred_at
    FROM candidates ON CONFLICT DO NOTHING
    RETURNING revision_id, entity_key, occurred_at
), totals AS (
    INSERT INTO bi_mentions_hourly
    SELECT revision_id, entity_key, date_trunc('hour', occurred_at, 'UTC'), count(*)
    FROM accepted GROUP BY 1,2,3
    ON CONFLICT (revision_id,hour_start,entity_key) DO UPDATE
    SET mentions=bi_mentions_hourly.mentions+excluded.mentions
), invalidation AS (
    UPDATE bi_watchlists SET data_version=data_version+1 WHERE id IN (
        SELECT r.watchlist_id FROM accepted a JOIN bi_revisions r ON r.id=a.revision_id
    )
)
SELECT count(*) FROM accepted
"""


class BatchWriter:
    def __init__(self):
        self.cache_key = None
        self.timelines = []
        self.matchers = {}

    async def load_rules(self, conn, facts_from, revision_id):
        head = await conn.fetchval("SELECT max(id) FROM bi_revisions")
        key = (head, facts_from, revision_id)
        if key == self.cache_key:
            return
        rows = await conn.fetch("""
            WITH timeline AS (
                SELECT *, lead(effective_at) OVER (PARTITION BY watchlist_id ORDER BY effective_at) AS ends
                FROM bi_revisions
            )
            SELECT id,watchlist_id,effective_at FROM timeline WHERE
            ($2::bigint IS NULL AND (ends IS NULL OR ends > $1)) OR id=$2
            ORDER BY watchlist_id,effective_at
        """, facts_from, revision_id)
        ids = defaultdict(list)
        dates = defaultdict(list)
        rules = defaultdict(list)
        for row in rows:
            ids[row["watchlist_id"]].append(row["id"])
            dates[row["watchlist_id"]].append(row["effective_at"])
        for rule in await conn.fetch(
            "SELECT * FROM bi_rules WHERE revision_id=ANY($1::bigint[])", [r["id"] for r in rows]
        ):
            rules[rule["revision_id"]].append(rule)
        self.matchers = {row["id"]: Matcher(rules[row["id"]]) for row in rows}
        self.timelines = [(dates[w], ids[w]) for w in dates]
        self.cache_key = key

    def revisions_for(self, occurred_at):
        for dates, ids in self.timelines:
            index = bisect_right(dates, occurred_at)
            if index:
                yield ids[index - 1]

    async def write(self, conn, posts, *, revision_id=None, progress=()):
        async with conn.transaction():
            await conn.execute(LOCK)
            facts_from, now = await conn.fetchrow("SELECT facts_from,clock_timestamp() FROM bi_state")
            await self.load_rules(conn, facts_from, revision_id)
            matched = {}
            candidates = []
            eligible = {}
            for post in posts:
                if facts_from <= post.occurred_at <= now:
                    eligible.setdefault((post.source, post.event_id), post)
            # Existing evidence defines the canonical payload for archive/live overlap.
            if eligible:
                stored = await conn.fetch("""
                    SELECT p.* FROM unnest($1::text[], $2::text[]) AS x(source,event_id)
                    JOIN bi_posts p USING(source,event_id)
                """, [key[0] for key in eligible], [key[1] for key in eligible])
                for row in stored:
                    original = eligible[row["source"], row["event_id"]]
                    language = row["language"]
                    if language is None and row["body"] == original.text:
                        language = original.language
                    eligible[row["source"], row["event_id"]] = Post(
                        row["source"], row["event_id"], row["occurred_at"], row["author"],
                        row["source_url"], row["body"], row["hashtags"], language
                    )
            for key, post in eligible.items():
                if not facts_from <= post.occurred_at <= now:
                    continue
                revisions = (revision_id,) if revision_id else self.revisions_for(post.occurred_at)
                for revision in revisions:
                    for entity, rule, confidence in self.matchers[revision].match(post.text):
                        matched[key] = post
                        candidates.append(dict(revision_id=revision, entity_key=entity, source=post.source,
                                               event_id=post.event_id, rule_index=rule, confidence=confidence,
                                               occurred_at=post.occurred_at.isoformat()))
            accepted = 0
            if candidates:
                await conn.executemany("""
                    INSERT INTO bi_posts(source,event_id,occurred_at,author,source_url,body,hashtags,language)
                    VALUES($1,$2,$3,$4,$5,$6,$7,$8)
                    ON CONFLICT(source,event_id) DO UPDATE SET language=excluded.language
                    WHERE bi_posts.language IS NULL AND excluded.language IS NOT NULL
                """, [(p.source, p.event_id, p.occurred_at, p.author, p.url, p.text, p.hashtags, p.language)
                      for p in matched.values()])
                accepted = await conn.fetchval(MERGE, json.dumps(candidates))
            await conn.executemany("""
                INSERT INTO bi_live_progress(topic,partition_id,next_offset,observed_from,observed_through)
                VALUES($1,$2,$3,$4,$5) ON CONFLICT (topic,partition_id) DO UPDATE SET
                next_offset=greatest(bi_live_progress.next_offset,excluded.next_offset),
                observed_from=least(bi_live_progress.observed_from,excluded.observed_from),
                observed_through=greatest(bi_live_progress.observed_through,excluded.observed_through),
                updated_at=clock_timestamp()
            """, progress)
        return accepted, len(candidates) - accepted


async def prune(conn, fact_days, aggregate_days):
    async with conn.transaction():
        await conn.execute(LOCK)
        await conn.execute("""
            UPDATE bi_state SET
              facts_from=greatest(facts_from,date_trunc('hour',clock_timestamp(),'UTC')-$1::interval),
              hours_from=greatest(hours_from,date_trunc('hour',clock_timestamp(),'UTC')-$2::interval)
        """, timedelta(days=fact_days), timedelta(days=aggregate_days))
        await conn.execute("DELETE FROM bi_anomalies WHERE hour_start < (SELECT facts_from FROM bi_state)")
        posts = await conn.execute("""
            DELETE FROM bi_posts WHERE (source,event_id) IN (
                SELECT source,event_id FROM bi_posts WHERE occurred_at < (SELECT facts_from FROM bi_state)
                ORDER BY occurred_at LIMIT 2000
            )
        """)
        hours = await conn.execute("""
            DELETE FROM bi_mentions_hourly WHERE (revision_id,hour_start,entity_key) IN (
                SELECT revision_id,hour_start,entity_key FROM bi_mentions_hourly
                WHERE hour_start < (SELECT hours_from FROM bi_state) ORDER BY hour_start LIMIT 2000
            )
        """)
        runs = await conn.execute("""
            DELETE FROM bi_backfill_runs WHERE id IN (
                SELECT id FROM bi_backfill_runs WHERE range_end <= (SELECT hours_from FROM bi_state)
                ORDER BY id LIMIT 2000
            )
        """)
    return any(result == "DELETE 2000" for result in (posts, hours, runs))
