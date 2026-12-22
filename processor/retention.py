"""Bounded UTC finalization. No mutations unless RETENTION_MODE=apply."""
import argparse
import asyncio
import json
import os
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

import asyncpg
from dotenv import load_dotenv

from intelligence.sentiment import PROFILE
from intelligence.store import LOCK
from telemetry import counter, gauge, histogram, measure, serve

DURATION = histogram("retention_seconds", "Time per maintenance pass")
FAILURES = counter("retention_failures", "Failed maintenance transactions")
DELETED = counter("expired", "Committed deletions", "category")
STATE = gauge("retention", "Lifecycle observations", "measure")
HOUR = timedelta(hours=1)
DETAIL = dict(bi_posts="occurred_at", semantic_embeddings="occurred_at",
              semantic_topic_runs="window_start", active_users="window_start",
              ts_source_categories="window_start", ts_source_minutes="window_start", language_counts="window_start",
              hashtag_counts="window_start", post_counts="window_start")
HOURLY = dict(bi_mentions_hourly="hour_start", bi_backfill_runs="range_end")
START = """
    SELECT min(t) FROM (
        SELECT min(window_start) t FROM post_counts WHERE window_start>=$1 UNION ALL
        SELECT min(hour_start) FROM bi_mentions_hourly WHERE hour_start>=$1 UNION ALL
        SELECT min(hour_start) FROM bi_anomalies WHERE hour_start>=$1 UNION ALL
        SELECT min(window_start) FROM semantic_topic_runs WHERE window_start>=$1 UNION ALL
        SELECT min(occurred_at) FROM bi_posts WHERE occurred_at>=$1
    ) a
"""
ROLL = """
    INSERT INTO ts_history
    SELECT 'hour',bucket,source,metric,revision,dimension,n,positive,neutral,negative
    FROM ts_slice($1,$2,$3) WHERE n<>0
    UNION ALL
    (SELECT 'hour',$1,'all','hashtag',0,hashtag,sum(post_count),0,0,0
    FROM hashtag_counts WHERE window_start>=$1 AND window_start<$2 AND length(hashtag)<=64
    GROUP BY hashtag ORDER BY sum(post_count) DESC,hashtag LIMIT 50)
"""
EXTRA = """
    INSERT INTO ts_history
    SELECT 'hour',$1,source,'coverage',0,'active_minutes',count(*),0,0,0
    FROM ts_source_minutes WHERE window_start>=$1 AND window_start<$2 GROUP BY source
    UNION ALL
    SELECT 'hour',$1,'bluesky','coverage',0,'active_minutes',count(*),0,0,0
    FROM post_counts p LEFT JOIN (
        SELECT window_start,sum(n) n FROM ts_source_minutes WHERE window_start>=$1 AND window_start<$2
        GROUP BY window_start
    ) e USING(window_start)
    WHERE p.window_start>=$1 AND p.window_start<$2 AND p.post_count>coalesce(e.n,0) HAVING count(*)>0
    UNION ALL
    SELECT 'hour',$1,'all','topics',0,'clusters',count(*),0,0,0
    FROM semantic_topic_runs JOIN semantic_topics USING(run_id)
    WHERE window_start>=$1 AND window_start<$2 HAVING count(*)>0
    UNION ALL
    SELECT 'hour',$1,'all','topics',0,'sample_memberships',sum(member_count),0,0,0
    FROM semantic_topic_runs JOIN semantic_topics USING(run_id)
    WHERE window_start>=$1 AND window_start<$2 HAVING count(*)>0
    UNION ALL
    SELECT 'hour',$1,'all','topics',0,'runs',count(*),0,0,0
    FROM semantic_topic_runs WHERE window_start>=$1 AND window_start<$2 HAVING count(*)>0
    UNION ALL
    SELECT 'hour',$1,CASE WHEN profile LIKE '%/github' THEN 'github'
        WHEN profile LIKE '%/hackernews' THEN 'hackernews' ELSE 'all' END,
        'anomaly',revision_id,entity_key||':'||kind,count(*),0,0,0
    FROM bi_anomalies WHERE hour_start=$1 GROUP BY 3,revision_id,entity_key,kind
"""
PARENT = """
    INSERT INTO ts_history AS h
    SELECT $1::text,date_trunc($1,$2::timestamptz,'UTC'),source,metric,revision,dimension,
           n,positive,neutral,negative FROM ts_history WHERE grain='hour' AND bucket=$2
    ON CONFLICT (grain,bucket,metric,revision,source,dimension) DO UPDATE SET
        n=h.n+excluded.n,positive=h.positive+excluded.positive,
        neutral=h.neutral+excluded.neutral,negative=h.negative+excluded.negative
"""
VERIFY = """
    SELECT (SELECT coalesce(sum(post_count),0) FROM post_counts WHERE window_start>=$1 AND window_start<$2)
            =coalesce(sum(n) FILTER(WHERE metric='events'),0)
       AND (SELECT coalesce(sum(mentions),0) FROM bi_mentions_hourly WHERE hour_start=$1)
            =coalesce(sum(n) FILTER(WHERE metric='mentions'),0)
    FROM ts_history WHERE grain='hour' AND bucket=$1
"""


def setting(name, default, upper=8760):
    value = int(os.getenv(name, default))
    if not 1 <= value <= upper:
        raise ValueError(name)
    return value


def files(root, cutoff, limit):
    # Only immutable UUID files in complete expired partitions. Never follow links.
    if not root.exists():
        return
    for day in sorted(root.glob("date=????-??-??")):
        if day.is_symlink():
            continue
        for hour in sorted(day.glob("hour=??")):
            if hour.is_symlink():
                continue
            stamp = datetime.strptime(day.name + hour.name, "date=%Y-%m-%dhour=%H").replace(tzinfo=UTC)
            if stamp + HOUR > cutoff:
                continue
            for path in hour.glob("*.parquet"):
                if re.fullmatch("[0-9a-f]{32}[.]parquet", path.name) and not path.is_symlink():
                    if not path.resolve().is_relative_to(root.resolve()):
                        continue
                    yield path
                    limit -= 1
                    if not limit:
                        return


async def incomplete(conn, start, end):
    return await conn.fetchval("""
        SELECT EXISTS(SELECT FROM bi_posts p LEFT JOIN bi_sentiment s
          ON (p.source,p.event_id,$3::text)=(s.source,s.event_id,s.profile)
          WHERE occurred_at>=$1 AND occurred_at<$2 AND (status IS NULL OR status='failed' OR (status='unknown_language' AND p.language IS NOT NULL)))
    """, start, end, PROFILE)


async def finalize(conn, start, end):
    if await incomplete(conn, start, end):
        return False
    await conn.execute(ROLL, start, end, PROFILE)
    await conn.execute(EXTRA, start, end)
    if not await conn.fetchval(VERIFY, start, end):
        raise RuntimeError("hourly totals disagree")
    # A sealed hour contributes exactly once to both parents in the same transaction.
    checksum = """
        SELECT coalesce(sum(n),0),coalesce(sum(positive),0),coalesce(sum(neutral),0),
               coalesce(sum(negative),0) FROM ts_history
        WHERE grain=$1 AND bucket=date_trunc($1::text,$2::timestamptz,'UTC')
          AND metric IN ('events','mentions')
    """
    delta = await conn.fetchrow(checksum, "hour", start)
    for grain in ("day", "month"):
        previous = await conn.fetchrow(checksum, grain, start)
        await conn.execute(PARENT, grain, start)
        current = await conn.fetchrow(checksum, grain, start)
        if any(old + increment != new for old, increment, new in zip(previous, delta, current)):
            raise RuntimeError("historical counter mismatch")
    await conn.execute("INSERT INTO ts_export_queue VALUES($1) ON CONFLICT DO NOTHING", start.replace(hour=0))
    return True


async def cycle(conn, root, now, *, apply=False, archive=False):
    limit = setting("RETENTION_BATCH", 1000, 10000)
    cutoff = (now - HOUR * setting("RAW_HOURS", 24)).replace(minute=0, second=0, microsecond=0)
    report = {"apply": apply, "cutoff": cutoff.isoformat(), "pending": False, "sealed": 0}
    async with conn.transaction():
        await conn.execute("SET LOCAL lock_timeout='3s'")
        if not await conn.fetchval("SELECT pg_try_advisory_xact_lock(2140083011)"):
            raise RuntimeError("another retention pass is running")
        if apply:
            await conn.execute(LOCK)
        fence, rejected = await conn.fetchrow("SELECT sealed_before,rejected FROM ts_lifecycle" +
                                              (" FOR UPDATE" if apply else ""))
        if fence.tzinfo is None:
            fence = fence.replace(tzinfo=UTC)
        report["rejected"] = rejected
        earliest = await conn.fetchval(START, fence)
        start = max(fence, min(cutoff, earliest.replace(minute=0, second=0, microsecond=0) if earliest else cutoff))
        report["hours_due"] = max(0, int((cutoff-start)/HOUR))
        report["finalized_through"] = None if fence.year == 1 else fence.isoformat()
        if apply:
            if start < cutoff:
                if await finalize(conn, start, start + HOUR):
                    start += HOUR
                    report["sealed"] = 1
                else:
                    report["pending"] = True
            # Empty gaps carry no observations.
            await conn.execute("UPDATE ts_lifecycle SET sealed_before=$1", start)
            report["finalized_through"] = start.isoformat()
            await conn.execute("UPDATE bi_state SET facts_from=greatest(facts_from,$1)", start)
        else:
            report['pending'] = await incomplete(conn, start, cutoff)
            start = cutoff
        older = min(start, now - timedelta(days=setting("HISTORY_DAYS", 90)))
        if apply:
            await conn.execute("UPDATE bi_state SET hours_from=greatest(hours_from,$1)", older)
        records = {}
        for table, column in {**DETAIL, **HOURLY, "processed_events": "processed_at",
                              "ts_history": "bucket", "bi_anomalies": "hour_start"}.items():
            before = older if table in HOURLY or table == "ts_history" else start
            extra = ""
            if table == "processed_events":
                before = min(start, now - timedelta(days=setting("LEDGER_DAYS", 7)))
                extra = "AND event_minute < (SELECT sealed_before FROM ts_lifecycle)"
            if table == "ts_history":
                extra = "AND grain='hour'"
            if table == "bi_anomalies":
                extra = "AND cardinality(evidence)>0"
            candidates = f"SELECT ctid FROM {table} WHERE {column}<$1 {extra} ORDER BY {column} LIMIT {limit}"
            if apply:
                action = "UPDATE bi_anomalies SET evidence='{}'" if table == "bi_anomalies" else f"DELETE FROM {table}"
                result = await conn.execute(f"{action} WHERE ctid IN ({candidates})", before)
                records[table] = int(result.split()[-1])
            else:
                records[table] = await conn.fetchval(f"SELECT count(*) FROM ({candidates}) x", before)
        report["batches"] = records
        report["batch_limit"] = limit
        report["batch_full"] = any(n == limit for n in records.values())
        estimates = await conn.fetch("""
            SELECT relname,greatest(reltuples,0)::bigint AS estimated_rows,
                   pg_total_relation_size(oid) AS bytes
            FROM pg_class WHERE relnamespace=current_schema()::regnamespace
            AND relname=ANY($1::text[])
        """, list(records))
        report["estimated_rows"] = {name:n for name,n,_ in estimates}
        report["estimated_batch_bytes"] = sum(int(size * min(1,records[name]/n))
                                               for name,n,size in estimates if n)
        report["history_bytes"] = await conn.fetchval("SELECT pg_total_relation_size('ts_history')")
        report["database_bytes"] = await conn.fetchval("SELECT pg_database_size(current_database())")
        report["ledger_bytes"] = await conn.fetchval("SELECT pg_total_relation_size('processed_events')")
        report["oldest_match"] = await conn.fetchval("SELECT extract(epoch FROM min(occurred_at))::bigint FROM bi_posts")
        paths = list(files(root, start, min(100, limit)))
        # Old archive partitions may predate the aggregate store. Hold them for
        # review when even a day-level count is absent.
        report["unverified_files"] = 0
        if apply and paths:
            days = {p: datetime.strptime(p.parent.parent.name, "date=%Y-%m-%d").replace(tzinfo=UTC)
                    for p in paths}
            covered = {r[0] for r in await conn.fetch("""
                SELECT DISTINCT bucket FROM ts_history WHERE grain='day' AND metric='events'
                AND n>0 AND bucket=ANY($1::timestamptz[])
            """, list(set(days.values())))}
            paths = [p for p in paths if days[p] in covered]
            report["unverified_files"] = len(days) - len(paths)
        report["files"] = len(paths)
        report["archive_candidate_bytes"] = sum(p.stat().st_size for p in paths)
    if apply:
        for table, n in records.items():
            DELETED.labels(table).inc(n)
        if archive:
            # Only after the history commit. Readers use the same advisory lease.
            async with conn.transaction():
                if not await conn.fetchval("SELECT pg_try_advisory_xact_lock(2140083012)"):
                    raise RuntimeError("archive reader active")
                fd = None
                try:
                    if paths and os.name == "posix":
                        import fcntl
                        fd = os.open(root, os.O_RDONLY)
                        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    for path in paths:
                        path.unlink(missing_ok=True)
                        DELETED.labels("parquet").inc()
                finally:
                    if fd is not None:
                        os.close(fd)
    for name, n in report["estimated_rows"].items():
        STATE.labels("rows_" + name).set(n)
    for key, value in report.items():
        if isinstance(value, int):
            STATE.labels(key).set(value)
    return report


async def export_day(conn, folder):
    """A checkpointed compact mirror for dbt. PostgreSQL remains authoritative."""
    async with conn.transaction():
        day = await conn.fetchval("SELECT day_start FROM ts_export_queue ORDER BY 1 LIMIT 1 FOR UPDATE SKIP LOCKED")
        if day is None:
            return
        folder.mkdir(exist_ok=True, parents=True)
        dest = folder / (day.strftime("%Y-%m-%d") + ".csv")
        tmp = dest.with_suffix(".tmp")
        await conn.copy_from_query("""
            SELECT bucket,source,metric,revision,dimension,n,positive,neutral,negative FROM ts_history
            WHERE grain='day' AND bucket=$1 ORDER BY metric,revision,source,dimension
        """, day, output=str(tmp), format="csv", header=True)
        tmp.replace(dest)
        await conn.execute("DELETE FROM ts_export_queue WHERE day_start=$1", day)


async def main():
    load_dotenv()
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--preview", action="store_true")
    args = parser.parse_args()
    serve()
    async with asyncpg.create_pool(os.environ["DATABASE_URL"], min_size=1, max_size=1,
                                   command_timeout=45, server_settings={"timezone": "UTC"}) as pool:
        while True:
            delay = setting("RETENTION_INTERVAL", 300, 86400)
            try:
                with measure(DURATION, FAILURES):
                    active = not args.preview and os.getenv("RETENTION_MODE") == "apply"
                    if active:
                        from .recovery import check_groups
                        await asyncio.wait_for(check_groups(), 60)
                    async with pool.acquire() as conn:
                        if not await conn.fetchval("SELECT pg_try_advisory_lock(2140083011)"):
                            raise RuntimeError("competing maintenance worker")
                        try:
                            result = await cycle(conn, Path(os.getenv("ARCHIVE_PATH", "data/raw")), datetime.now(UTC),
                                                 apply=active, archive=os.getenv("EXPIRE_PARQUET") == "1")
                            if active:
                                await export_day(conn, Path(os.getenv("HISTORY_PATH", "data/history")))
                        finally:
                            await conn.execute("SELECT pg_advisory_unlock(2140083011)")
                    print(json.dumps(result), flush=True)
                    if result["apply"] and ((result["sealed"] and result["hours_due"] > 1)
                                            or result["batch_full"]):
                        delay = 2
            except Exception as exc:
                print(json.dumps({"retention_error": type(exc).__name__}), flush=True)
                if args.once:
                    raise SystemExit(1)
            if args.once:
                break
            await asyncio.sleep(delay)


if __name__ == "__main__":
    asyncio.run(main())
