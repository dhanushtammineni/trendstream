"""Independent, restartable worker for retained Intelligence evidence."""
import argparse
import asyncio
import os
from datetime import UTC, datetime, timedelta
from time import monotonic, perf_counter

import asyncpg
from dotenv import load_dotenv

import telemetry
from .analytics import HOUR, floor_hour
from .anomalies import reconcile
from .config import Period
from .sentiment import Classifier, LABELS, PROFILE, preprocess, process

BACKLOG = telemetry.gauge("sentiment_backlog", "Pending or failed retained posts")
COVERAGE = telemetry.gauge("sentiment_coverage", "Classified fraction of retained posts")
MODEL_READY = telemetry.gauge("sentiment_ready", "Classifier loaded")
HEARTBEAT = telemetry.gauge("signals_heartbeat_seconds", "Last completed polling iteration")
DETECTIONS = telemetry.counter("anomaly_checks", "Anomaly reconciliation outcomes", "outcome")

EXAMPLES = (
    ("I absolutely love the new release!", "positive"),
    ("These features are not good at all.", "negative"),
    ("The service is back online at 10 UTC.", "neutral"),
    ("Great, another outage. Just what I needed.", "negative"),
    ("Love the color, hate the fit.", "neutral"),
    ("North or South? They both start at noon.", "neutral"),
    ("This update is fantastic, thank you @team!", "positive"),
    ("I regret buying this. Never again.", "negative"),
    ("That wasn't bad at all, I'd go again!", "positive"),
    ("The new menu is available here https://example.org", "neutral"),
    ("So glad I paid extra to wait two hours 🙃", "negative"),
    ("I prefer River to Sky, but both are excellent.", "positive"),
)


def evaluate(classifier, size):
    start = perf_counter()
    correct = 0
    for offset in range(0, len(EXAMPLES), size):
        batch = EXAMPLES[offset:offset + size]
        scores = classifier([preprocess(text) for text, _ in batch])
        for (text, expected), row in zip(batch, scores, strict=True):
            actual = LABELS[row.index(max(row))]
            correct += actual == expected
            print(text, expected, actual)
    print(PROFILE, correct, "/", len(EXAMPLES), "seconds", round(perf_counter() - start, 3))


async def scan(conn, start, end):
    history = int(os.getenv("SIGNAL_HISTORY", "12"))
    minimum = int(os.getenv("SIGNAL_MIN", "10"))
    threshold = float(os.getenv("SIGNAL_Z", "3.5"))
    if not (6 <= history <= 168 and minimum >= 3 and 1 <= threshold <= 100):
        raise ValueError("Invalid anomaly thresholds")
    end = min(floor_hour(end), floor_hour(datetime.now(UTC) - timedelta(minutes=10)))
    while start < end:
        stop = min(end, start + 24 * HOUR)
        revisions = await conn.fetch("""
            SELECT id,effective_at FROM bi_revisions r WHERE EXISTS (
              SELECT FROM bi_mentions_hourly WHERE revision_id=r.id AND hour_start >= $1 AND hour_start < $2
            ) OR EXISTS (
              SELECT FROM bi_anomalies WHERE revision_id=r.id AND hour_start >= $1 AND hour_start < $2
            )
        """, start - history * HOUR, stop)
        for revision in revisions:
            async with conn.transaction():
                await conn.execute("SELECT pg_advisory_xact_lock(2140083002)")
                new, removed = await reconcile(conn, revision, start, stop, history, minimum, threshold)
            DETECTIONS.labels("created").inc(new)
            DETECTIONS.labels("retracted").inc(removed)
        DETECTIONS.labels("completed").inc()
        start = stop


async def monitor(conn):
    total, pending, classified = await conn.fetchrow("""
        SELECT count(*),count(*) FILTER (WHERE status IS NULL OR status='failed'),
               count(*) FILTER (WHERE status='classified')
        FROM bi_posts p LEFT JOIN bi_sentiment s
          ON (s.source,s.event_id,s.profile)=(p.source,p.event_id,$1)
        WHERE occurred_at >= (SELECT facts_from FROM bi_state)
    """, PROFILE)
    BACKLOG.set(pending)
    COVERAGE.set(classified / total if total else float("nan"))


async def run(args):
    size = int(os.getenv("SIGNAL_BATCH", "8"))
    if not 1 <= size <= 32:
        raise ValueError("SIGNAL_BATCH must be 1..32")
    if args.command == "download":
        await asyncio.to_thread(Classifier, True)
        print("Cached", PROFILE)
        return
    if args.command == "evaluate":
        classifier = await asyncio.to_thread(Classifier)
        await asyncio.to_thread(evaluate, classifier, size)
        return
    conn = await asyncpg.connect(os.environ["DATABASE_URL"], timeout=5, command_timeout=60)
    try:
        if not await conn.fetchval("SELECT pg_try_advisory_lock(2140083010)"):
            raise RuntimeError("Stop the signals worker before running a separate backfill")
        if args.command == "backfill":
            period = Period(start=args.start, end=args.end)
            if not 1 <= args.limit <= 100000:
                raise ValueError("Backfill limit must be 1..100000")
            model = await asyncio.to_thread(Classifier)
            done = 0
            while done < args.limit:
                n = await process(conn, model, min(size, args.limit - done), period.start, period.end)
                if not n:
                    break
                done += n
            # A late score also changes subsequent hours whose baseline includes it.
            tail = int(os.getenv("SIGNAL_HISTORY", "12"))
            await scan(conn, floor_hour(period.start), floor_hour(period.end) + (tail + 1) * HOUR)
            print("Processed", done, "retained posts")
            return
        telemetry.serve()
        model = None
        retry = check = 0
        while True:
            if model is None and monotonic() >= retry:
                try:
                    model = await asyncio.to_thread(Classifier)
                    MODEL_READY.set(1)
                except Exception as exc:
                    print("Sentiment model unavailable", type(exc).__name__, flush=True)
                    retry = monotonic() + 300
            n = await process(conn, model, size)
            if monotonic() >= check:
                end = floor_hour(datetime.now(UTC))
                try:
                    await scan(conn, end - 24 * HOUR, end)
                except Exception as exc:
                    DETECTIONS.labels("failed").inc()
                    print("Anomaly scan failed", type(exc).__name__, flush=True)
                await monitor(conn)
                check = monotonic() + 60
            HEARTBEAT.set_to_current_time()
            await asyncio.sleep(.1 if n else 5)
    finally:
        await conn.close()


if __name__ == "__main__":
    load_dotenv()
    parser = argparse.ArgumentParser()
    parser.add_argument("command", nargs="?", choices=["worker", "download", "evaluate", "backfill"], default="worker")
    parser.add_argument("--start")
    parser.add_argument("--end")
    parser.add_argument("--limit", type=int, default=1000)
    asyncio.run(run(parser.parse_args()))
