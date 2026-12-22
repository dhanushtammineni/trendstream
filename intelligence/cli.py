"""Local operator commands for demonstration setup and bounded archive scans."""
import argparse
import asyncio
import os
from datetime import datetime, timedelta
from itertools import islice
from pathlib import Path

import asyncpg
from dotenv import load_dotenv

from .config import Period, Watchlist
from .matching import COLLECTION, bluesky_post, external_post
from .store import LOCK, WORKSPACE, BatchWriter, save_watchlist
from .worker import retention_settings

DEMO = "AI Industry Competitive Intelligence"
DEMO_RULES = {
    "OpenAI": [("OpenAI", (), ()), ("ChatGPT", (), ()), ("GPT", ("OpenAI", "ChatGPT", "model"), ("partition table",))],
    "Anthropic": [("Anthropic", (), ()), ("Claude", ("Anthropic", "model", "AI", "coding"), ("Monet", "Debussy"))],
    "Google AI": [("Google AI", (), ()), ("Google DeepMind", (), ()), ("Gemini", ("Google", "model", "AI"), ("zodiac", "horoscope", "spacecraft"))],
    "DeepSeek": [("DeepSeek", (), ()), ("DeepSeek R1", (), ()), ("R1", ("DeepSeek",), ("Yamaha",))],
}


async def seed(conn):
    payload = Watchlist(name="AI model providers", entities=[
        dict(key=name.lower().replace(" ", "-"), name=name, role="focal" if index == 0 else "competitor",
             rules=[dict(phrase=phrase, method="alias" if i else "keyword", required=required, excluded=excluded)
                    for i, (phrase, required, excluded) in enumerate(rules)])
        for index, (name, rules) in enumerate(DEMO_RULES.items())
    ])
    async with conn.transaction():
        await conn.execute(LOCK)
        seeded = await conn.fetchval("SELECT watchlist_id FROM bi_seeds WHERE seed_key='ai-industry'")
        if seeded:
            return seeded
        await conn.execute("""
            INSERT INTO bi_projects(workspace_key,name) VALUES($1,$2) ON CONFLICT DO NOTHING
        """, WORKSPACE, DEMO)
        project = await conn.fetchval("SELECT id FROM bi_projects WHERE workspace_key=$1 AND name=$2", WORKSPACE, DEMO)
        existing = await conn.fetchval("SELECT id FROM bi_watchlists WHERE project_id=$1 AND name=$2", project, payload.name)
        watchlist = existing or (await save_watchlist(conn, payload, project_id=project))["id"]
        await conn.execute("INSERT INTO bi_seeds VALUES('ai-industry',$1)", watchlist)
        return watchlist


def archive_files(root, period):
    hour = period.start.replace(minute=0, second=0, microsecond=0)
    while hour < period.end:
        directory = root / f"date={hour:%Y-%m-%d}" / f"hour={hour:%H}"
        yield from directory.glob("*.parquet")
        hour += timedelta(hours=1)


def archive_batches(root, period, max_rows):
    from pyarrow.parquet import ParquetFile

    scanned = 0
    paths = list(islice(archive_files(root, period), 2001))
    if len(paths) > 2000:
        raise ValueError("Archive file limit exceeded. Use a smaller range.")
    if not paths:
        raise ValueError("No archive files are available for the selected period")
    for path in sorted(paths):
        if not path.resolve().is_relative_to(root):
            raise ValueError("Archive files must stay within the archive root")
        with ParquetFile(path) as parquet:
            if scanned + parquet.metadata.num_rows > max_rows:
                raise ValueError("Archive row limit exceeded. Use a smaller range.")
            for batch in parquet.iter_batches(
                batch_size=250, columns=["event_id", "did", "event_time", "text", "hashtags", "languages", "source", "source_url"]
            ):
                scanned += batch.num_rows
                posts = []
                for row in batch.to_pylist():
                    if period.start <= row["event_time"] < period.end:
                        if row.get("source") in ("github", "hackernews"):
                            posts.append(external_post(row["source"], row["event_id"], row["source_url"],
                                                       row["did"], row["event_time"], row["text"], row["hashtags"] or ()))
                            continue
                        prefix = f'{row["did"]}:{COLLECTION}:'
                        if not row["event_id"].startswith(prefix):
                            raise ValueError("Archive event identity does not match its author")
                        posts.append(bluesky_post(row["did"], row["event_id"][len(prefix):],
                                                  row["event_time"], row["text"], row["hashtags"] or (), row.get("languages")))
                yield posts, scanned


async def backfill(conn, watchlist, revision, period, root, max_rows, *, space=WORKSPACE):
    if not all(0 < value < 2**63 for value in (watchlist, revision)):
        raise ValueError("Watchlist and revision IDs must be positive 64-bit integers")
    if period.end - period.start > timedelta(days=7) or not 1 <= max_rows <= 1_000_000:
        raise ValueError("Backfill accepts up to seven days and one million scanned rows")
    if not await conn.fetchval(
        """SELECT r.id FROM bi_revisions r JOIN bi_watchlists w ON w.id=r.watchlist_id
           JOIN bi_projects p ON p.id=w.project_id WHERE r.id=$1 AND w.id=$2 AND p.workspace_key=$3""",
        revision, watchlist, space
    ):
        raise ValueError("Unknown watchlist revision")
    fact_days, _ = retention_settings()
    async with conn.transaction():
        await conn.execute(LOCK)
        cutoff = await conn.fetchval("""
            SELECT greatest(facts_from,clock_timestamp()-$1::interval)
            FROM bi_state
        """, min(timedelta(days=fact_days), timedelta(hours=int(os.getenv('RAW_HOURS',24)))))
        if period.start < cutoff:
            raise ValueError("Backfill must stay within the evidence retention window")
    writer = BatchWriter()
    scanned = 0
    for posts, scanned in archive_batches(root.resolve(), period, max_rows):
        await writer.write(conn, posts, revision_id=revision)
    async with conn.transaction():
        await conn.execute(LOCK)
        if period.start < await conn.fetchval("SELECT facts_from FROM bi_state"):
            raise ValueError("Retention advanced while scanning. Retry with a newer range.")
        await conn.execute("""
            INSERT INTO bi_backfill_runs(revision_id,source,range_start,range_end,scanned)
            VALUES($1,'mixed',$2,$3,$4)
            ON CONFLICT (revision_id,source,range_start,range_end) DO UPDATE
            SET scanned=excluded.scanned,completed_at=clock_timestamp()
        """, revision, period.start, period.end, scanned)
        await conn.execute("UPDATE bi_watchlists SET data_version=data_version+1 WHERE id=$1", watchlist)
    return scanned


async def main(args):
    load_dotenv()
    conn = await asyncpg.connect(os.environ["DATABASE_URL"], timeout=5, command_timeout=30)
    try:
        if args.command == "seed":
            print(f"Demonstration watchlist ID: {await seed(conn)}")
        else:
            await conn.execute("SELECT pg_advisory_lock_shared(2140083012)")
            period = Period(start=args.start, end=args.end)
            root = Path(os.getenv("ARCHIVE_PATH", "data/raw")).resolve(strict=True)
            print(f"Scanned rows: {await backfill(conn, args.watchlist, args.revision, period, root, args.max_rows, space=args.space)}")
    finally:
        await conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("seed")
    scan = sub.add_parser("backfill")
    scan.add_argument("--space", default=WORKSPACE)
    scan.add_argument("--watchlist", type=int, required=True)
    scan.add_argument("--revision", type=int, required=True)
    scan.add_argument("--start", type=datetime.fromisoformat, required=True)
    scan.add_argument("--end", type=datetime.fromisoformat, required=True)
    scan.add_argument("--max-rows", type=int, default=250_000)
    try:
        asyncio.run(main(parser.parse_args()))
    except (ValueError, OSError) as exc:
        parser.error(str(exc))
