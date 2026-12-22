
import os

import asyncpg

from dotenv import load_dotenv

from processor.ownership import WRITER_BUSY, WRITER_TRANSACTION_LOCK, database_address, schema_name
from telemetry import record_commit


load_dotenv()


async def create_pool():
    return await asyncpg.create_pool(
        dsn=os.environ["DATABASE_URL"],
        min_size=1,
        max_size=5,
        server_settings={"search_path": schema_name()},
        **database_address(),
    )


async def process_batch(pool, events):
    async with pool.acquire() as conn, conn.transaction():
        if not await conn.fetchval(WRITER_TRANSACTION_LOCK):
            raise RuntimeError(WRITER_BUSY)
        return await process_batch_on_connection(conn, events)


async def process_batch_on_connection(conn, events, *, event_times=None):
    processed = 0
    duplicates = 0

    accepted_times = []
    async with conn.transaction():
        for index, event in enumerate(events):

            inserted = await conn.fetchval(
                """
                INSERT INTO processed_events (event_id,event_minute)
                VALUES ($1,$2)
                ON CONFLICT DO NOTHING
                RETURNING event_id
                """,
                event["event_id"], event["window_start"],
            )

            if inserted is None:
                duplicates += 1
                continue

            window = event["window_start"]

            await conn.execute(
                """
                INSERT INTO post_counts
                    (window_start, post_count)
                VALUES ($1, 1)
                ON CONFLICT (window_start)
                DO UPDATE SET
                    post_count =
                    post_counts.post_count + 1
                """,
                window,
            )

            if event["hashtags"]:
                await conn.executemany(
                    """
                    INSERT INTO hashtag_counts
                        (window_start, hashtag, post_count)
                    VALUES ($1, $2, 1)
                    ON CONFLICT (window_start, hashtag)
                    DO UPDATE SET
                        post_count =
                        hashtag_counts.post_count + 1
                    """,
                    [
                        (window, tag)
                        for tag in event["hashtags"]
                    ],
                )

            await conn.executemany(
                """
                INSERT INTO language_counts
                    (window_start, language, post_count)
                VALUES ($1, $2, 1)
                ON CONFLICT (window_start, language)
                DO UPDATE SET
                    post_count =
                    language_counts.post_count + 1
                """,
                [
                    (window, lang)
                    for lang in event["languages"]
                ],
            )

            await conn.execute(
                """
                INSERT INTO active_users
                    (window_start, did)
                VALUES ($1, $2)
                ON CONFLICT DO NOTHING
                """,
                window,
                event["did"],
            )

            source = event["event_id"].split(":", 1)[0]
            if source in ("github", "hackernews"):
                await conn.executemany("""
                    INSERT INTO ts_source_categories VALUES($1,$2,$3,$4,1)
                    ON CONFLICT (window_start,source,category,value)
                    DO UPDATE SET n=ts_source_categories.n+1
                """, [(window, source, category, value) for category in ("hashtags", "languages")
                      for value in event[category]])
            processed += 1
            if event_times is not None:
                accepted_times.append(event_times[index])

    if event_times is not None:
        record_commit("python", accepted_times, duplicates)
    return processed, duplicates
