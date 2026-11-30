
import os

import asyncpg

from dotenv import load_dotenv


load_dotenv()


async def create_pool():
    return await asyncpg.create_pool(
        dsn=os.environ["DATABASE_URL"],
        min_size=1,
        max_size=5,
    )


async def process_batch(pool, events):
    processed = 0
    duplicates = 0

    async with pool.acquire() as conn:

        async with conn.transaction():

            for event in events:

                inserted = await conn.fetchval(
                    """
                    INSERT INTO processed_events (event_id)
                    VALUES ($1)
                    ON CONFLICT DO NOTHING
                    RETURNING event_id
                    """,
                    event["event_id"],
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

                processed += 1

    return processed, duplicates
