"""Transactionally apply only newly accepted event contributions."""
import os
from contextlib import contextmanager, suppress
from datetime import UTC

import psycopg

from processor.ownership import WRITER_BUSY, WRITER_LOCK, WRITER_UNLOCK, database_address, schema_name

CREATE_STAGE = """
CREATE TEMP TABLE spark_contributions (
    event_id text NOT NULL, window_start timestamptz NOT NULL, did text NOT NULL,
    hashtags text[] NOT NULL, languages text[] NOT NULL,
    partition_id integer NOT NULL, offset_id bigint NOT NULL, event_time_us bigint
) ON COMMIT DELETE ROWS
"""
MERGE = """
WITH candidates AS MATERIALIZED (
    SELECT DISTINCT ON (event_id) * FROM spark_contributions
    ORDER BY event_id, partition_id, offset_id
), new_ids AS (
    INSERT INTO processed_events (event_id,event_minute)
    SELECT event_id,window_start FROM candidates
    ON CONFLICT DO NOTHING RETURNING event_id
), accepted AS MATERIALIZED (
    SELECT candidates.* FROM candidates JOIN new_ids USING (event_id)
), posts AS (
    INSERT INTO post_counts (window_start, post_count)
    SELECT window_start, count(*) FROM accepted GROUP BY window_start
    ON CONFLICT (window_start) DO UPDATE SET post_count = post_counts.post_count + EXCLUDED.post_count
), hashtags AS (
    INSERT INTO hashtag_counts (window_start, hashtag, post_count)
    SELECT window_start, tag, count(*) FROM accepted CROSS JOIN LATERAL unnest(hashtags) AS tag
    GROUP BY window_start, tag
    ON CONFLICT (window_start, hashtag)
    DO UPDATE SET post_count = hashtag_counts.post_count + EXCLUDED.post_count
), languages AS (
    INSERT INTO language_counts (window_start, language, post_count)
    SELECT window_start, lang, count(*) FROM accepted CROSS JOIN LATERAL unnest(languages) AS lang
    GROUP BY window_start, lang
    ON CONFLICT (window_start, language)
    DO UPDATE SET post_count = language_counts.post_count + EXCLUDED.post_count
), categories AS (
    INSERT INTO ts_source_categories
    SELECT window_start,split_part(event_id,':',1),category,value,count(*)
    FROM accepted CROSS JOIN LATERAL (
        SELECT 'hashtags' AS category,unnest(hashtags) AS value
        UNION ALL SELECT 'languages',unnest(languages)
    ) x WHERE event_id LIKE 'github:%' OR event_id LIKE 'hackernews:%'
    GROUP BY 1,2,3,4 ON CONFLICT (window_start,source,category,value)
    DO UPDATE SET n=ts_source_categories.n+excluded.n
), users AS (
    INSERT INTO active_users (window_start, did)
    SELECT DISTINCT window_start, did FROM accepted ON CONFLICT DO NOTHING
)
SELECT array_agg(event_time_us) FROM accepted
"""


@contextmanager
def open_sink():
    schema = schema_name()
    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True, connect_timeout=5,
                         options=f"-c search_path={schema} -c timezone=UTC", **database_address()) as conn:
        if not conn.execute(WRITER_LOCK).fetchone()[0]:
            raise RuntimeError(WRITER_BUSY)
        try:
            conn.execute(CREATE_STAGE)
            yield conn
        finally:
            # Wait for PostgreSQL to release ownership before a graceful handoff.
            # A lost connection releases its lock when the server ends the session.
            with suppress(psycopg.OperationalError):
                conn.execute(WRITER_UNLOCK)


def write_rows(conn, rows, *, accepted_times=None):
    count = 0
    with conn.transaction(), conn.cursor() as cursor:
        with cursor.copy("COPY spark_contributions FROM STDIN") as copy:
            for row in rows:
                window = row["window_start"]
                window = window.replace(tzinfo=UTC) if window.tzinfo is None else window.astimezone(UTC)
                copy.write_row((row["event_id"], window, row["did"], row["hashtags"], row["languages"],
                                row["partition"], row["offset"],
                                row["event_time_us"] if accepted_times is not None else None))
                count += 1
        accepted = (cursor.execute(MERGE).fetchone()[0] or []) if count else []
    if accepted_times is not None:
        accepted_times.extend(value / 1_000_000 for value in accepted)
    return count, len(accepted)
