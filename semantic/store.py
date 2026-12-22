import json
from dataclasses import dataclass
from datetime import datetime

from .config import ModelSettings


@dataclass(frozen=True)
class Post:
    event_id: str
    text: str
    occurred_at: datetime
    source_url: str | None = None


def vector_parameter(vector) -> str:
    return json.dumps([float(value) for value in vector], allow_nan=False, separators=(",", ":"))


async def missing_posts(pool, model: ModelSettings, posts: list[Post]) -> list[Post]:
    if not posts:
        return []
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT event_id FROM semantic_embeddings WHERE model_key = $1 AND event_id = ANY($2::text[])",
            model.key, [post.event_id for post in posts],
        )
    existing = {row["event_id"] for row in rows}
    return [post for post in posts if post.event_id not in existing]


async def persist_embeddings(pool, model: ModelSettings, posts: list[Post], vectors):
    config = json.dumps(model.config)
    rows = [
        (model.key, post.event_id, post.text, post.occurred_at, model.name, model.revision,
         config, vector_parameter(vector), post.source_url)
        for post, vector in zip(posts, vectors, strict=True)
    ]
    if not rows:
        return
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.executemany(
                """
                INSERT INTO semantic_embeddings
                    (model_key, event_id, post_text, occurred_at, model_name, model_revision, model_config, embedding, source_url)
                VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8::vector, $9)
                ON CONFLICT (model_key, event_id) DO NOTHING
                """, rows,
            )


SEARCH_SQL = """
    SELECT event_id, source_url, post_text, occurred_at, 1 - (embedding <=> $1::vector) AS similarity
    FROM semantic_embeddings
    WHERE model_key = $2 AND occurred_at >= $3 AND occurred_at < $4
"""
EXACT_SEARCH = SEARCH_SQL + "ORDER BY (embedding <=> $1::vector) + 0, event_id LIMIT $5"
INDEXED_SEARCH = SEARCH_SQL + "ORDER BY embedding <=> $1::vector LIMIT $5"


async def search_embeddings(pool, model_key, vector, start, end, top_k, *, exact=False, source='all'):
    args = vector_parameter(vector), model_key, start, end, top_k
    clause = ""
    if source != "all":
        clause = "AND split_part(event_id, ':', 1)=$6 "
        args += ("did" if source == "bluesky" else source,)
    exact_sql = EXACT_SEARCH.replace("ORDER BY", clause + "ORDER BY")
    indexed_sql = INDEXED_SEARCH.replace("ORDER BY", clause + "ORDER BY")
    async with pool.acquire(timeout=5) as conn:
        if exact:
            return await conn.fetch(exact_sql, *args)
        async with conn.transaction(readonly=True):
            await conn.execute("SET LOCAL hnsw.iterative_scan = 'strict_order'; SET LOCAL hnsw.ef_search = 80")
            rows = await conn.fetch(indexed_sql, *args)
            if len(rows) < top_k:
                return await conn.fetch(exact_sql, *args)
            return rows
