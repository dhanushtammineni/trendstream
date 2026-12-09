"""Synthetic-only retrieval evaluation and verified HNSW/exact comparison."""

import argparse
import asyncio
import json
import os
import platform
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from itertools import cycle, islice
from statistics import mean, median, quantiles
from time import perf_counter

import asyncpg
from dotenv import load_dotenv

from .config import ROOT, ModelSettings
from .embedding import Embedder, preprocess
from .store import EXACT_SEARCH, INDEXED_SEARCH, Post, persist_embeddings, vector_parameter
from .topics import ClusterSettings, cluster_posts

PLACES = ("the waterfront", "the campus", "the suburbs", "downtown", "the old town",
          "the market district", "the east side", "the main square", "the coast", "the highlands")
CONTEXTS = ("Worth checking before the weekend.", "A friend sent me the update this morning.",
            "Sharing this for anyone planning tomorrow.", "Someone asked about this at lunch.",
            "Saving this for our group chat.", "I noticed this on my way home.",
            "A follow-up to yesterday's conversation.", "This came up at the library today.",
            "Posting a short update while I remember.", "I heard about this from a neighbor.")


def score(rankings, judgments, k):
    reciprocal_ranks = [
        next((1 / rank for rank, item in enumerate(ranking[:k], 1) if item in relevant), 0)
        for ranking, relevant in zip(rankings, judgments, strict=True)
    ]
    return {"hit_at_k": mean(value > 0 for value in reciprocal_ranks), "mrr_at_k": mean(reciprocal_ranks)}


def latency(values):
    return {"p50_ms": median(values), "p95_ms": quantiles(values, n=20, method="inclusive")[18]}


class ConnectionPool:
    """Use one connection so benchmark writes can only target its temporary relation."""
    def __init__(self, conn):
        self.conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self.conn


async def compare(conn, vectors, model_key, start, end, k):
    args = [(vector_parameter(vector), model_key, start, end, k) for vector in vectors]
    async with conn.transaction():
        await conn.execute("""
            SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off;
            SET LOCAL enable_sort = off; SET LOCAL hnsw.iterative_scan = 'strict_order';
            SET LOCAL hnsw.ef_search = 80
        """)
        plan = await conn.fetchval("EXPLAIN (FORMAT JSON) " + INDEXED_SEARCH, *args[0])
        if "benchmark_cosine" not in plan:
            raise RuntimeError("The benchmark planner did not use its HNSW index")
        indexed = await conn.prepare(INDEXED_SEARCH)
        await indexed.fetch(*args[0])
        indexed_ids = []
        indexed_ms = []
        for values in args:
            start_time = perf_counter()
            rows = await indexed.fetch(*values)
            indexed_ms.append((perf_counter() - start_time) * 1000)
            indexed_ids.append({row["event_id"] for row in rows})

    plan = await conn.fetchval("EXPLAIN (FORMAT JSON) " + EXACT_SEARCH, *args[0])
    if "benchmark_cosine" in plan:
        raise RuntimeError("The exact baseline unexpectedly used HNSW")
    exact = await conn.prepare(EXACT_SEARCH)
    await exact.fetch(*args[0])
    exact_ms = []
    recalls = []
    for found, values in zip(indexed_ids, args, strict=True):
        start_time = perf_counter()
        rows = await exact.fetch(*values)
        exact_ms.append((perf_counter() - start_time) * 1000)
        truth = {row["event_id"] for row in rows}
        if truth:
            recalls.append(len(found & truth) / len(truth))
    return {
        "queries": len(args), "exact": latency(exact_ms), "hnsw": latency(indexed_ms),
        "hnsw_overlap_recall_at_k": mean(recalls) if recalls else None,
        "hnsw_underfilled_queries": sum(len(found) < k for found in indexed_ids),
    }


async def evaluate(samples, k):
    load_dotenv()
    model = ModelSettings.from_env()
    embedder = Embedder(model)
    fixture = json.loads((ROOT / "evaluation/retrieval.json").read_text(encoding="utf-8"))
    docs = list(fixture["posts"].items())
    queries = [preprocess(query["text"]) for query in fixture["queries"]]
    relevant = [set(query["relevant"]) for query in fixture["queries"]]
    now = datetime.now(UTC)
    corpus = [
        Post(f"synthetic:{i}", f"{text} Around {PLACES[(i // len(docs)) % len(PLACES)]}. "
             f"{CONTEXTS[(i // (len(docs) * len(PLACES))) % len(CONTEXTS)]}",
             now - timedelta(seconds=1 + (i * 4219) % 86400))
        for i, text in enumerate(islice(cycle(fixture["posts"].values()), samples))
    ]
    started = perf_counter()
    await embedder.encode(["Synthetic benchmark warm-up"])
    load_seconds = perf_counter() - started
    started = perf_counter()
    vectors = await embedder.encode([preprocess(post.text) for post in corpus])
    embed_seconds = perf_counter() - started
    query_vectors = await embedder.encode(queries)
    labelled_vectors = await embedder.encode([preprocess(text) for _, text in docs])
    conn = await asyncpg.connect(os.environ["DATABASE_URL"], timeout=5, command_timeout=180)
    try:
        pg_version = await conn.fetchval("SHOW server_version")
        pgvector = await conn.fetchval("SELECT extversion FROM pg_extension WHERE extname = 'vector'")
        # No live-table mutations. Closing the connection removes the benchmark relation.
        await conn.execute("""
            CREATE TEMP TABLE semantic_embeddings
            (LIKE public.semantic_embeddings INCLUDING DEFAULTS);
            ALTER TABLE pg_temp.semantic_embeddings ADD PRIMARY KEY (model_key, event_id);
            CREATE INDEX ON pg_temp.semantic_embeddings (model_key, occurred_at);
        """)
        pool = ConnectionPool(conn)
        await persist_embeddings(pool, model, [Post(key, text, now) for key, text in docs], labelled_vectors)
        rankings = []
        for vector in query_vectors:
            rows = await conn.fetch(
                EXACT_SEARCH, vector_parameter(vector), model.key, now - timedelta(hours=1),
                now + timedelta(seconds=1), k,
            )
            rankings.append([row["event_id"] for row in rows])
        quality = {str(cutoff): score(rankings, relevant, cutoff) for cutoff in sorted({1, min(k, 5), k})}
        await persist_embeddings(pool, model, corpus, vectors)
        started = perf_counter()
        await conn.execute("""
            CREATE INDEX benchmark_cosine ON pg_temp.semantic_embeddings
            USING hnsw (embedding vector_cosine_ops) WITH (m=16, ef_construction=64);
        """)
        build_seconds = perf_counter() - started
        await conn.execute("ANALYZE pg_temp.semantic_embeddings")
        index_bytes = await conn.fetchval("SELECT pg_relation_size('pg_temp.benchmark_cosine')")
        comparisons = {
            str(hours): await compare(conn, list(query_vectors) * 4, model.key,
                                      now - timedelta(hours=hours), now + timedelta(seconds=1), k)
            for hours in (24, 1)
        }
    finally:
        await conn.close()

    settings = ClusterSettings()
    cluster_rows = [
        {"event_id": post.event_id, "post_text": post.text, "embedding": vector_parameter(vector)}
        for post, vector in zip(corpus[:settings.max_samples], vectors[:settings.max_samples], strict=True)
    ]
    started = perf_counter()
    clustering = await asyncio.to_thread(cluster_posts, cluster_rows, settings)
    cluster_seconds = perf_counter() - started
    return {
        "source": fixture["source"], "data_kind": "synthetic, isolated PostgreSQL temporary table",
        "platform": platform.platform(), "python": platform.python_version(),
        "postgres": pg_version, "pgvector": pgvector, "model": model.name, "revision": model.revision,
        "batch_size": model.batch_size, "cpu_threads": model.threads, "max_tokens": model.max_tokens,
        "synthetic_posts": samples, "labelled_posts": len(docs), "labelled_queries": len(queries),
        "top_k": k, "model_warmup_seconds": load_seconds, "embedding_seconds": embed_seconds,
        "embeddings_per_second": samples / embed_seconds, "exact_labelled_retrieval": quality,
        "hnsw_index_bytes": index_bytes, "hnsw_build_seconds": build_seconds,
        "retrieval_by_time_window_hours": comparisons,
        "clustering": {"samples": len(cluster_rows), "seconds": cluster_seconds,
                       "topics": len(clustering.topics), "noise": clustering.noise, "status": clustering.status},
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--samples", type=int, default=2048, choices=range(24, 2401), metavar="24..2400")
    parser.add_argument("--top-k", type=int, default=10, choices=range(1, 25), metavar="1..24")
    args = parser.parse_args()
    print(json.dumps(asyncio.run(evaluate(args.samples, args.top_k)), indent=2))
