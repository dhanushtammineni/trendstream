import asyncio
import json
import logging
import os
import re
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from time import perf_counter

import asyncpg
from dotenv import load_dotenv

from telemetry import counter, gauge, histogram, measure, serve

from .config import ModelSettings, retention_days, setting

logger = logging.getLogger(__name__)
CLUSTER_DURATION = histogram("topic_clustering_seconds", "Topic clustering computation duration")
CLUSTER_FAILURES = counter("topic_clustering_failures", "Failed clustering computations")
CLUSTERS = gauge("topic_clusters", "Clusters in the latest committed run")
NOISE = gauge("topic_noise", "Noise posts in the latest committed run")
LAST_RUN = gauge("topic_last_run_timestamp_seconds", "Time of the latest committed topic run")
LINK_OR_HANDLE = re.compile(r"https?://\S+|(?<!\w)@[\w.-]+", re.IGNORECASE)


@dataclass(frozen=True)
class ClusterSettings:
    window_hours: int = 6
    max_samples: int = 2000
    min_cluster_size: int = 8
    min_samples: int = 4

    @classmethod
    def from_env(cls, days):
        maximum = setting("TOPIC_MAX_SAMPLES", 2000, 2, 5000)
        return cls(
            setting("TOPIC_WINDOW_HOURS", 6, 1, days * 24 - 1),
            maximum, setting("TOPIC_MIN_CLUSTER_SIZE", 8, 2, maximum),
            setting("TOPIC_MIN_SAMPLES", 4, 1, maximum),
        )


@dataclass
class Topic:
    index: int
    label: str
    members: list[tuple[str, float, int | None]]


@dataclass
class Clustering:
    status: str
    noise: int
    topics: list[Topic]


def cluster_posts(rows, settings: ClusterSettings) -> Clustering:
    if not rows:
        return Clustering("empty", 0, [])
    if len(rows) < max(settings.min_cluster_size, settings.min_samples):
        return Clustering("insufficient_samples", 0, [])

    import numpy as np
    from sklearn.cluster import HDBSCAN
    from sklearn.feature_extraction.text import TfidfVectorizer
    from threadpoolctl import threadpool_limits

    matrix = np.asarray([json.loads(row["embedding"]) for row in rows], dtype=np.float32)
    with threadpool_limits(limits=1):
        fitted = HDBSCAN(
            min_cluster_size=settings.min_cluster_size, min_samples=settings.min_samples,
            metric="euclidean", n_jobs=1, cluster_selection_method="eom",
        ).fit(matrix)
    groups = sorted(set(fitted.labels_) - {-1})
    if not groups:
        return Clustering("complete", len(rows), [])
    texts = [LINK_OR_HANDLE.sub(" ", row["post_text"]) for row in rows]
    vectorizer = TfidfVectorizer(stop_words="english", ngram_range=(1, 2), max_features=3000)
    try:
        terms = vectorizer.fit_transform(texts)
    except ValueError as exc:
        if "empty vocabulary" not in str(exc):
            raise
        terms = None
    vocabulary = vectorizer.get_feature_names_out() if terms is not None else []
    topics = []
    for index in groups:
        members = np.flatnonzero(fitted.labels_ == index)
        centroid = matrix[members].mean(axis=0)
        # Unit-length inputs make this dot product a cosine ranking for a fixed centroid.
        ordered = sorted(members, key=lambda i: (-float(matrix[i] @ centroid), rows[i]["event_id"]))
        rank = {row_index: order for order, row_index in enumerate(ordered[:3], 1)}
        label_terms = []
        if terms is not None:
            weights = np.asarray(terms[members].mean(axis=0)).ravel()
            ranked = sorted(
                np.flatnonzero(weights),
                key=lambda i: (-round(float(weights[i]), 8), -vocabulary[i].count(" "), vocabulary[i]),
            )
            for term_index in ranked:
                if len(label_terms) == 3:
                    break
                term = str(vocabulary[term_index])
                if not any(term in prior or prior in term for prior in label_terms):
                    label_terms.append(term)
        topics.append(Topic(
            int(index), " / ".join(label_terms) or "Unlabelled topic",
            [(rows[i]["event_id"], float(fitted.probabilities_[i]), rank.get(i)) for i in ordered],
        ))
    return Clustering("complete", int(np.sum(fitted.labels_ == -1)), topics)


async def prune(pool, cutoff):
    async with pool.acquire() as conn:
        # Run labels may be derived from any post in their window.
        await conn.execute("DELETE FROM semantic_topic_runs WHERE window_start < $1", cutoff)
        while True:
            deleted = await conn.execute(
                """
                DELETE FROM semantic_embeddings WHERE ctid IN (
                    SELECT ctid FROM semantic_embeddings WHERE occurred_at < $1
                    ORDER BY occurred_at LIMIT 5000 FOR UPDATE SKIP LOCKED
                )
                """, cutoff,
            )
            if deleted != "DELETE 5000":
                break


async def discover(pool, model_key, settings, *, now=None):
    end = now or datetime.now(UTC)
    import os
    start = end - timedelta(hours=min(settings.window_hours, int(os.getenv("RAW_HOURS", 24))))
    async with pool.acquire() as conn:
        async with conn.transaction():
            # A second discovery worker skips an overlapping run.
            if not await conn.fetchval("SELECT pg_try_advisory_xact_lock(2140083002)"):
                return None
            rows = await conn.fetch(
                """
                SELECT event_id, post_text, embedding::text AS embedding FROM semantic_embeddings
                WHERE model_key = $1 AND occurred_at >= $2 AND occurred_at < $3
                ORDER BY occurred_at DESC, event_id LIMIT $4
                """, model_key, start, end, settings.max_samples,
            )
            began = perf_counter()
            with measure(CLUSTER_DURATION, CLUSTER_FAILURES):
                result = await asyncio.to_thread(cluster_posts, rows, settings)
            run_id = await conn.fetchval(
                """
                INSERT INTO semantic_topic_runs
                    (model_key, window_start, window_end, status, sample_count, noise_count, parameters)
                VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb) RETURNING run_id
                """, model_key, start, end, result.status, len(rows), result.noise,
                json.dumps({**asdict(settings), "metric": "euclidean", "algorithm": "sklearn.HDBSCAN/eom"}),
            )
            await conn.executemany(
                "INSERT INTO semantic_topics (run_id, cluster_index, label, member_count) VALUES ($1,$2,$3,$4)",
                [(run_id, topic.index, topic.label, len(topic.members)) for topic in result.topics],
            )
            await conn.executemany(
                """
                INSERT INTO semantic_topic_members
                    (run_id, cluster_index, model_key, event_id, membership_strength, representative_rank)
                VALUES ($1,$2,$3,$4,$5,$6)
                """, [(run_id, topic.index, model_key, *member) for topic in result.topics for member in topic.members],
            )
    CLUSTERS.set(len(result.topics))
    NOISE.set(result.noise)
    LAST_RUN.set_to_current_time()
    logger.info("Topic run %d: %s, samples=%d, topics=%d, noise=%d, fit and persist=%.3fs",
                run_id, result.status, len(rows), len(result.topics), result.noise, perf_counter() - began)
    return run_id


async def main():
    load_dotenv()
    await asyncio.to_thread(serve)
    model = ModelSettings.from_env()
    days = retention_days()
    settings = ClusterSettings.from_env(days)
    interval = setting("TOPIC_INTERVAL_SECONDS", 300, 1, 86400)
    async with asyncpg.create_pool(
        dsn=os.environ["DATABASE_URL"], min_size=1, max_size=2, timeout=5, command_timeout=60,
    ) as pool:
        while True:
            now = datetime.now(UTC)
            # Central retention owns expiration and compact topic history.
            await discover(pool, model.key, settings, now=now)
            await asyncio.sleep(interval)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Topic worker stopped")
