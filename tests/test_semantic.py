import asyncio
import json
import unittest
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from semantic.benchmark import score
from semantic.config import DEFAULT_MODEL, DEFAULT_REVISION, ROOT, ModelSettings
from semantic.embedding import Embedder, preprocess
from semantic.topics import ClusterSettings, cluster_posts
from semantic.worker import decode_post, process_records


def raw_post(text, key="a", now=None):
    now = now or datetime.now(UTC)
    return json.dumps({
        "did": "did:plc:trendstreamtest",
        "time_us": int(now.timestamp() * 1_000_000),
        "commit": {
            "collection": "app.bsky.feed.post", "operation": "create", "rkey": key,
            "record": {"text": text},
        },
    }).encode()


class PreprocessingTests(unittest.TestCase):
    def test_preserves_meaningful_content_and_normalizes_whitespace(self):
        self.assertEqual(preprocess(" cafe\u0301 \u0000\n #Rail  🙂 "), "café #Rail 🙂")
        self.assertIsNone(decode_post(raw_post(" \n\t\0 ")))
        post = decode_post(raw_post("Night trains"))
        self.assertEqual(post.event_id, "did:plc:trendstreamtest:app.bsky.feed.post:a")
        self.assertEqual(post.text, "Night trains")
        self.assertEqual(post.occurred_at.tzinfo, UTC)

    def test_ranking_scores_first_relevant_and_misses(self):
        rankings = [["wrong", "right"], ["other"]]
        labels = [{"right"}, {"missing"}]
        self.assertEqual(score(rankings, labels, 2), {"hit_at_k": 0.5, "mrr_at_k": 0.25})
        self.assertEqual(score(rankings, labels, 1), {"hit_at_k": 0, "mrr_at_k": 0})


class EmbeddingTests(unittest.IsolatedAsyncioTestCase):
    async def test_one_model_load_and_384_dimensions_for_batch(self):
        settings = ModelSettings(DEFAULT_MODEL, DEFAULT_REVISION, 128, 8, 2, ROOT / "data/ml-cache/hub")
        embedder = Embedder(settings)
        model = Mock()
        model.encode.side_effect = lambda texts, **_: SimpleNamespace(shape=(len(texts), 384))
        with patch.object(embedder, "_load", return_value=model) as load:
            first, second = await asyncio.gather(embedder.encode(["a", "b"]), embedder.encode(["c"]))
            self.assertEqual((first.shape, second.shape), ((2, 384), (1, 384)))
            self.assertEqual(await embedder.encode([]), [])
            load.assert_called_once_with()
            model.encode.return_value = SimpleNamespace(shape=(1, 3))
            model.encode.side_effect = None
            with self.assertRaisesRegex(ValueError, "Unexpected embedding shape"):
                await embedder.encode(["d"])

    async def test_deduplication_and_commit_follow_persistence(self):
        consumer = Mock(commit=AsyncMock())
        embedder = Mock(encode=AsyncMock(return_value=[[1.0] * 384]))
        records = {"partition": [SimpleNamespace(offset=index, value=value) for index, value in enumerate(
            (raw_post("first"), raw_post("duplicate"), raw_post(""), b"{", raw_post("old", now=datetime(2020, 1, 1, tzinfo=UTC)))
        )]}
        cutoff = datetime.now(UTC) - timedelta(days=1)

        async def verify_order(*_):
            consumer.commit.assert_not_awaited()

        with patch("semantic.worker.missing_posts", side_effect=lambda _, __, posts: posts) as lookup, \
                patch("semantic.worker.persist_embeddings", side_effect=verify_order) as persist:
            self.assertEqual(await process_records(consumer, records, None, embedder, cutoff), 1)
            self.assertEqual(len(lookup.call_args.args[-1]), 1)
            persist.assert_awaited_once()
            embedder.encode.assert_awaited_once_with(["first"])
            consumer.commit.assert_awaited_once_with({"partition": 5})

    async def test_database_failure_leaves_offsets_uncommitted(self):
        consumer = Mock(commit=AsyncMock())
        embedder = Mock(encode=AsyncMock(return_value=[[1.0] * 384]))
        records = {"partition": [SimpleNamespace(offset=2, value=raw_post("hello"))]}
        cutoff = datetime.now(UTC) - timedelta(days=1)
        with patch("semantic.worker.missing_posts", side_effect=lambda _, __, posts: posts), \
                patch("semantic.worker.persist_embeddings", side_effect=RuntimeError("write failed")):
            with self.assertRaisesRegex(RuntimeError, "write failed"):
                await process_records(consumer, records, None, embedder, cutoff)
        consumer.commit.assert_not_awaited()


class ClusteringTests(unittest.TestCase):
    def test_empty_insufficient_clustered_and_noise_states(self):
        rows = [
            {
                "event_id": str(i), "post_text": text,
                "embedding": json.dumps([float(axis == j) for j in range(384)]),
            }
            for i, (axis, text) in enumerate(
                [(0, "night train sleeper berth")] * 5 + [(1, "tomato garden soil")] * 5
                + [(2, "mobile browser tabs")]
            )
        ]
        settings = ClusterSettings(min_cluster_size=4, min_samples=2)
        self.assertEqual(cluster_posts([], settings).status, "empty")
        self.assertEqual(cluster_posts(rows[:2], settings).status, "insufficient_samples")
        result = cluster_posts(rows, settings)
        self.assertEqual(result.status, "complete")
        self.assertEqual(result.noise, 1)
        self.assertEqual(sorted(len(topic.members) for topic in result.topics), [5, 5])
        self.assertTrue(any("train" in topic.label for topic in result.topics))
        for topic in result.topics:
            self.assertEqual([rank for _, _, rank in topic.members if rank], [1, 2, 3])
