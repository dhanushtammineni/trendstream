"""Opt-in integration against real Kafka and PostgreSQL in test-owned namespaces."""

import asyncio
import os
import unittest
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import httpx
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from dotenv import load_dotenv
from fastapi import FastAPI

from dashboard.rag_api import RAGService, router as rag_router
from dashboard.semantic_api import router as semantic_router
from rag.pipeline import ContextSettings
from semantic.config import ROOT, ModelSettings
from semantic.embedding import Embedder
from semantic.store import search_embeddings
from semantic.topics import ClusterSettings, discover, prune
from semantic.worker import process_records
from test_semantic import raw_post


@unittest.skipUnless(os.getenv("RUN_SEMANTIC_INTEGRATION") == "1", "requires Kafka, pgvector and the CPU model")
class SemanticIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def test_kafka_to_model_to_index_and_persisted_topics(self):
        load_dotenv()
        name = f"semantic_test_{uuid4().hex}"
        bootstrap = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
        dsn = os.environ["DATABASE_URL"]
        control = await asyncpg.connect(dsn)
        self.addAsyncCleanup(control.close)
        self.assertTrue(await control.fetchval("SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname='vector')"))
        await control.execute(f"CREATE SCHEMA {name}")
        self.addAsyncCleanup(control.execute, f"DROP SCHEMA {name} CASCADE")
        pool = await asyncpg.create_pool(dsn, server_settings={"search_path": f"{name},public"}, max_size=2, min_size=1)
        self.addAsyncCleanup(pool.close)
        migration = (ROOT / "sql/migrations/001_semantic.sql").read_text(encoding="utf-8")
        await pool.execute(migration)
        await pool.execute(migration)

        admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap)
        self.addAsyncCleanup(admin.close)
        await admin.start()
        await admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1)])
        self.addAsyncCleanup(admin.delete_topics, [name])
        producer = AIOKafkaProducer(bootstrap_servers=bootstrap)
        self.addAsyncCleanup(producer.stop)
        await producer.start()
        now = datetime.now(UTC)
        rail = "Book a sleeper berth on tonight's overnight rail service to arrive downtown in the morning."
        garden = "Plant tomato seedlings in large balcony containers and water when the soil dries out."
        messages = [raw_post(rail if i < 8 else garden, str(i), now - timedelta(seconds=i + 1)) for i in range(16)]
        for message in messages + [messages[0], raw_post("  ", "empty", now)]:
            await producer.send_and_wait(name, message)

        consumer = AIOKafkaConsumer(
            name, bootstrap_servers=bootstrap, group_id=name, enable_auto_commit=False,
            auto_offset_reset="earliest",
        )
        self.addAsyncCleanup(consumer.stop)
        await consumer.start()
        embedding = Embedder(ModelSettings.from_env())
        cutoff = now - timedelta(days=1)
        partition = TopicPartition(name, 0)

        async def consume_to_end():
            counts = 0
            for _ in range(15):
                records = await consumer.getmany(timeout_ms=1000, max_records=5)
                counts += await process_records(consumer, records, pool, embedding, cutoff)
                if await consumer.committed(partition) == 18:
                    return counts
            self.fail("Kafka offsets did not reach the end of the synthetic topic")

        self.assertEqual(await consume_to_end(), 16)
        consumer.seek(partition, 0)
        # Verify the replay one batch at a time while preserving the committed offset.
        replayed = 0
        for _ in range(15):
            records = await consumer.getmany(timeout_ms=1000, max_records=5)
            if records:
                self.assertEqual(await process_records(consumer, records, pool, embedding, cutoff), 0)
                replayed += sum(map(len, records.values()))
            if replayed == 18:
                break
        self.assertEqual(replayed, 18)
        self.assertEqual(await consumer.committed(partition), 18)
        rows = await pool.fetch("""
            SELECT model_revision, vector_dims(embedding) AS dims, vector_norm(embedding) AS norm
            FROM semantic_embeddings
        """)
        self.assertEqual(len(rows), 16)
        for row in rows:
            self.assertEqual(row["dims"], 384)
            self.assertAlmostEqual(row["norm"], 1, places=5)
            self.assertEqual(row["model_revision"], embedding.settings.revision)

        vector = (await embedding.encode([rail]))[0]
        for exact in (False, True):
            results = await search_embeddings(pool, embedding.settings.key, vector, cutoff, now, 3, exact=exact)
            self.assertEqual(len(results), 3)
            self.assertTrue(all(result["post_text"] == rail and result["similarity"] > 0.99 for result in results))
        self.assertFalse(await search_embeddings(pool, embedding.settings.key, vector, now, now + timedelta(hours=1), 3))
        run = await discover(pool, embedding.settings.key, ClusterSettings(min_cluster_size=4, min_samples=2), now=now)
        topics = await pool.fetch("SELECT label, member_count FROM semantic_topics WHERE run_id = $1", run)
        self.assertEqual(sorted(topic["member_count"] for topic in topics), [8, 8])
        self.assertEqual(await pool.fetchval("SELECT count(*) FROM semantic_topic_members WHERE run_id=$1", run), 16)
        self.assertEqual(await pool.fetchval("""
            SELECT count(*) FROM semantic_topic_members WHERE run_id=$1 AND representative_rank IS NOT NULL
        """, run), 6)
        app = FastAPI()
        app.include_router(semantic_router)
        app.include_router(rag_router)
        app.state.analytics = SimpleNamespace(pool=pool)
        app.state.semantic = SimpleNamespace(
            model=embedding.settings, days=30, embedder=embedding, query_slot=asyncio.Lock(),
        )
        app.state.rag = RAGService(None, context=ContextSettings(), ttl=0)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post("/api/search", json={
                "query": rail, "top_k": 3, "start": cutoff.isoformat(), "end": now.isoformat(),
            })
            self.assertEqual(response.status_code, 200)
            matches = response.json()["matches"]
            self.assertEqual(len(matches), 3)
            self.assertTrue(all(match["post_text"] == rail and match["similarity"] > 0.99 for match in matches))

            response = await client.get("/api/topics")
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json()["run_id"], run)
            listed = response.json()["topics"]
            self.assertEqual([topic["member_count"] for topic in listed], [8, 8])
            self.assertTrue(all(len(topic["representatives"]) == 3 for topic in listed))

            for topic in listed:
                response = await client.post(f"/api/topics/{run}/{topic['cluster_index']}/summary")
                self.assertEqual(response.status_code, 200)
                summary = response.json()
                self.assertEqual(summary["label"], topic["label"])
                self.assertEqual(summary["reason"], "provider_not_configured")

        await prune(pool, cutoff)
        self.assertEqual(await pool.fetchval("SELECT count(*) FROM semantic_embeddings"), 16)
        # The temporary schema owns all rows affected by this expiration check.
        await prune(pool, now + timedelta(seconds=1))
        self.assertEqual(await pool.fetchval("SELECT count(*) FROM semantic_topic_runs"), 0)
        self.assertEqual(await pool.fetchval("SELECT count(*) FROM semantic_embeddings"), 0)
