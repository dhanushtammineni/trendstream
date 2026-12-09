"""Isolated Kafka and PostgreSQL fixtures for live checks and benchmarks."""
import os
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path
from uuid import uuid4

import asyncpg
from aiokafka import AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic

from processor.ownership import database_address


def event(index, stamp):
    return {
        "kind": "commit", "did": f"did:plc:synthetic{index % 137}",
        "time_us": int(stamp.timestamp() * 1_000_000),
        "commit": {
            "operation": "create", "collection": "app.bsky.feed.post", "rkey": str(index),
            "record": {
                "text": "#Transit Stra\u00dfe #Stra\u00dfe x#ignore #RAIL",
                "tags": ["transit", "STRASSE"], "langs": ["EN", "en", "fr"] if index % 2 else [],
                "facets": [{"features": [{"$type": "app.bsky.richtext.facet#tag", "tag": "Links"}]}],
            },
        },
    }


@asynccontextmanager
async def namespace(prefix, partitions=1):
    name = f"{prefix}_{uuid4().hex}"
    async with AsyncExitStack() as cleanup:
        admin = AIOKafkaAdminClient(bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"])
        cleanup.push_async_callback(admin.close)
        await admin.start()
        await admin.create_topics([NewTopic(name, partitions, 1)])
        cleanup.push_async_callback(admin.delete_topics, [name])
        control = await asyncpg.connect(os.environ["DATABASE_URL"], **database_address())
        cleanup.push_async_callback(control.close)
        await control.execute(f"CREATE SCHEMA {name}")
        cleanup.push_async_callback(control.execute, f"DROP SCHEMA {name} CASCADE")
        conn = await asyncpg.connect(os.environ["DATABASE_URL"], **database_address(),
                                     server_settings={"search_path": name})
        cleanup.push_async_callback(conn.close)
        await conn.execute(Path("sql/init.sql").read_text(encoding="utf-8"))
        producer = AIOKafkaProducer(bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"], linger_ms=10)
        cleanup.push_async_callback(producer.stop)
        await producer.start()
        yield name, conn, producer
