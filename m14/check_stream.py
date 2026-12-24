"""Offline instrumentation check with synthetic acknowledgements and visibility."""
import asyncio
import json
import sys
import unittest
from datetime import UTC,datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock,Mock,patch
from uuid import uuid4


class Harness(unittest.IsolatedAsyncioTestCase):
    async def test_boundaries(self):
        with patch.dict(sys.modules,psutil=Mock()):
            from spark_streaming import benchmark as bench
        for engine in ("python","spark"):
            root = Path("data/m14")/uuid4().hex
            root.mkdir(parents=True)
            if engine=="spark":
                cp = root/"checkpoint"
                (cp/"commits").mkdir(parents=True)
                (cp/"offsets").mkdir()
                (cp/"commits/0").touch()
                (cp/"offsets/0").write_text('v1\n{}\n{"test":{"0":2,"1":1}}')
            seen = set()
            async def send(topic,data,partition):
                event = json.loads(data)
                seen.add(event["did"]+":app.bsky.feed.post:"+event["commit"]["rkey"])
                return asyncio.sleep(0)

            async def query(sql,pending):
                return len(seen),seen.intersection(pending)

            db = SimpleNamespace(fetchrow=query,fetchval=AsyncMock(side_effect=[100,123]))
            admin = AsyncMock()
            admin.list_consumer_group_offsets.return_value = {0:SimpleNamespace(offset=3)}
            with patch.object(bench,"verify_reference",AsyncMock()),patch.object(bench,"sample_process",return_value=123):
                result = await bench.measure(SimpleNamespace(pid=1,returncode=None),root/"test.log",db,
                    SimpleNamespace(send=send),"test",engine,10,2,datetime.now(UTC),0,admin)
            self.assertEqual(result["latency_sample_count"],2)
            self.assertEqual(result["postgres_growth_bytes"],23)
            self.assertEqual(result["last_sampled_progress_lag"],0)
            self.assertLessEqual(result["durable_events_per_sec"],10)
            self.assertEqual(result["final_sink_backlog"],0)
            with self.assertRaises(AssertionError):
                await bench.verify_reference(SimpleNamespace(fetchval=AsyncMock(return_value=1)),2,datetime.now(UTC))


if __name__=="__main__":
    unittest.main()
