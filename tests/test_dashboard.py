import asyncio
import json
import unittest
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, Mock, patch

from redis.exceptions import ConnectionError

from dashboard.analytics import Minute, Snapshot, detect_spikes
from dashboard.live import CHANNEL, AnalyticsService


def make_snapshot():
    now = datetime.now(UTC)
    return Snapshot(
        window_minutes=15, start=now - timedelta(minutes=15), end=now,
        updated_at=now, total_posts=4, active_users=2,
        hashtags=[], languages=[], volume=[], spikes=[],
    )


class SpikeTests(unittest.TestCase):
    def test_spikes_require_history_relative_growth_and_minimum_count(self):
        start = datetime(2026, 1, 1, tzinfo=UTC)
        counts = [2] * 9 + [12, 4, 5, 7]
        volume = [
            Minute(minute=start + timedelta(minutes=index), count=count)
            for index, count in enumerate(counts)
        ]
        spikes = detect_spikes(volume)
        self.assertEqual([item.count for item in spikes], [7])
        self.assertEqual(spikes[0].baseline, 3.5)


class LiveTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.redis = Mock(get=AsyncMock(), set=AsyncMock(), publish=AsyncMock())
        self.service = AnalyticsService(None, self.redis, (15,), 10, 10, 0.01)

    async def test_source_cache_keys(self):
        self.redis.get.return_value = None
        with patch("dashboard.live.read_snapshot", return_value=make_snapshot()):
            for source in ("bluesky","hackernews","github"):
                await self.service.snapshot(15, source)
        self.assertEqual(len({call.args[0] for call in self.redis.set.await_args_list}), 3)

    async def test_cache_hit_and_fill(self):
        snapshot = make_snapshot()
        self.redis.get.side_effect = [None, snapshot.model_dump_json()]
        with patch("dashboard.live.read_snapshot", return_value=snapshot) as read:
            self.assertEqual(await self.service.snapshot(15), snapshot)
            self.assertEqual(await self.service.snapshot(15), snapshot)
            read.assert_awaited_once_with(None, 15)
        self.redis.set.assert_awaited_once_with(
            "trendstream:analytics:v1:15", snapshot.model_dump_json(), ex=10,
        )

    async def test_redis_outage_falls_back_and_publisher_serves_clients(self):
        snapshot = make_snapshot()
        for method in (self.redis.get, self.redis.set, self.redis.publish):
            method.side_effect = ConnectionError()
        self.service.interval = 60
        first = self.service.events(15)
        second = self.service.events(15)
        await anext(first)
        await anext(second)
        with patch("dashboard.live.read_snapshot", return_value=snapshot) as read:
            publisher = asyncio.create_task(self.service.publish())
            try:
                self.assertEqual(await anext(first), await anext(second))
                read.assert_awaited_once()
                self.redis.publish.assert_awaited_once_with(CHANNEL, snapshot.model_dump_json())
            finally:
                publisher.cancel()
                await asyncio.gather(publisher, return_exceptions=True)
                await first.aclose()
                await second.aclose()
        self.assertFalse(self.service.clients[15])

    async def test_stream_latest_snapshot_overwrites_pending_data_and_heartbeats(self):
        snapshot = make_snapshot()
        self.service.fan_out(snapshot)
        events = self.service.events(15)
        self.assertIn("retry:", await anext(events))
        self.assertIn("event: snapshot", await anext(events))
        for count in (5, 6):
            self.service.fan_out(snapshot.model_copy(update={
                "total_posts": count, "updated_at": snapshot.updated_at + timedelta(seconds=count),
            }))
        self.service.fan_out(snapshot)
        message = await anext(events)
        self.assertEqual(json.loads(message.split("data: ", 1)[1])["total_posts"], 6)
        self.assertEqual(await anext(events), ": heartbeat\n\n")
        await events.aclose()
        self.assertFalse(self.service.clients[15])
        reconnect = self.service.events(15)
        await anext(reconnect)
        self.assertEqual(await anext(reconnect), message)
        await reconnect.aclose()
