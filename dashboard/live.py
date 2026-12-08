import asyncio
import logging

import asyncpg
from pydantic import ValidationError
from redis.exceptions import RedisError

from .analytics import Snapshot, read_snapshot

logger = logging.getLogger(__name__)
CHANNEL = "trendstream:analytics:v1:snapshots"
DATABASE_ERRORS = (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError)


class AnalyticsService:
    def __init__(self, pool, redis, windows, ttl, interval, heartbeat):
        self.pool = pool
        self.redis = redis
        self.windows = windows
        self.ttl = ttl
        self.interval = interval
        self.heartbeat = heartbeat
        self.subscribed = False
        self.latest = {}
        self.clients = {window: set() for window in windows}
        self.locks = {window: asyncio.Lock() for window in windows}

    async def snapshot(self, window):
        key = f"trendstream:analytics:v1:{window}"
        async with self.locks[window]:
            try:
                cached = await self.redis.get(key)
                if cached:
                    snapshot = Snapshot.model_validate_json(cached)
                    if snapshot.window_minutes == window:
                        return snapshot
            except RedisError:
                return await read_snapshot(self.pool, window)
            except ValidationError:
                pass
            snapshot = await read_snapshot(self.pool, window)
            try:
                await self.redis.set(key, snapshot.model_dump_json(), ex=self.ttl)
            except RedisError:
                pass
            return snapshot

    def fan_out(self, snapshot):
        window = snapshot.window_minutes
        if window not in self.clients:
            return
        previous = self.latest.get(window)
        if previous and snapshot.updated_at <= previous.updated_at:
            return
        payload = snapshot.model_dump_json()
        self.latest[window] = snapshot
        for queue in self.clients[window]:
            if queue.full():
                queue.get_nowait()
            queue.put_nowait(payload)

    async def publish(self):
        while True:
            for window in self.windows:
                try:
                    snapshot = await self.snapshot(window)
                except DATABASE_ERRORS as exc:
                    logger.warning("Analytics snapshot refresh failed (%s)", type(exc).__name__)
                    continue
                try:
                    receivers = await self.redis.publish(CHANNEL, snapshot.model_dump_json())
                except RedisError:
                    receivers = 0
                if not receivers or not self.subscribed:
                    self.fan_out(snapshot)
            await asyncio.sleep(self.interval)

    async def subscribe(self):
        while True:
            try:
                async with self.redis.pubsub() as subscription:
                    await subscription.subscribe(CHANNEL)
                    while True:
                        message = await subscription.get_message(timeout=2)
                        if message is None:
                            continue
                        if message["type"] == "subscribe":
                            self.subscribed = True
                        if message["type"] != "message":
                            continue
                        try:
                            self.fan_out(Snapshot.model_validate_json(message["data"]))
                        except ValidationError:
                            logger.warning("Invalid analytics Pub/Sub snapshot")
            except RedisError:
                self.subscribed = False
                await asyncio.sleep(2)

    async def events(self, window):
        queue = asyncio.Queue(maxsize=1)
        clients = self.clients[window]
        clients.add(queue)
        try:
            if window in self.latest:
                queue.put_nowait(self.latest[window].model_dump_json())
            yield "retry: 3000\n\n"
            while True:
                try:
                    payload = await asyncio.wait_for(queue.get(), timeout=self.heartbeat)
                except TimeoutError:
                    yield ": heartbeat\n\n"
                else:
                    yield f"event: snapshot\ndata: {payload}\n\n"
        finally:
            clients.remove(queue)
