from __future__ import annotations

import json
import math
import os
import re
from collections import defaultdict, deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import AsyncIterator, Protocol
from uuid import UUID, uuid4

from aiokafka import AIOKafkaProducer
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field, NonNegativeInt, field_validator

HASHTAG_PATTERN = re.compile(r"#([\w]+)")


class SocialEvent(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    platform: str = Field(min_length=1, max_length=50)
    author_id: str = Field(min_length=1, max_length=200)
    text: str = Field(min_length=1, max_length=5000)
    occurred_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    engagement_count: NonNegativeInt = 0

    @field_validator("platform", "author_id")
    @classmethod
    def strip_identifiers(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("must not be blank")
        return value

    @property
    def hashtags(self) -> set[str]:
        return {match.casefold() for match in HASHTAG_PATTERN.findall(self.text)}


class EventPublisher(Protocol):
    async def publish(self, event: SocialEvent) -> None: ...

    async def close(self) -> None: ...


class KafkaEventPublisher:
    def __init__(self, bootstrap_servers: str, topic: str) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self._producer: AIOKafkaProducer | None = None

    async def publish(self, event: SocialEvent) -> None:
        if self._producer is None:
            producer = AIOKafkaProducer(
                bootstrap_servers=self.bootstrap_servers,
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
            )
            await producer.start()
            self._producer = producer

        await self._producer.send_and_wait(
            self.topic,
            event.model_dump(mode="json"),
            key=str(event.id).encode("utf-8"),
        )

    async def close(self) -> None:
        if self._producer is not None:
            await self._producer.stop()
            self._producer = None


class Trend(BaseModel):
    hashtag: str
    mentions: int
    engagement: int
    score: float


class TrendAnalyzer:
    def __init__(self, window_seconds: int = 3600, max_events: int = 10_000) -> None:
        self.window_seconds = window_seconds
        self.events: deque[SocialEvent] = deque(maxlen=max_events)

    def add(self, event: SocialEvent) -> None:
        self.events.append(event)

    def trending(self, limit: int) -> list[Trend]:
        now = datetime.now(timezone.utc)
        window_start = now.timestamp() - self.window_seconds
        totals: dict[str, list[int | float]] = defaultdict(lambda: [0, 0, 0.0])

        for event in self.events:
            occurred_at = event.occurred_at
            if occurred_at.tzinfo is None:
                occurred_at = occurred_at.replace(tzinfo=timezone.utc)
            timestamp = occurred_at.timestamp()
            if timestamp < window_start:
                continue

            age = max(0.0, now.timestamp() - timestamp)
            freshness = max(0.0, 1.0 - age / self.window_seconds)
            for hashtag in event.hashtags:
                totals[hashtag][0] += 1
                totals[hashtag][1] += event.engagement_count
                totals[hashtag][2] += freshness

        trends = [
            Trend(
                hashtag=hashtag,
                mentions=int(values[0]),
                engagement=int(values[1]),
                score=round(
                    values[0] * (1 + math.log1p(values[1])) * (0.5 + values[2] / (2 * values[0])),
                    4,
                ),
            )
            for hashtag, values in totals.items()
        ]
        return sorted(trends, key=lambda trend: (-trend.score, trend.hashtag))[:limit]


def create_app(publisher: EventPublisher | None = None) -> FastAPI:
    event_publisher = publisher if publisher is not None else KafkaEventPublisher(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        topic=os.getenv("KAFKA_TOPIC", "social-events"),
    )
    analyzer = TrendAnalyzer()

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        try:
            yield
        finally:
            await event_publisher.close()

    app = FastAPI(title="Trendstream", version="0.1.0", lifespan=lifespan)
    app.state.publisher = event_publisher
    app.state.analyzer = analyzer

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.post("/events", status_code=202)
    async def ingest_event(event: SocialEvent) -> dict[str, str]:
        try:
            await event_publisher.publish(event)
        except Exception as exc:
            raise HTTPException(status_code=503, detail="Event broker unavailable") from exc

        analyzer.add(event)
        return {"status": "accepted", "event_id": str(event.id)}

    @app.get("/trends", response_model=list[Trend])
    async def get_trends(
        limit: int = Query(default=10, ge=1, le=100),
    ) -> list[Trend]:
        return analyzer.trending(limit)

    return app


app = create_app()
