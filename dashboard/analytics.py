from datetime import UTC, datetime, timedelta
from statistics import mean

from pydantic import BaseModel


class AnalyticsWindow(BaseModel):
    window_minutes: int
    start: datetime
    end: datetime
    updated_at: datetime


class Count(AnalyticsWindow):
    count: int


class Category(BaseModel):
    name: str
    count: int


class Categories(AnalyticsWindow):
    items: list[Category]


class Minute(BaseModel):
    minute: datetime
    count: int


class Volume(AnalyticsWindow):
    items: list[Minute]


class Spike(Minute):
    baseline: float


class Spikes(AnalyticsWindow):
    items: list[Spike]


class Snapshot(AnalyticsWindow):
    total_posts: int
    active_users: int
    hashtags: list[Category]
    languages: list[Category]
    volume: list[Minute]
    spikes: list[Spike]


def detect_spikes(volume: list[Minute]) -> list[Spike]:
    spikes = []
    for index in range(10, len(volume)):
        point = volume[index]
        baseline = mean(item.count for item in volume[index - 10:index])
        if point.count >= max(5, 2 * baseline):
            spikes.append(Spike(minute=point.minute, count=point.count, baseline=baseline))
    return spikes


async def read_snapshot(pool, window_minutes: int) -> Snapshot:
    now = datetime.now(UTC)
    current_minute = now.replace(second=0, microsecond=0)
    end = current_minute + timedelta(minutes=1)
    start = end - timedelta(minutes=window_minutes)
    async with pool.acquire(timeout=5) as conn:
        async with conn.transaction(isolation="repeatable_read", readonly=True):
            posts = await conn.fetch(
                """
                SELECT window_start, post_count FROM post_counts
                WHERE window_start >= $1 AND window_start < $2
                """, start, end,
            )
            active_users = await conn.fetchval(
                """
                SELECT count(DISTINCT did) FROM active_users
                WHERE window_start >= $1 AND window_start < $2
                """, start, end,
            )
            hashtags = await conn.fetch(
                """
                SELECT hashtag AS name, sum(post_count) AS count FROM hashtag_counts
                WHERE window_start >= $1 AND window_start < $2
                GROUP BY hashtag ORDER BY count DESC, name LIMIT 10
                """, start, end,
            )
            languages = await conn.fetch(
                """
                SELECT language AS name, sum(post_count) AS count FROM language_counts
                WHERE window_start >= $1 AND window_start < $2
                GROUP BY language ORDER BY count DESC, name
                """, start, end,
            )
    counts = {row["window_start"]: row["post_count"] for row in posts}
    volume = [
        Minute(minute=minute, count=counts.get(minute, 0))
        for minute in (start + timedelta(minutes=index) for index in range(window_minutes))
    ]
    return Snapshot(
        window_minutes=window_minutes,
        start=start,
        end=end,
        updated_at=now,
        total_posts=sum(counts.values()),
        active_users=active_users,
        hashtags=[Category(**row) for row in hashtags],
        languages=[Category(**row) for row in languages],
        volume=volume,
        spikes=detect_spikes(volume[:-1]),
    )
