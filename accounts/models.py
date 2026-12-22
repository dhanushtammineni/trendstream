from datetime import UTC, datetime, time, timedelta
from typing import Annotated, Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import Field, field_validator, model_validator

from intelligence.config import Input, Key

ID = Annotated[int, Field(gt=0, le=2**63-1)]
Source = Literal["all","bluesky","github","hackernews"]


class Zoned(Input):
    timezone: str = Field(default="UTC",min_length=1,max_length=80)

    @field_validator("timezone")
    @classmethod
    def valid_timezone(cls, value):
        try:
            ZoneInfo(value)
        except (ValueError, ZoneInfoNotFoundError):
            raise ValueError("Unknown timezone") from None
        return value


class Preferences(Zoned):
    space: str = Field(min_length=1,max_length=64)
    project_id: ID | None = None
    watchlist_id: ID | None = None
    hours: int = Field(24,ge=1,le=2160)
    source: Source = "all"
    notifications: bool = True


class Target(Input):
    project_id: ID
    watchlist_id: ID
    revision_id: ID
    entities: list[Key] = Field(min_length=1,max_length=20)
    source: Source = "all"
    enabled: bool = True

    @field_validator("entities")
    @classmethod
    def unique(cls,value):
        if len(set(value)) != len(value):
            raise ValueError("Duplicate entity")
        return value


class Alert(Target):
    metric: Literal["volume","growth","negative","deterioration","mention_change","share_change","anomaly"]
    operator: Literal["gt","lt"] = "gt"
    threshold: float = Field(0,ge=-1e9,le=1e9,allow_inf_nan=False)
    hours: int = Field(1,ge=1,le=168)
    minimum: int = Field(5,ge=0,le=10000000)
    coverage: float = Field(0.8,gt=0,le=1)
    cooldown: int = Field(60,ge=0,le=43200)

    @model_validator(mode="after")
    def check(self):
        if self.metric=="share_change" and len(self.entities)<2:
            raise ValueError("Choose the subject followed by comparators")
        if self.metric=="anomaly" and self.source=="bluesky":
            raise ValueError("No Bluesky-only anomaly baseline")
        return self


class Schedule(Target,Zoned):
    cadence: Literal["daily","weekly"]
    clock: str = Field(pattern=r"^([01][0-9]|2[0-3]):[0-5][0-9]$")
    weekday: int = Field(0,ge=0,le=6)


def next_time(config, after):
    zone = ZoneInfo(config.timezone)
    day = after.astimezone(zone).date()
    for delta in range(15):
        date = day + timedelta(days=delta)
        if config.cadence == "weekly" and date.weekday()!=config.weekday:
            continue
        wall = datetime.combine(date,time.fromisoformat(config.clock),zone)
        instant = wall.astimezone(UTC)
        # First fold only. Nonexistent wall times round-trip to a different time.
        if instant>after and instant.astimezone(zone).time()==wall.time():
            return instant
    raise ValueError("No valid schedule time")
