"""Validated configuration shared by the API, worker, and local commands."""
import re
import unicodedata
from datetime import UTC, datetime, timedelta
from typing import Annotated, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, StringConstraints, field_validator, model_validator

Name = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=120)]
Key = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9-]{0,39}$")]
Phrase = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=80)]


def normalize(text):
    return " ".join(unicodedata.normalize("NFKC", text).casefold().split())


class Input(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Project(Input):
    name: Name

    @field_validator("name")
    @classmethod
    def valid_name(cls, value):
        if any(unicodedata.category(char).startswith("C") for char in value):
            raise ValueError("Names cannot contain control characters")
        return value


class Rule(Input):
    phrase: Phrase
    method: Literal["keyword", "alias"] = "keyword"
    required: list[Phrase] = Field(default_factory=list, max_length=8)
    excluded: list[Phrase] = Field(default_factory=list, max_length=8)

    @model_validator(mode="after")
    def valid_phrases(self):
        for phrase in [self.phrase, *self.required, *self.excluded]:
            value = normalize(phrase)
            if not re.search(r"\w", value) or any(unicodedata.category(char).startswith("C") for char in phrase):
                raise ValueError("Rules require a word character and cannot contain control characters")
        if normalize(self.phrase) in map(normalize, self.required):
            raise ValueError("Required context must differ from the matching phrase")
        return self


class Entity(Project):
    key: Key
    kind: Literal["brand", "product"] = "brand"
    role: Literal["focal", "competitor"] = "competitor"
    parent_key: Key | None = None
    rules: list[Rule] = Field(min_length=1, max_length=16)


class Watchlist(Project):
    entities: list[Entity] = Field(max_length=20)

    @model_validator(mode="after")
    def valid_entities(self):
        entities = {entity.key: entity for entity in self.entities}
        if len(entities) != len(self.entities):
            raise ValueError("Entity keys must be unique")
        for entity in self.entities:
            if entity.parent_key is not None and (
                entity.kind != "product" or entity.parent_key not in entities
                or entities[entity.parent_key].kind != "brand"
            ):
                raise ValueError("A product parent must reference a tracked brand")
        return self


class RevisionUpdate(Watchlist):
    expected_revision: int = Field(gt=0, le=2**63 - 1)


class Period(Input):
    start: AwareDatetime
    end: AwareDatetime

    @model_validator(mode="after")
    def valid_bounds(self):
        self.start = self.start.astimezone(UTC)
        self.end = self.end.astimezone(UTC)
        if not datetime(2000, 1, 1, tzinfo=UTC) <= self.start < self.end <= datetime.now(UTC) + timedelta(seconds=5):
            raise ValueError("Use an ordered historical date range")
        if self.end - self.start > timedelta(days=90):
            raise ValueError("Select a range of at most 90 days")
        return self


class AnalyticsQuery(Period):
    source: Literal["all", "bluesky", "github", "hackernews"] = "all"
    entities: list[Key] = Field(min_length=1, max_length=20)
    revision_id: int | None = Field(default=None, gt=0, le=2**63 - 1)

    @model_validator(mode="after")
    def unique_entities(self):
        if len(set(self.entities)) != len(self.entities):
            raise ValueError("Entity selections must be unique")
        return self
