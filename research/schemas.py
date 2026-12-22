from datetime import datetime
from typing import Literal

from pydantic import AwareDatetime, Field, model_validator

from intelligence.config import AnalyticsQuery, Input

Tool = Literal["context", "coverage", "activity", "comparison", "sentiment", "anomalies",
               "semantic", "topics", "previous"]
Status = Literal["complete", "partial", "clarification_required", "insufficient_evidence",
                 "provider_unavailable", "error"]


class Question(AnalyticsQuery):
    question: str = Field(min_length=4, max_length=500, pattern=r"\S")
    project_id: int = Field(gt=0, le=2**63 - 1)
    watchlist_id: int = Field(gt=0, le=2**63 - 1)
    grain: Literal["hour", "day", "month"] = "hour"


class Arguments(Input):
    limit: int = Field(default=5, strict=True, ge=1, le=10)


class Call(Input):
    tool: Tool
    args: Arguments = Field(default_factory=Arguments)


class Plan(Input):
    intent: Literal["comparison", "change", "sentiment", "anomalies", "themes", "report",
                    "activity", "sources", "evidence", "clarify"]
    calls: list[Call] = Field(max_length=9)

    @model_validator(mode="after")
    def distinct(self):
        if len(set(c.tool for c in self.calls)) != len(self.calls):
            raise ValueError("Duplicate tool")
        if not self.calls and self.intent != "clarify":
            raise ValueError("Empty plan")
        return self


class Scope(Input):
    query: Question
    names: dict[str, str]
    previous_start: AwareDatetime
    effective_at: AwareDatetime
    superseded_at: AwareDatetime | None
    recent_from: AwareDatetime
    sealed_before: AwareDatetime | None


class Evidence(Input):
    id: str = ""
    tool: Tool
    kind: Literal["statistic", "historical", "anomaly", "text", "topic", "coverage", "context"]
    metric: str
    start: AwareDatetime
    end: AwareDatetime
    source: Literal["all", "bluesky", "github", "hackernews"]
    entities: list[str]
    revision_id: int
    values: dict[str, str | float | int | bool | None]
    coverage: str = "Observed sample only"
    url: str | None = None
    occurred_at: datetime | None = None


class Result(Input):
    records: list[Evidence] = Field(default_factory=list, max_length=100)
    limits: list[str] = Field(default_factory=list)


class Selection(Input):
    citations: list[str] = Field(min_length=1, max_length=8)


class Finding(Input):
    section: Tool
    statement: str
    citation: str
    interpretation: Literal["observation", "association"] = "observation"


class Execution(Input):
    steps: list[Tool] = Field(default_factory=list)
    failures: list[str] = Field(default_factory=list)
    iterations: int = 0
    plan_attempts: int = 0
    synthesis_attempts: int = 0
    tokens: int | None = None
    elapsed_ms: int = 0


class Report(Input):
    status: Status
    question: str
    scope: Scope | None
    plan: Plan | None
    summary: str
    findings: list[Finding]
    evidence: list[Evidence]
    limitations: list[str]
    conclusion: str
    execution: Execution
