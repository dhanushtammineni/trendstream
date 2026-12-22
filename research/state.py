from dataclasses import dataclass, field
from time import monotonic
from typing import TypedDict

from .schemas import Call, Evidence, Execution, Plan, Question, Report, Scope, Status


@dataclass
class Run:
    query: Question
    started: float = field(default_factory=monotonic)
    scope: Scope | None = None
    plan: Plan | None = None
    pending: list[Call] = field(default_factory=list)
    registry: dict[str, Evidence] = field(default_factory=dict)
    results: dict[str, list[str]] = field(default_factory=dict)
    limits: list[str] = field(default_factory=list)
    execution: Execution = field(default_factory=Execution)
    status: Status | None = None
    selected: list[str] = field(default_factory=list)
    report: Report | None = None


class State(TypedDict):
    run: Run
