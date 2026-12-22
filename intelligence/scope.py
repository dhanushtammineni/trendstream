"""HTTP and scheduled jobs set the scope. Trusted legacy commands use local."""
from contextvars import ContextVar
from dataclasses import dataclass


@dataclass(frozen=True)
class Principal:
    uid: int
    space: str
    role: str


principal: ContextVar[Principal | None] = ContextVar("principal", default=None)


def workspace():
    user = principal.get()
    return user.space if user else "local"
