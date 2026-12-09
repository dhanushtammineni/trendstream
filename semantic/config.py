import hashlib
import json
import os
import re
from dataclasses import dataclass
from pathlib import Path

DIMENSION = 384
DEFAULT_MODEL = "sentence-transformers/all-MiniLM-L6-v2"
DEFAULT_REVISION = "1110a243fdf4706b3f48f1d95db1a4f5529b4d41"
ROOT = Path(__file__).resolve().parents[1]


def setting(name: str, default: int, low: int, high: int) -> int:
    value = int(os.getenv(name, str(default)))
    if not low <= value <= high:
        raise ValueError(f"{name} must be between {low} and {high}")
    return value


@dataclass(frozen=True)
class ModelSettings:
    name: str
    revision: str
    max_tokens: int
    batch_size: int
    threads: int
    cache: Path

    @classmethod
    def from_env(cls):
        name = os.getenv("EMBEDDING_MODEL", DEFAULT_MODEL)
        if not re.fullmatch(r"[\w.-]+/[\w.-]+", name):
            raise ValueError("EMBEDDING_MODEL must be a Hugging Face repository ID (owner/model)")
        revision = os.getenv("EMBEDDING_MODEL_REVISION", DEFAULT_REVISION if name == DEFAULT_MODEL else "")
        if not re.fullmatch(r"[0-9a-f]{40}", revision):
            raise ValueError("EMBEDDING_MODEL_REVISION must be an immutable 40-character Hub commit")
        cache = (ROOT / os.getenv("EMBEDDING_CACHE_PATH", "data/ml-cache/hub")).resolve()
        if cache.anchor.casefold() != ROOT.anchor.casefold():
            raise ValueError("EMBEDDING_CACHE_PATH must be on the project drive")
        return cls(
            name, revision, setting("EMBEDDING_MAX_TOKENS", 128, 8, 256),
            setting("EMBEDDING_BATCH_SIZE", 32, 1, 256),
            setting("EMBEDDING_CPU_THREADS", 2, 1, 64), cache,
        )

    @property
    def config(self) -> dict:
        return {"max_tokens": self.max_tokens, "preprocessing": "nfc-whitespace-v1", "normalized": True}

    @property
    def key(self) -> str:
        identity = json.dumps([self.name, self.revision, self.config], sort_keys=True)
        return hashlib.sha256(identity.encode()).hexdigest()


def retention_days() -> int:
    return setting("SEMANTIC_RETENTION_DAYS", 30, 1, 365)
