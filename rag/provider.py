"""Bounded asynchronous Chat Completions client."""
import asyncio
import math
import os
from dataclasses import dataclass, field
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from time import perf_counter
from typing import Protocol

import httpx
from pydantic import BaseModel, Field, ValidationError


def setting(name, default, minimum, maximum, convert=int):
    value = convert(os.getenv(name, str(default)))
    if not minimum <= value <= maximum:
        raise ValueError(f"{name} must be between {minimum} and {maximum}")
    return value


@dataclass(frozen=True)
class ProviderSettings:
    url: str
    model: str
    key: str = field(default="", repr=False)
    timeout: float = 20
    attempts: int = 2
    max_tokens: int = 512
    token_field: str = "max_completion_tokens"
    reasoning_effort: str = ""

    @classmethod
    def from_env(cls):
        url = os.getenv("RAG_LLM_BASE_URL", "").strip().rstrip("/")
        model = os.getenv("RAG_LLM_MODEL", "").strip()
        if not url or not model:
            return None
        parsed = httpx.URL(url)
        local = parsed.host in {"localhost", "127.0.0.1", "::1"}
        if (not parsed.host or parsed.userinfo or parsed.query or parsed.fragment
                or not (parsed.scheme == "https" or local and parsed.scheme == "http")):
            raise ValueError("Use an HTTPS LLM base URL or a local loopback HTTP URL")
        token_field = os.getenv("RAG_LLM_TOKEN_FIELD", "max_completion_tokens")
        if token_field not in {"max_completion_tokens", "max_tokens"}:
            raise ValueError("Invalid RAG_LLM_TOKEN_FIELD")
        reasoning_effort = os.getenv("RAG_LLM_REASONING_EFFORT", "").strip()
        if reasoning_effort not in {"", "none", "minimal", "low", "medium", "high", "xhigh"}:
            raise ValueError("Invalid RAG_LLM_REASONING_EFFORT")
        return cls(url, model, os.getenv("RAG_LLM_API_KEY", "").strip(),
                   setting("RAG_LLM_TIMEOUT_SECONDS", 20, 0.1, 120, float),
                   setting("RAG_LLM_ATTEMPTS", 2, 1, 4),
                   setting("RAG_LLM_MAX_TOKENS", 512, 64, 4096), token_field, reasoning_effort)


class Usage(BaseModel):
    prompt_tokens: int | None = Field(default=None, ge=0)
    completion_tokens: int | None = Field(default=None, ge=0)
    total_tokens: int | None = Field(default=None, ge=0)


@dataclass(frozen=True)
class Completion:
    content: str
    usage: Usage | None
    latency_ms: float


class Provider(Protocol):
    model: str

    async def generate(self, messages: list[dict[str, str]]) -> Completion: ...


class ProviderError(Exception):
    def __init__(self, reason, latency_ms):
        super().__init__(reason)
        self.latency_ms = latency_ms


def retry_delay(value, fallback):
    if value:
        try:
            seconds = float(value)
        except ValueError:
            try:
                seconds = (parsedate_to_datetime(value).astimezone(UTC) - datetime.now(UTC)).total_seconds()
            except (TypeError, ValueError, OverflowError):
                return fallback
        if math.isfinite(seconds):
            return max(seconds, 0)
    return fallback


class OpenAIProvider:
    def __init__(self, settings: ProviderSettings, client: httpx.AsyncClient):
        self.settings = settings
        self.model = settings.model
        self.client = client
        self.slots = asyncio.Semaphore(4)

    async def generate(self, messages):
        cfg = self.settings
        start = perf_counter()
        try:
            async with asyncio.timeout(cfg.timeout):
                async with self.slots:
                    return await self._request(messages, start)
        except TimeoutError as exc:
            raise ProviderError("provider_timeout", (perf_counter() - start) * 1000) from exc

    async def _request(self, messages, start):
        cfg = self.settings
        headers = {"Authorization": f"Bearer {cfg.key}"} if cfg.key else {}
        payload = {"model": cfg.model, "messages": messages, cfg.token_field: cfg.max_tokens}
        if cfg.reasoning_effort:
            payload["reasoning_effort"] = cfg.reasoning_effort
        for attempt in range(cfg.attempts):
            delay = 0.25 * 2**attempt
            try:
                response = await self.client.post(
                    f"{cfg.url}/chat/completions", headers=headers, json=payload, timeout=cfg.timeout,
                )
            except httpx.TimeoutException:
                reason = "provider_timeout"
            except httpx.RequestError:
                reason = "provider_connection_error"
            else:
                code = response.status_code
                if response.is_success:
                    try:
                        data = response.json()
                        choice = data["choices"][0]
                        content = choice["message"]["content"]
                        if (choice.get("finish_reason") in {"length", "content_filter", "tool_calls", "function_call"}
                                or not isinstance(content, str) or len(content) > 32768):
                            raise ValueError("Invalid content")
                    except (ValueError, TypeError, IndexError, KeyError):
                        raise ProviderError("provider_invalid_response", (perf_counter() - start) * 1000) from None
                    try:
                        usage = Usage.model_validate(data["usage"]) if data.get("usage") else None
                    except ValidationError:
                        usage = None
                    return Completion(content, usage, (perf_counter() - start) * 1000)
                reason = "provider_rate_limited" if code == 429 else "provider_http_error"
                if code not in {408, 429, 500, 502, 503, 504}:
                    break
                delay = retry_delay(response.headers.get("Retry-After"), delay)
            if attempt == cfg.attempts - 1 or delay >= cfg.timeout - (perf_counter() - start):
                break
            await asyncio.sleep(delay)
        raise ProviderError(reason, (perf_counter() - start) * 1000)
