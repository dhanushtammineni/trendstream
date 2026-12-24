"""Prepare a synthetic review packet locally. This module has no live transport."""
import asyncio
import json
from pathlib import Path
from urllib.parse import urlsplit
from uuid import uuid4

from dotenv import dotenv_values

from m14.provider_plan import prepare


def main():
    config = dotenv_values(".env", interpolate=False)
    model = config["RAG_LLM_MODEL"]
    url = urlsplit(config["RAG_LLM_BASE_URL"])
    if model != "gemini-3.8-flash" or (url.scheme, url.hostname) != (
            "https", "generativelanguage.googleapis.com"):
        raise ValueError("Review the configured provider")
    field = config.get("RAG_LLM_TOKEN_FIELD", "max_completion_tokens")
    limit = min(512, int(config.get("RAG_LLM_MAX_TOKENS", 512)))
    if field not in ("max_tokens", "max_completion_tokens") or limit < 1:
        raise ValueError("Review completion cap")
    packet = asyncio.run(prepare())
    del packet["estimated_usd"]
    if len(packet["requests"]) != 11:
        raise ValueError("Review fixture count")
    packet.update(provider="Gemini", output_budget=11*limit, input_budget=45056,
                  max_calls=11, retries=0, paid_calls_allowed=False, authorized_usd=0,
                  approval=False, free_quota_verified=False, research_mode="isolated")
    for item in packet["requests"]:
        messages = item["payload"]["messages"]
        if len(json.dumps(messages, ensure_ascii=False).encode())+512 > 4096:
            raise ValueError("Review input size")
        item["payload"] = {"model": model, "messages": messages, field: limit}
        effort = config.get("RAG_LLM_REASONING_EFFORT")
        if effort in ("none", "minimal", "low", "medium", "high", "xhigh"):
            item["payload"]["reasoning_effort"] = effort
    path = Path("data/m14") / f"gemini-{uuid4().hex}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf8") as out:
        json.dump(packet, out, indent=2)
    print(path, model, field, limit, "11 proposed, zero sent")


if __name__ == "__main__":
    main()
