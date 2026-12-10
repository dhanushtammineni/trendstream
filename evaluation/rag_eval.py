"""Review synthetic retrieval and optionally run explicitly authorized generation."""
import argparse
import asyncio
import json
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path
from time import perf_counter

import httpx
import numpy as np
from dotenv import load_dotenv

from rag.pipeline import ContextSettings, answer, select_context
from rag.provider import OpenAIProvider, ProviderSettings
from semantic.config import ModelSettings
from semantic.embedding import Embedder


async def preflight(provider):
    posts = [dict(event_id="probe", post_text="The synthetic lantern is blue.",
                  occurred_at=datetime(2025, 1, 1, tzinfo=UTC))]
    sources, evidence = select_context(posts, ContextSettings(), ranked=False)
    result = await answer("What color is the synthetic lantern?", sources, evidence, provider)
    if result.status != "answered":
        raise SystemExit(f"Provider preflight failed: {result.reason or result.status}")
    if not any(re.search(r"\bblue\b", claim.text, re.IGNORECASE) for claim in result.claims):
        raise SystemExit("Provider preflight did not return the expected synthetic fact.")
    return {"status": "passed", "generation_ms": result.generation_ms,
            "usage": result.usage.model_dump() if result.usage else None}


async def evaluate(generate, *, preflight_only=False):
    load_dotenv()
    fixture = json.loads(Path(__file__).with_name("rag.json").read_text(encoding="utf-8-sig"))
    posts, cases = fixture["posts"], fixture["cases"]
    settings = ContextSettings.from_env()
    provider_settings = ProviderSettings.from_env() if generate else None
    if generate and provider_settings is None:
        raise SystemExit("Configure RAG_LLM_BASE_URL and RAG_LLM_MODEL to run generation evaluation.")
    async with httpx.AsyncClient(trust_env=False) as client:
        provider = OpenAIProvider(provider_settings, client) if provider_settings else None
        probe = await preflight(provider) if provider else None
        if preflight_only:
            print(json.dumps(probe), flush=True)
            return
        profile = ModelSettings.from_env()
        embedder = Embedder(profile)
        stamp = datetime(2025, 1, 1, tzinfo=UTC)
        corpus = np.asarray(await embedder.encode([post["text"] for post in posts]))
        timestamp_ids = {stamp + timedelta(seconds=i): post["id"] for i, post in enumerate(posts)}
        output = []
        for case in cases:
            started = perf_counter()
            query = np.asarray((await embedder.encode([case["question"]]))[0])
            scores = corpus @ query
            candidates = [
                dict(event_id=posts[i]["id"], post_text=posts[i]["text"], similarity=float(scores[i]),
                     occurred_at=stamp + timedelta(seconds=int(i)))
                for i in np.argsort(-scores, kind="stable")[:settings.top_k]
            ]
            sources, evidence = select_context(candidates, settings)
            source_ids = {item.source_id: timestamp_ids[item.occurred_at] for item in sources}
            expected = set(case["expected_evidence"])
            row = dict(
                case=case["id"], kind=case["kind"], expected_answer=case["expected_answer"],
                top_k=[{"id": item["event_id"], "similarity": item["similarity"]} for item in candidates],
                selected=source_ids, retrieval_ms=round((perf_counter() - started) * 1000, 2),
                recall_at_k=len(expected.intersection(item["event_id"] for item in candidates)) / len(expected)
                if expected else None,
                context_evidence_coverage=len(expected.intersection(source_ids.values())) / len(expected)
                if expected else None,
            )
            if provider:
                result = await answer(case["question"], sources, evidence, provider)
                cited = {source_id for claim in result.claims for source_id in claim.source_ids}
                row.update(
                    end_to_end_ms=round((perf_counter() - started) * 1000, 2),
                    result=result.model_dump(mode="json", exclude={"total_ms"}),
                    returned_citations_valid=cited <= source_ids.keys() if cited else None,
                    cited_evidence_coverage=len(expected.intersection(source_ids[key] for key in cited)) / len(expected)
                    if expected and result.status in {"answered", "insufficient_evidence"} else None,
                    abstained=result.status == "insufficient_evidence"
                    if result.status in {"answered", "insufficient_evidence"} else None,
                )
            output.append(row)
    print(json.dumps(dict(mode="real_provider" if generate else "retrieval_only", model=profile.name,
                          revision=profile.revision, preflight=probe, rows=output), indent=2), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--allow-provider-calls", action="store_true",
                        help="Send synthetic evaluation prompts to the configured provider, which may charge.")
    parser.add_argument("--preflight-only", action="store_true", help="Run only the synthetic compatibility probe.")
    args = parser.parse_args()
    if args.preflight_only and not args.allow_provider_calls:
        parser.error("--preflight-only requires --allow-provider-calls")
    asyncio.run(evaluate(args.allow_provider_calls, preflight_only=args.preflight_only))
