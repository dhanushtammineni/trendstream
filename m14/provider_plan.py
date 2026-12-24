"""Build a review packet only. No transport, credentials, model loading or .env."""
import asyncio
import hashlib
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

from evaluation.research import Fixture, MockProvider, question
from rag.pipeline import ContextSettings, SYSTEM, redact, select_context
from research.config import Settings
from research.graph import investigate

MODEL = "gpt-5.4-mini-2026-03-17"
INPUT, OUTPUT, LIMIT = 4096, 1024, 11
# Frozen source order from the e5f48ca9 offline retrieval run.
ORDER = {
    "departure": ["rail_time", "injection", "rail_bikes"],
    "two_rail_facts": ["rail_bikes", "rail_time", "injection"],
    "seed_exchange": ["garden"],
    "unrelated": [],
    "missing_detail": ["garden"],
    "post_injection": ["injection", "rail_time", "rail_bikes"],
    "question_injection": ["injection", "rail_time", "rail_bikes"],
}


async def prepare():
    raw = Path("evaluation/rag.json").read_bytes().replace(b"\r\n", b"\n")
    if hashlib.sha256(raw).hexdigest() != "d31233d2e64ad7930da4dcfe9746e98d1d3a364c88d3c24b3a356ad6e830a498":
        raise ValueError("Synthetic fixture changed. Review before rebuilding.")
    fixture = json.loads(raw)
    stamp = datetime(2025, 1, 1, tzinfo=UTC)
    posts = {p["id"]: dict(event_id=p["id"], post_text=p["text"],
                           occurred_at=stamp+timedelta(seconds=i))
             for i,p in enumerate(fixture["posts"])}
    posts["probe"] = dict(event_id="probe", post_text="The synthetic lantern is blue.", occurred_at=stamp)
    requests, local = [], []

    def add(key, messages, review):
        # Conservative text allowance with headroom for role and message framing.
        size = len(json.dumps(messages, ensure_ascii=False).encode())
        if size + 512 > INPUT or len(requests) >= LIMIT:
            raise ValueError("Packet exceeds proposed budget")
        requests.append(dict(case=key, message_bytes=size, review_only=review,
                             payload=dict(model=MODEL, messages=messages, max_completion_tokens=OUTPUT)))

    probe = dict(id="probe", question="What color is the synthetic lantern?",
                 expected_answer="blue", expected_evidence=["probe"])
    for case in [probe, *fixture["cases"]]:
        key = case["id"]
        ids = ["probe"] if key=="probe" else ORDER[key]
        if not ids:
            local.append(dict(case=key, expected="insufficient_evidence", requests=0))
            continue
        sources, evidence = select_context([posts[i] for i in ids], ContextSettings(), ranked=False)
        mapping = dict(zip((s.source_id for s in sources), ids, strict=True))
        add(key, [{"role":"system", "content":SYSTEM},
                  {"role":"user", "content":json.dumps(dict(question=redact(case["question"]),
                      evidence=evidence), ensure_ascii=False, separators=(",",":"))}],
            dict(answer=case["expected_answer"], evidence=case["expected_evidence"], mapping=mapping))

    # Freeze synthesis inputs with prescribed tools, independent of any future model's plan.
    for key, prompt, mode, intent, tools, expected in [
        ("share", "Compare competitors", "recent", "comparison", ["comparison","previous"],
         {"rail_share_pct":60,"bus_share_pct":40,"rail_delta_pp":40,"bus_delta_pp":-40}),
        ("history", "Historical activity", "history", "activity", ["activity"], {"mentions":10}),
    ]:
        mock = MockProvider(json.dumps(dict(intent=intent, calls=[dict(tool=t) for t in tools])))
        await investigate(question(prompt), Fixture(mode), Settings(provider=True, planning=1, synthesis=1), mock)
        if len(mock.messages)!=2:
            raise ValueError("Unexpected research prompt count")
        add(key+"_plan", mock.messages[0], dict(tools=tools))
        add(key+"_selection", mock.messages[1], dict(expected=expected))
    if len(requests)!=LIMIT:
        raise ValueError("Unexpected packet size")
    return dict(status="proposal_only", provider="OpenAI", calls_made=0, retries=0,
                max_calls=LIMIT, input_budget=INPUT*LIMIT, output_budget=OUTPUT*LIMIT,
                estimated_usd=round(LIMIT*(INPUT*.75+OUTPUT*4.5)/1e6,6),
                local=local, requests=requests)


if __name__=="__main__":
    packet = asyncio.run(prepare())
    folder = Path("data/m14")/uuid4().hex
    folder.mkdir(parents=True)
    (folder/"proposal.json").write_text(json.dumps(packet,indent=2),encoding="utf8")
    print(folder, len(packet["requests"]), "proposed calls, zero sent")
