"""Aggregate only the private rw26b archive. Run as python -B -m portfolio.study."""
import json
import os
import re
from collections import Counter
from datetime import datetime
from pathlib import Path

import duckdb

os.environ["HF_HUB_OFFLINE"] = "1"
from intelligence.sentiment import Classifier, LABELS, preprocess

brands = ["ChatGPT", "Gemini", "Claude", "Copilot", "Perplexity"]
patterns = [r"chat ?gpt", "gemini", "claude", "copilot", "perplexity"]
themes = {
    "Development": r"code|coding|developer[s]?|programming|github|api|python|software|debug",
    "Search": r"search|research|sources?|citations?|google search",
    "Visual media": r"images?|videos?|art|photos?|pictures?",
    "Cost": r"free|paid|pay|price|cost|subscription|premium",
    "Agents": r"agents?|agentic|automation|automate",
}
context = r"ai|llms?|anthropic|openai|gpt|chatbots?|models?|prompts?|sonnet|opus|haiku|google|microsoft|github|code|coding|agents?|agentic|perplexity\.ai"

def match(pattern, body):
    return re.search(r"\b(?:" + pattern + r")\b", body, re.I)

def main():
    start = datetime.fromisoformat(json.loads(Path("m14/results/rw26b/audit.json").read_text())["start"])
    rows = duckdb.sql("""
        select text, languages, ingested_us from 'data/m14/rw26b/raw/**/*.parquet'
        where source='bluesky'
        qualify row_number() over(partition by event_id order by kafka_offset)=1
        order by kafka_offset
    """).fetchall()
    assert len(rows) == 110843
    sample = []
    raw, english = Counter(), Counter()
    for body, langs, timestamp in rows:
        body = re.sub(r"https?://\S+|@\S+", " ", body or "", flags=re.I)
        names = [b for b,p in zip(brands,patterns) if match(p,body)]
        raw.update(names)
        if not names or "en" not in langs:
            continue
        english.update(names)
        if len(names)==1 and names != ["ChatGPT"] and not match(context,body):
            continue
        sample.append((body,names,(timestamp-int(start.timestamp()*1e6))//900000000))
    model = Classifier()
    counts = {b:Counter() for b in brands}
    overall = Counter()
    for body,names,q in sample:
        scores = model([preprocess(body)])[0]
        tone = LABELS[scores.index(max(scores))]
        features = [tone, f"Q{q+1}", "total"] + [k for k,v in themes.items() if match(v,body)]
        overall.update(features)
        for name in names:
            counts[name].update(features)
    print(json.dumps([raw,english,overall,counts],indent=2))

if __name__ == "__main__":
    main()
