"""Offline inference. Only the explicit download command contacts the model hub."""
import asyncio
import hashlib
import math
import os
from pathlib import Path

from prometheus_client import Counter, Histogram

MODEL = "cardiffnlp/twitter-roberta-base-sentiment-latest"
REVISION = "3216a57f2a0d9c45a2e6c20157c20c49fb4bf9c7"
PROFILE = f"{MODEL}@{REVISION}:en128-v1"
LABELS = ("negative", "neutral", "positive")
LATENCY = Histogram("trendstream_sentiment_batch_seconds", "CPU inference wall time")
INPUTS = Counter("trendstream_sentiment_inputs", "Distinct inputs attempted")
OUTCOMES = Counter("trendstream_sentiment_results", "Persisted post outcomes", ["outcome"])


def preprocess(text):
    return " ".join("@user" if word.startswith("@") and len(word) > 1 else
                    "http" if word.startswith(("http://", "https://")) else word
                    for word in text.split())


class Classifier:
    def __init__(self, download=False):
        import torch
        from transformers import AutoTokenizer, AutoModelForSequenceClassification

        torch.set_num_threads(2)
        cache = os.getenv("EMBEDDING_CACHE_PATH", str(Path("data/ml-cache/hub").resolve()))
        args = dict(revision=REVISION, cache_dir=cache, local_files_only=not download)
        self.tokenizer = AutoTokenizer.from_pretrained(MODEL, **args)
        self.model = AutoModelForSequenceClassification.from_pretrained(MODEL, **args).cpu().eval()
        labels = [self.model.config.id2label[i].lower() for i in range(3)]
        if labels != list(LABELS):
            raise ValueError("Unexpected classifier output order")

    def __call__(self, texts):
        import torch
        tokens = self.tokenizer(texts, padding=True, truncation=True, max_length=128, return_tensors="pt")
        with torch.inference_mode():
            return self.model(**tokens).logits.softmax(-1).tolist()


async def classify(posts, classifier, cached):
    results, pending = [], {}
    for p in posts:
        text = preprocess(p["body"])
        status = ("empty" if not text else "unknown_language" if not p["language"] else
                  "unsupported" if p["language"] != "en" else "failed")
        key = None
        if status == "failed":
            key = hashlib.sha256(text.encode()).hexdigest()
            if key not in cached:
                pending[key] = text
        results.append((key, status))
    if pending and classifier is not None:
        INPUTS.inc(len(pending))
        try:
            with LATENCY.time():
                scores = await asyncio.to_thread(classifier, list(pending.values()))
            if len(scores) == len(pending):
                for key, row in zip(pending, scores):
                    if len(row) == 3 and all(0 <= x <= 1 for x in row) and math.isclose(sum(row), 1, abs_tol=1e-5):
                        cached[key] = row
        except Exception:
            # Failed inputs remain explicitly unavailable and retryable.
            pass
    return [(key, "classified", LABELS[row.index(max(row))], row)
            if (row := cached.get(key)) else (key, status, "unavailable", None)
            for key, status in results]


async def process(conn, classifier, size, start=None, end=None):
    posts = await conn.fetch("""
        SELECT p.* FROM bi_posts p LEFT JOIN bi_sentiment s
          ON (s.source,s.event_id,s.profile)=(p.source,p.event_id,$1)
        WHERE p.occurred_at >= greatest((SELECT facts_from FROM bi_state),$2::timestamptz)
          AND p.occurred_at < coalesce($3::timestamptz,now())
          AND (s.status IS NULL OR (s.status='unknown_language' AND p.language IS NOT NULL)
               OR (s.status='failed' AND s.processed_at < now()-interval '5 minutes'))
        ORDER BY p.occurred_at DESC,p.source,p.event_id LIMIT $4
    """, PROFILE, start, end, size)
    if not posts:
        return 0
    hashes = [hashlib.sha256(preprocess(p["body"]).encode()).hexdigest() for p in posts]
    cached = dict(await conn.fetch("""
        SELECT DISTINCT ON (fingerprint) fingerprint,scores FROM bi_sentiment
        WHERE profile=$1 AND fingerprint=ANY($2::text[]) AND status='classified'
    """, PROFILE, hashes))
    results = await classify(posts, classifier, cached)
    # A concurrent retention pass may have removed the post while inference ran.
    await conn.executemany("""
        INSERT INTO bi_sentiment(source,event_id,profile,fingerprint,status,label,scores)
        SELECT source,event_id,$3,$4,$5,$6,$7 FROM bi_posts
        WHERE source=$1 AND event_id=$2 AND occurred_at >= (SELECT facts_from FROM bi_state)
        ON CONFLICT(source,event_id,profile) DO UPDATE SET
            status=excluded.status,label=excluded.label,scores=excluded.scores,processed_at=now()
        WHERE bi_sentiment.status IN ('failed','unknown_language')
    """, [(p["source"], p["event_id"], PROFILE, *result) for p, result in zip(posts, results)])
    for _, status, label, _ in results:
        OUTCOMES.labels(label if status == "classified" else status).inc()
    return len(posts)
