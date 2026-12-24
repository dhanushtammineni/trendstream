"""Compare the existing synthetic evaluations using only cached weights."""
import asyncio
import json
import os
import sys
from pathlib import Path
from unittest.mock import patch

import numpy as np

from m14.offline import research, retrieval, sentiment
from semantic.embedding import Embedder


def main():
    root = Path("data/m14") / sys.argv[1]
    root.mkdir()
    os.environ.update(HF_HOME=str(Path("data/ml-cache").resolve()),
                      EMBEDDING_CACHE_PATH=str(Path("data/ml-cache/hub").resolve()),
                      HF_HUB_OFFLINE="1", TRANSFORMERS_OFFLINE="1",
                      HF_HUB_DISABLE_TELEMETRY="1")
    original = Embedder.encode
    samples = []

    async def capture(self, *args, **kwargs):
        result = await original(self, *args, **kwargs)
        samples.extend(result)
        return result

    with patch.object(Embedder, "encode", capture):
        scores = asyncio.run(retrieval(root))
    vectors = np.asarray(samples)
    np.save(root / "vectors.npy", vectors)
    summary = dict(retrieval=scores, sentiment=asyncio.run(sentiment(root)),
                   research=asyncio.run(research(root)))
    if len(sys.argv) > 2:
        baseline = Path("data/m14") / sys.argv[2]
        old = np.load(baseline / "vectors.npy")
        assert old.shape == vectors.shape == (157, 384)
        rankings = [json.loads((p / "rankings.json").read_text()) for p in (baseline, root)]
        summary["comparison"] = dict(
            max_abs=float(np.abs(old - vectors).max()),
            min_dot=float((old * vectors).sum(axis=1).min()),
            rankings_changed=sum(a["top"] != b["top"] for a, b in zip(*rankings, strict=True)))
    result = json.dumps(summary, indent=2)
    (root / "compatibility.json").write_text(result)
    print(result)


if __name__ == "__main__":
    main()
