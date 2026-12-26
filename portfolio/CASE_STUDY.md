# Which AI assistant conversations warrant follow-up?

**Decision for a product research team** — Start with coding workflows and investigate the target of negative comments before opening a product issue. The sample is too small to rank product satisfaction or estimate market share.

## One hour on Bluesky

The [evaluation](../m14/REAL_WORLD.md) ran on 26 December 2026 from 04:33:42.266366 to 05:33:42.319403 UTC. The private rw26b Parquet archive retained 110,844 Bluesky deliveries. Keeping the lowest Kafka offset per event ID in its single partition left 110,843 unique posts. Hacker News, GitHub and the pilot are excluded.

Each post counts once per named brand. The first two columns show sensitivity to filtering. Percentages divide the selected counts by **44 brand–post pairs across 41 posts**. Time bins are consecutive 15-minute intervals from intake start, using ingestion time. Tone is positive / neutral / negative.

| Assistant | Name only | English | Selected | Share | Four time bins | Tone |
|---|---:|---:|---:|---:|---|---|
| Claude | 61 | 36 | 21 | 47.7% | 4 / 4 / 6 / 7 | 6 / 15 / 0 |
| ChatGPT | 35 | 15 | 15 | 34.1% | 2 / 2 / 7 / 4 | 0 / 10 / 5 |
| Gemini | 19 | 9 | 4 | 9.1% | 0 / 2 / 1 / 1 | 0 / 3 / 1 |
| Perplexity | 4 | 3 | 3 | 6.8% | 0 / 0 / 3 / 0 | 0 / 3 / 0 |
| Copilot | 6 | 3 | 1 | 2.3% | 1 / 0 / 0 / 0 | 0 / 1 / 0 |

**Distinct posts** rose from 7 and 7 to 16, then fell to 11. ChatGPT rose by five in the third interval, which also contained all three Perplexity matches. Co-mentions prevent additive attribution of that increase. Repeat across weekdays and time zones, normalize by total English traffic and check author concentration before treating the peak as sustained interest.

**Themes** overlap. Development appeared in 10 posts, visual media in 4, search in 3, cost in 3 and agents in 2. All 10 development hits included Claude. Two of three Perplexity matches contained cost terms. Test coding tasks in developer interviews and gather more examples before drawing pricing conclusions. Terms such as “free” can have unrelated meanings.

**Tone** was neutral for 29 of 41 posts (70.7%), with six positive and six negative (14.6% each, rounded). Five negative posts included ChatGPT. Review those privately with two annotators for actual target, sarcasm and disagreement before prioritizing issues. A neutral label does not imply indifference.

## Reproduction and limits

Run `.venv\Scripts\python.exe -B portfolio/build_snapshot.py` to verify the recorded aggregate and hashes, then `.venv\Scripts\python.exe -B -m portfolio.study` from the repository root with DuckDB, the retained archive and cached model. Set EMBEDDING_CACHE_PATH to the local hub directory containing the pinned snapshot if needed. The [script](study.py) emits only aggregate counters, with missing keys equal to zero. The dashboard comparison is a static transcription. The raw archive is excluded from the repository.

- Strip HTTP(S) links and @ tokens, then match whole names case-insensitively, accepting Chat GPT. Require an exact en entry in the language array. Multi-language posts can qualify. Missing tags, other spellings and link-only references are lost.
- Keep ChatGPT, multiple selected names or a context cue from the published regex. The rule favors ChatGPT and can favor coding posts because code and coding are cues. Google or a model name alone may be ambiguous. Audit false positives and rejected matches before comparing brands.
- Theme dictionaries count presence per post. They are exploratory and neither exhaustive nor independently validated. One subscription, repeat authors, copy-like posts and short bursts can skew counts. Event deduplication does not remove these biases.
- The [CardiffNLP model](https://huggingface.co/cardiffnlp/twitter-roberta-base-sentiment-latest) uses the [project revision](../intelligence/sentiment.py), CPU inference, a 128-token cap and highest-scoring class on cleaned text. Every brand in a post inherits the same label. This offline analysis differs from production watchlist attribution. No independent labels or real-world accuracy estimate exist for these 41 posts.
