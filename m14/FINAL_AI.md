# M14 final AI evaluation · v1.1 · 26 December 2026

**Human validation pending.** Current real-world quality scores remain unmeasured. This review reused [rw26b](REAL_WORLD.md) and verified all 13 entries in the [original checksum manifest](results/rw26b.sha256). No new ingestion, inference benchmark, embedding generation or model download was needed.

## Quality and performance

| Metric | Historical synthetic reference | Public data |
|---|---:|---|
| Sentiment accuracy | 88% | Pending independent labels |
| Sentiment macro F1 | 0.87925 | Pending independent labels |
| Per-class precision, recall and confusion matrix | Separate fixture | Pending independent labels |
| Hit@5 | 98.91% (91/92) | Pending relevance review |
| Recall@10 | 100% | Pending relevance review |
| MRR | 0.94746 | Pending review and sufficient ranking depth |
| Authenticated search p95, one client | Different retrieval path | **33.07 ms** |

The [historical evaluation](REPORT.md) used 150 synthetic sentiment cases and 92 answerable synthetic retrieval queries with provisional machine-authored judgments. The new corpus and query mix differ substantially. The scoring tool computes descriptive differences only after validation. No improvement, regression or synthetic-to-real transfer has been established.

- [Sentiment](results/rw26b/sentiment.json) used the cached CardiffNLP model on 200 randomly sampled English-tagged Bluesky examples of at least 30 characters. CPU inference took 15.918 seconds, excluding model load. Confidence in sarcasm, mixed opinions and technical terms is unmeasured. A literally positive phrase can express frustration, a post may praise one feature while criticizing another, and words such as crash or kill can be technical descriptions. The 128-token cutoff can hide a later qualification. These are anticipated limitations, not measured errors. The sample does not support a claim about GitHub or Hacker News sentiment.
- [Retrieval](results/rw26b/semantic.json) used 200 Bluesky, 200 Hacker News and 10 GitHub documents with 50 [queries](queries.txt). The recorded one-client p50/p95/p99 were 20.058/33.066/43.721 ms after indexing, using authenticated in-process ASGI with PostgreSQL. The 50-request sample is small. No new latency run was performed.
- The original context selector retained 62 candidates across 24 queries and selected none for 26. Empty context is not a judgment that the corpus lacked an answer. No external generation or human relevance review occurred.

## Database-backed checks

[Sanitized evidence](results/final_checks.json) was collected between 05:48:05.616406 and 05:48:06.070545 UTC using the isolated evaluation PostgreSQL database in read-only mode. Only that service was temporarily restarted. The checks used the original workspace scope, existing stored reports and application code. No reports were written.

| Check | Observed outcome |
|---|---|
| Stored deterministic research | All 62 reports had partial status. These repeat one mention-count question |
| Citation support | 186 of 186 citations resolved to scoped activity evidence. Each rendered statement and count agreed with the evidence and an independent SQL count restricted by revision, entity and time |
| Arithmetic | 578 + 901 = 1,479 mentions from the effective revision onward. The earlier [archive check](results/rw26b/verification.json) independently found 1,411 Bluesky, 65 Hacker News and 3 GitHub mentions |
| Retrieved document identity | All 500 top-ten positions matched stored normalized text, source URL and timestamp across 410 vector records |
| Narrow relevance probe | Four of ten saved results for the Python application query contained the whole word Python. This lexical check cannot establish semantic relevance |
| Unsupported research | Revenue and exact unique-author questions both returned insufficient evidence with zero findings and no tool failures |
| Missing coverage | A period ending before the watchlist revision also returned insufficient evidence with zero findings and no tool failures |
| RAG control cases | A local scripted claim referencing a verified Python mention passed. A nonexistent citation was rejected. Empty context abstained. Disabled generation returned unavailable |

The RAG control used a deliberately selected word match and an unranked context to isolate citation validation. It does not test an LLM's ability to generate factual answers or refuse unsupported claims. The research graph used deterministic planning and server-rendered statements. General relevance, causal reasoning, external LLM accuracy, human-rated factual support and anomaly quality remain unmeasured. The new watchlist lacks six prior hours of history.

## Blinded review procedure

The 200 sentiment examples are unchanged. Prepare the retrieval form once with `python -B -m m14.review_pool` in the project environment. The coordinator uses the original private relevance.json and ranking.json. No reviewer needs those files, model output or ranking access. Only the coordinator needs the full private directory for scoring. Use separate working copies for reviewers with the same relative paths, the blind inputs, m14/queries.txt and m14/human_review.py.

The [pool builder](review_pool.py) unions each saved semantic top ten with up to five positive BM25 matches over 410 documents. It uses case-folded word tokens, a small fixed stop list, k1 1.2, b 0.75, and document index for tie breaks. Document IDs are deduplicated per query and shuffled with seed 26. The output contains only queries and candidate texts. The 500 semantic pairs gained 117 lexical-only candidates. Pool size is 10 to 15 per query. Eleven queries gained no additional candidates. Neither method guarantees coverage outside the pool.

**Effort estimate** per reviewer is 617 relevance decisions at 10 to 20 seconds plus 200 sentiment decisions at 15 to 30 seconds, or 2.55 to 5.10 hours. Allow 5.1 to 10.2 person-hours across two reviewers plus breaks and adjudication. At an illustrative 10% disagreement rate, 82 conflicts at 30 to 60 seconds add 41 to 82 minutes. These are planning assumptions. There are no validated labels yet.

Run the [offline interface](human_review.py) from the repository root in the Windows project environment. Use separate independent human reviewers A and B. The interface shows one text at a time without predictions, document identifiers, model scores or ranks. No network services are required. Keep reviewers away from private ranking and prediction files. Local file access is not an access-control boundary. Give each reviewer only the blind inputs and the tool if working separately. Return the corresponding response file to the private human folder.

~~~powershell
$py = '.venv/Scripts/python.exe'
& $py -B -m m14.human_review sentiment A
& $py -B -m m14.human_review retrieval A
# Reviewer B independently uses B in place of A.
~~~

Use Back to correct, Skip to defer and First pending to resume. Choices autosave under ignored data/m14/rw26b/human. Never publish review text or per-document responses. The active blind inputs are review.json and pool-v1.json under data/m14/rw26b. Leave them unchanged. Run status in place of A for progress. At handoff both reviewers had zero decisions.

- Judge the expressed overall sentiment as negative, neutral or positive. Use neutral for balanced or factual material. Use exclude for unreadable, non-English or genuinely indeterminate items. Infer sarcasm only with adequate textual cues. Review all 200 and report exclusions. Require at least 150 eligible validated examples before making résumé claims.
- For each query review every displayed candidate. Mark relevant only if the document substantively addresses the intent. There are 617 binary decisions per reviewer, a 97.0% reduction. Retrieval saves in human/pool-v1 to preserve any previous forms. Defer uncertainty. Do not infer irrelevance from an unfilled field.
- An independent adjudicator resolves disagreements using the same blind display. Freeze A and B before adjudication. Run score only after confirming reviewer independence, resolving conflicts and validating the references. The flag is an operator attestation. It cannot establish reviewer identity.

~~~powershell
& $py -B -m m14.human_review sentiment resolve
& $py -B -m m14.human_review retrieval resolve
# Only after human sign-off
& $py -B -m m14.human_review sentiment score --human-validated
& $py -B -m m14.human_review retrieval score --human-validated
~~~

The confusion matrix has true classes in rows and predictions in columns. Zero denominators contribute zero. Macro F1 averages all three classes. Retrieval averages over queries with judged positives and reports zero-positive pools separately. Hit@5 requires one relevant result in five. Pooled Recall@10 divides relevant top-ten results by all judged relevant documents in that query's pool. It can overestimate corpus recall. A pool with only the semantic ten yields 100% pooled recall whenever any positive exists. Hit and MRR averages also depend on pool coverage. Synthetic deltas are descriptive only. MRR@10 gives zero for a miss. Only ten ranks were retained. Full MRR can be reported from these files only if every answerable query has a hit within ten. Otherwise obtain deeper rankings separately after validation.

## Verification commands

Five scoring, pooling and missing-label tests passed. The desktop interface rendered with a synthetic example. Original review files and saved predictions were left untouched. Use the following only when rechecking the dedicated local database. Never point at a serving stack.

~~~powershell
& $py -B -m unittest m14.test_human_review -v
$env:PYTHONPATH = (Resolve-Path data/m14/accounts/lib).Path
$dc = @('compose','-p','tsreal26b','-f','docker-compose.yml','-f','m14/real.yml')
docker @dc start postgres
docker @dc exec -T postgres pg_isready -U trendstream
# Wait for readiness
& $py -B -m m14.final_checks
docker @dc stop postgres
~~~

## Verified résumé bullets

- Benchmarked authenticated semantic search over 410 public documents with 50 queries, measuring 33.07 ms single-client p95 latency and checking all 500 returned document links against PostgreSQL.
- Validated 186 activity citations across 62 repeated deterministic reports against SQL and verified abstention on three unsupported or uncovered research cases.
- Built an offline, blinded review workflow for 200 sentiment examples and 617 pooled query-document pairs, with disagreement resolution and gated scoring.

Release decision and operational prerequisites are in the [Azure checklist](AZURE_GO_HOLD.md).
