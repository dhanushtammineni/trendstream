# M14 real-world evaluation · v1.0

**Security clearance remains HOLD.** Local engineering measurements only. This evaluation grants no production deployment approval.

On 26 December 2026, TrendStream archived 111,175 Kafka deliveries in one hour and committed 111,174 unique events. Of those, 111,121 originated during the window. Bluesky supplied 99.7% of deliveries. The strongest result is reconciliation across the ledger, minute aggregates and archive. The clearest bottleneck was research admission control. At 25 concurrent clients, only 4 of 50 research requests succeeded.

[Aggregate audit](results/rw26b/audit.json) · [Time series](results/rw26b/samples.csv) · [All API measurements](results/rw26b/performance.csv) · [Restart verification](results/rw26b/verification.json) · [Reproduction](REAL_WORLD_RUNBOOK.md)

![Intake, committed offset lag and authenticated API latency](results/rw26b/charts.svg)

## Environment and boundaries

- Windows host, Intel Core i5-10300H, 8 logical processors, 17,008,959,488 bytes physical memory. Python 3.11.9 in the project environment. Docker Engine 29.10.1, Compose 5.8.1, Kafka 3.9.0 KRaft, PostgreSQL 16 with pgvector 0.8.7, Redis 7.4. Client versions are in the runbook.
- Base revision 1c89686f77dc374dfcb83b12d1ce44431e961279. Pre-existing Azure documentation edits and untracked M14 assessment, CSV and patch files were left intact. The evaluation scripts and report are uncommitted. Existing M14 synthetic stream and in-memory API evidence was excluded.
- Docker Desktop was initially offline. On startup the existing pollers briefly auto-restarted and exited while their broker was down. The original stack was excluded. Fresh Compose projects used separate named volumes and loopback ports. No image builds, model downloads, paid calls, publication or volume deletion. The original raw archive measured 1,991 files and 791,337,946 bytes before and after.
- A [pilot](results/rw26/audit.json) ran 04:28:35.239754–04:30:45.422162 UTC and stopped on low available RAM after 4,750 records. Its data and [API tests](results/rw26/api.json) are excluded from the hour. The pilot watchlist postdated intake, so its research test abstained. The retry used a prospective watchlist.
- Main intake ran **04:33:42.266366–05:33:42.319403 UTC** (3,600.053 s). Final sample after drain was 05:33:44.460778. The live runner shared one host asyncio loop across the existing Jetstream ingestor, polling connectors, Python consumer and archive consumer. It used one fresh raw partition and a separate DLQ, independent evaluation group offsets, the application writer lock and batch transaction. This differs from separately deployed service processes. The watchlist setup added evaluation tables during the hour.
- Legacy Jetstream started without a cursor, filtered to posts. Hacker News polled up to 50 IDs per cycle at roughly 60-second intervals. GitHub polled public issues and issue comments for microsoft/vscode at roughly 600-second intervals, unauthenticated, at most two pages per endpoint. The configured poller handles upstream backoff. No reconnects or rate-limit outcomes were recorded. External coverage is limited to those feeds.

## Live intake and catch-up

| Source | Received¹ | Published and archived | Unique | Unique created in hour | Earlier unique | Duplicates |
|---|---:|---:|---:|---:|---:|---:|
| Bluesky | 210,846 | 110,844 | 110,843 | 110,843 | 0 | 1 |
| Hacker News | 365 | 321 | 321 | 275 | 46 | 0 |
| GitHub | 10 | 10 | 10 | 3 | 7 | 0 |
| Total published scope | | 111,175 | 111,174 | 111,121 | 53 | 1 |

¹ Bluesky counts all frames including 100,002 skipped and zero malformed. Pollers count items reaching their fetched counter. GitHub separately skipped 13 edits. Hacker News fetched 44 items that did not become normalized publications. No connector failure or rejection counter was observed. There were 58 successful HN polls and 12 successful GitHub endpoint polls. These counters do not describe total upstream traffic.

**Throughput** averaged 30.88 deliveries/s including catch-up and 30.87 in-window unique events/s. Across 60 start-aligned minutes, intake ranged from 1,396 to 2,882 deliveries. Peak was 346 in one UTC second. Buckets use archive ingested_us, derived from Kafka producer timestamps on Bluesky and connector ingestion time elsewhere. This measures offered traffic, with no saturation test.

### Source timestamp to PostgreSQL commit return

| Cohort | Deliveries | p50 | p95 | p99 |
|---|---:|---:|---:|---:|
| Bluesky in hour | 110,844 | 294 ms | 1,145 ms | 2,703 ms |
| Hacker News in hour | 275 | 44.412 s | 77.239 s | 86.428 s |
| GitHub in hour | 3 | 153.135 s | 484.711 s | 484.711 s |
| Hacker News catch-up | 46 | 213.412 s | 366.133 s | 382.106 s |
| GitHub catch-up | 7 | 1,568.955 s | 3,393.955 s | 3,393.955 s |

Nearest-rank percentiles use each input timestamp and the host clock immediately after its batch transaction returned, rounded to milliseconds. This is a database visibility proxy including polling and source clock differences. The duplicate is included. Jetstream time reflects stream publication, while the other sources use creation time. Browser render, subsequent cache refresh and SSE delivery were unmeasured. GitHub has too few samples for stable tails.

### Reliability, recovery and resources

- Producer acknowledgements, raw end offset, processor input and 122 Parquet files each reconciled to 111,175 records. Zero missing or extra offsets and zero unique-ID differences with PostgreSQL. No recorded transaction, offset commit, checkpoint or archive write failures. Both group lags began and ended at zero.
- Approximate 10-second samples show processor lag peaking at 193 at 05:25:19.339 and returning to zero 10.016 s later. Archive lag fell from 1,723 at 05:19:48.448 to 62 in 10.020 s. Archival batches flush at 5,000 rows or 30 seconds. The last 242 outstanding offsets cleared by the final sample, about 2.14 s after intake stopped. Reads of offsets were sequential. Peaks between samples and outage recovery time are unknown. No faults were injected.
- PostgreSQL database size grew 50,151,424 bytes including indexes and evaluation schema changes, excluding WAL. Parquet grew 15,930,383 bytes compressed. Host CPU averaged 6.35% across intervals and peaked at 61.19%. Minimum available RAM was 1,543,634,944 bytes, implying peak host use of 90.9%. Minimum observed free space on C and K was 7.17 and 65.86 GB respectively. Host totals include other applications. Sampling cannot guarantee uninterrupted headroom between checks.
- **Archive replay** passed 500 archived rows through the application's transactional database writer in the isolated store. All 500 were duplicates, with zero inserts. Before and after totals were 111,174 posts, 83,156 minute/user memberships, 45,878 hashtag and 111,534 language occurrences. This tested the sink, without republishing to Kafka.
- **Order matters.** One event ID occurred in two minutes. [Filename-first deduplication](results/rw26b/filename-order.json) disagreed on post, active-user and language aggregates. Recomputing from earliest Kafka offsets matched every aggregate key, including hashtags. [DuckDB staging SQL](results/rw26b/stage.json) independently returned the same unique counts using event time then partition and offset. This one-partition result does not establish equivalence for reordered timestamps or multiple partitions.
- Authenticated 1,440-minute dashboard filters returned exactly 110,843, 321 and 10 for the respective sources. The history API returned 111,174 events for the three touched UTC hour buckets from 03:00 to 06:00. Explicit offline finalization on the isolated snapshot included partial buckets. After restarting only evaluation PostgreSQL, hourly, daily and monthly totals each remained 111,174. The retention preview advanced the test clock to 07:00 UTC the following day, identifying 73 minute rows and zero ledger rows for the bounded pass. No deletions were applied. Expiry and physical space reclamation remain untested.

## AI and Intelligence

| Check | Result | Interpretation |
|---|---|---|
| [CPU sentiment](results/rw26b/sentiment.json) | 200 examples in 15.918 s of inference, 58 negative, 88 neutral, 54 positive | Predictions only. No validated reference labels |
| [Semantic retrieval](results/rw26b/semantic.json) | 50 distinct queries, 500 returned candidates, 20.06 ms median at one client | Timed authenticated retrieval over 410 vectors |
| RAG context selection | 62 selected candidates across 24 queries, 26 empty contexts | Threshold 0.35, 3,000-byte budget, top ten candidates. Selection does not establish relevance |
| Literal watchlist | 1,524 entity matches across 1,419 unique posts | Zero disagreements against a normalized token check and zero mismatches against stored source, event, body, time and URL |
| [Deterministic research](results/rw26b/api.json) | 3 findings, all citations resolved. Report status partial | 1,479 effective mentions matched SQL and independent archive counts. Hour components 578 + 901 matched the total |
| Anomalies | Unscored | The detector requires at least six historical hours plus a current observation. The new revision had under one hour of prospective coverage |

The five terms were AI, code, Python, data and software. The revision took effect at 04:34:33.645004 UTC. Of 1,524 matches, 45 predated it. Effective evidence comprised 1,411 Bluesky, 65 Hacker News and 3 GitHub mentions. This validates literal attribution and one numerical question. Shared normalization and ambiguous keywords limit semantic interpretation.

The seeded reservoir sampled up to 200 per source from distinct events with at least 30 nonblank characters after trimming, requiring the single language tag en on Bluesky. Eligible counts were 38,770, 296 and 10. The resulting 200/200/10 corpus intentionally overrepresents smaller sources. The cached CardiffNLP classifier used only the 200 English-tagged Bluesky texts in batches of eight. Linux model links required the existing offline ML container. MiniLM used CPU and normalized 384-dimensional vectors. [Queries](queries.txt) were authored for this evaluation and were not independently judged.

**Quality scores withheld.** No independent labels or relevance judgments were available. Accuracy, precision, recall, macro F1, confusion matrix, Hit@5, Recall@10 and MRR remain unmeasured. Private review forms are described in the runbook. RAG used the application's context selector directly because the disabled-provider ask route skips retrieval. There were no external or mock LLM answers. Generated-answer relevance and numerical correctness remain untested. The deterministic research check is separate.

## Authenticated backend performance

[API window](results/rw26b/api.json) 05:34:12.699991–05:34:28.155178 UTC including setup. [Semantic window](results/rw26b/semantic.json) 05:35:01.838535–05:35:04.491524 UTC after indexing. The harness used actual login, middleware, PostgreSQL and Redis through HTTPX ASGI transport on one loopback client session. Each cell used 50 requests distributed over concurrent tasks with a ten-second timeout. Non-search routes received a warm-up. Cells show **successful requests/s and successful p95 ms**. Full p50, p95, p99, attempted throughput, codes and pool occupancy are in the [CSV](results/rw26b/performance.csv).

| Route | 1 client | 10 clients | 25 clients |
|---|---:|---:|---:|
| Snapshot | 152.23 / 7.3 | 120.03 / 132.1 | 171.22 / 142.9 |
| Intelligence activity | 249.19 / 5.0 | 552.54 / 23.6 | 580.93 / 53.0 |
| Historical analytics | 160.41 / 6.8 | 327.84 / 39.8 | 353.39 / 97.1 |
| Workspace list | 174.15 / 7.5 | 408.70 / 32.1 | 468.90 / 67.3 |
| Saved reports | 163.46 / 8.0 | 368.25 / 36.3 | 432.76 / 83.9 |
| Research generation | 9.74 / 152.3 | 10.26 / 229.8 | 10.33 / 263.7 |
| Semantic search | 45.85 / 33.1 | 62.31 / 217.4 | 65.84 / 377.1 |

Of 1,050 timed requests, 960 returned 200 and 90 returned 429. No timeouts or 5xx responses. Research alone rejected 0%, 88% and 92% as concurrency rose. Its two-slot guard kept successful throughput near 10/s. At 25 clients, 129.07 attempted responses/s includes fast rejections. The p95 and p99 there are the maximum of only four successes.

Snapshot counters showed 150 hits and zero misses during warmed trials. This repeated-key workload cannot predict a general cache hit rate. All routes reached five occupied pool slots at 10 and 25 clients in approximately 2 ms samples. Background publishers share that pool. Separate connection wait times were not captured. Query embedding is serialized, and snapshot access takes a per-window lock. These are plausible contributors to rising latency. The tests exclude network, TLS, browser costs and multi-user contention. Short runs and 50-request p99 estimates are exploratory.

## Recommended next steps

1. Independently annotate and adjudicate the private review sets before publishing quality metrics. Include query-level abstention and evidence support review.
2. Repeat with longer workloads and separate sessions over loopback HTTP. Instrument pool waits and report successful throughput alongside rejections. Evaluate bounded queuing or client backoff while preserving admission controls.
3. Collect longer coverage for GitHub and per-revision anomaly baselines. Add a regression fixture for cross-minute duplicate ordering. Measure browser visibility separately.

## Suggested résumé bullets

- **Data Engineering** — Reconciled 111,175 public Kafka deliveries across PostgreSQL and Parquet in a one-hour local run, verified 111,174 unique events, and confirmed idempotence on a 500-row replay.
- **AI Engineering** — Evaluated CPU inference on 200 public examples and benchmarked 50 semantic queries over 410 vectors, measuring 33 ms single-client p95 and verifying 1,524 literal watchlist attributions.
- **Software Engineering** — Benchmarked seven authenticated ASGI routes across 1,050 requests at 1, 10 and 25 concurrent clients, identifying a two-slot research limit and measuring its 92% rejection rate at 25 clients.
