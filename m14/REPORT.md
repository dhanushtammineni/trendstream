# TrendStream M14 release review · 24 December 2026

**The remediated Python manifests have no known critical or high OSV matches. Deployment remains pending.** [All 54 groups and exact changes](SECURITY.md) · [Manual Azure checklist](AZURE.md) · [Reproduction](../M14.md)

## December 24 verification

- The December 23 scan showed 1 critical, 9 high, 12 moderate, 27 low and 5 unlabelled groups. Reviewing the five CVSS vectors adds four high and one medium to the original risk assessment. [Final pins](results/osv-final.json) returned zero matches across 128 pairs. [Installed packages](results/osv-installed.json) returned only an unused Pillow 13.0.0 moderate advisory. This is a bounded Python package scan.
- Python 3.11.9 passed pip check. The final wheel set with isolated PostgreSQL, Kafka and cached CPU models passed 105 of 107 tests in 81.877 s, including semantic persistence, clustering, RAG and research. Two unchanged Spark integrations were skipped, both passed December 23. After installation the offline rerun passed 76 with 31 service skips. JavaScript passed 13/13. No paid or public-ingestion test ran.
- A separate m14-fix24 Compose stack reached dashboard readiness with the current source and read-only Linux wheel overlays on cached trendstream-ml:m12-test. Linux pip check passed and offline inference returned (1, 384). An earlier trendstream-ml:local probe lacked httpx2. The Dockerfile checks the combined ML and research dependencies. The offline dbt overlay on trendstream-dbt:local passed 20/20 on a copy of the synthetic archive. dbt warned about generic test syntax. Services stopped with volumes retained. No large image rebuild. Clean image builds, fresh-image smoke, registry digests and image vulnerability scans remain release gates.
- [Compatibility runs](results/compatibility-dec24.json) compare before24 with final213 (staged), release24 and quiet24 (installed). MiniLM revision 1110a243fdf4706b3f48f1d95db1a4f5529b4d41 used existing safetensors. Across 54 documents, 102 queries and one warm-up, all 157 normalized 384-dimensional vectors had paired dot products ≥0.9999998 and maximum absolute component change 1.20e-7 or less. Zero top-ten lists changed. Top-five hits stayed 91/92 and MRR 0.9475. No re-embedding indicated for this profile. No existing vectors rewritten. The dimension accessor emitted a deprecation warning.
- Query loop time was 0.858 s before, 10.055 s during staged testing and 1.488 and 1.303 s installed. Installed p95 embedding times of 21.07 and 15.87 ms exceeded baseline 9.66 ms. Contention and cold state varied. Treat as a possible inference slowdown. Analytics writer dependencies and code paths did not change, so no new streaming matrix was warranted. Shared-host contention remains possible.
- Cached CardiffNLP revision 3216a57f2a0d9c45a2e6c20157c20c49fb4bf9c7 retained 88% accuracy and 0.87925 macro F1 on 150 synthetic cases. Unused pooler weights were reported. Deterministic research retained 53/53 tool and argument checks, 164/164 citation checks and 162/162 numerical checks. Scripted replay passed 45/45. No hosted model quality inference follows.
- **Gemini remains pending.** Local configuration and [Google pricing](https://ai.google.dev/gemini-api/docs/pricing#gemini-3.8-flash) identify gemini-3.8-flash with free-tier text input and output. [Project quota](https://ai.google.dev/gemini-api/docs/rate-limits), account access and zero-billing eligibility remain unverified. No provider request was sent. Require proof of free capacity and explicit approval before execution. See the runbook for limits and scoring.
- **Resume-safe result.** Reconciled 2,496,000 synthetic events across 26 Kafka-to-PostgreSQL trials and separately replayed 120,000 reconstructed public records at 902.2/s through a sequential producer and intelligence consumer. The latter excludes preparation and measures archive replay. No fresh public-source ingestion rate was established.

## December 23 measurements

[Runbook](../M14.md) · [Live evidence](results/live-dec23/) · [Offline measurements](results/summary.json) · [Offline charts](results/charts.svg)

## Live evaluation · 09:26–12:01 UTC

The separate m14-dec23 Compose project used new Kafka and PostgreSQL volumes, loopback ports, Redis, cached images and project-specific test namespaces. Docker 29.10.1 reported eight VM CPUs and 8,329,523,200 bytes RAM. Kafka 3.9.0 used two partitions for streaming. PostgreSQL 16.16 ran pgvector 0.8.7. Services ran sequential workloads on a shared laptop. C and K started at 10.40 and 84.28 GiB free and ended at 9.29 and 79.51 GiB. The streaming and replay guards checked every second and used a 5 GiB floor. No reserve stop occurred. The project was stopped with volumes retained.

### Regression, isolation and recovery

The original skip list supplied 12 account, eight intelligence, six lifecycle, two research, one semantic and two Spark tests. The first 28 passed in 75.354 s, the separate lifecycle Spark SQL test passed in 0.594 s, and both Spark integration tests passed in 52.782 s. The latter exercised checkpoint recovery, replay, writer handoff and transaction rollback. Spark logged socket resource warnings despite passing. The semantic test exercised Kafka, the CPU model, PostgreSQL persistence, search and clustering.

Two additional database checks passed in 135.189 s. At 1, 10, 25 and 50 concurrent tasks, the authenticated fixtures enforced owner and foreign response expectations on six endpoints, including mixed-identity private requests. This phase used a fake cache. In the [scheduler race](results/live-dec23/race.json), one of 12 claims won. After forced lease expiry, reclaim took 26.61 ms. The expired worker was fenced. Competing executions returned insufficient_evidence and stale, producing one report, one owner notification and zero foreign unread notifications. This verifies the tested race only.

| Live fault | Measured outcome |
|---|---|
| Python process exited after SQL commit and before Kafka commit | 100 durable rows and no committed offset before restart. After 9.50 s the group reached offset 100 with 100 duplicates suppressed and 100 total posts. |
| Redis restart | New write and read succeeded in 1.031 s. Cache survival and HTTP fallback during downtime were outside this probe. |
| PostgreSQL restart during an open transaction | Committed marker survived and uncommitted marker was absent in 1.390 s. |
| Kafka restart | The same producer recovered and a reader verified ordered before/after markers in 12.813 s. |

Restart times include the Docker command and verification. These were controlled local restarts. They do not establish availability during a prolonged outage or upstream Jetstream retention guarantees.

### Streaming performance

[All 26 trials](results/live-dec23/stream.csv) cover 2,496,000 synthetic events plus one excluded warm-up per trial. Each finished with zero sink backlog, zero last sampled progress lag and successful ledger, minute, hashtag, language, user membership and distinct-count comparisons. Python progress uses Kafka commits. Spark progress uses completed checkpoint offsets. The driver paced 100 ms bursts and sampled send-to-PostgreSQL visibility, including polling delay. Durable throughput includes drain. Backlogs near offer end are sampled estimates.

| 600 s at 1,000/s | Visible/s within window, lower bound | Durable/s | Backlog near end | Drain s | p95 visibility s | Peak summed RSS MiB |
|---|---:|---:|---:|---:|---:|---:|
| Python | 502.8 | 628.9 | 298,200 | 354.18 | 357.14 | 42.9 |
| Spark | 995.8 | 995.0 | 2,400 | 3.08 | 3.81 | 1,801.8 |

The [read-only reconciliation](reconcile.py) checked the complete rate/repetition matrix, unique runs, counts and timing tolerances for every row. N equals target rate times window. Acknowledged rate is N divided by last acknowledgement time. Effective offer uses the greater of that time and the nominal window. Durable rate divides N by the latest of window end, last acknowledgement and observed sink completion relative to offer start. It includes drain and excludes startup and subsequent reference validation. Recorded drain already includes any window floor. Add it to last acknowledgement time once. Round drain to 0.01 s and throughput to 0.1/s. Python took 599.9145 + 354.18 ≈ 954.09 s and Spark 599.9194 + 3.08 ≈ 603.00 s. The saved independent reference flags all passed. This review did not rerun SQL against historical schemas.

Both offers delivered 600,000 records. The first Spark attempt had a 73-minute wall-clock discontinuity and was stopped, retained under data/spark/m14-0cb056b47f244bef916c6625dc5ba490 and excluded. The replacement ran continuously. After the initial pair, the harness allowed longer post-offer drain deadlines for overloaded cases. The offer durations, workload and assertions stayed fixed.

Each row below shows medians of three 60-second trials. The latency column is the median of the three p95 values. The middle repetition reversed engine order.

| Offered/s | Engine | Durable/s | p95 ms | End backlog | Drain s |
|---:|---|---:|---:|---:|---:|
| 100 | Python | 100.0 | 165 | 10 | 0.1 |
| 100 | Spark | 96.8 | 3,391 | 120 | 2.0 |
| 500 | Python | 497.8 | 1,734 | 150 | 0.4 |
| 500 | Spark | 478.1 | 3,594 | 1,000 | 2.8 |
| 1,000 | Python | 910.3 | 6,110 | 5,300 | 6.0 |
| 1,000 | Spark | 946.8 | 3,948 | 2,800 | 3.5 |
| 2,000 | Python | 833.6 | 80,756 | 71,000 | 84.0 |
| 2,000 | Spark | 1,881.4 | 4,755 | 3,832 | 3.9 |

The first 1,000/s pair measured 454.8/s for Python and 946.3/s for Spark, with drains of 72.01 and 3.49 s. Later Python trials reached 910.3 and 919.0/s. This variation and the single sustained run per engine limit capacity forecasts. Python gave lower latency at 100 and 500/s. Spark kept up more closely at the higher rates with greater memory use and startup cost.

### Authenticated HTTP

[Timing data](results/live-dec23/http.csv) cover 2,400 successful timed owner requests over loopback HTTP to Uvicorn and FastAPI with PostgreSQL and real Redis. Each cell is p95 milliseconds for 100 requests. Separate sign-up, session setup, warm-ups and foreign access checks are excluded. The workload used synthetic accounts, a six-connection pool, a shared server/client event loop and warm caches with 794 hits in 800 measured lookups. It excludes TLS, password hashing latency and production network delays.

| Endpoint | 1 client | 10 | 25 | 50 |
|---|---:|---:|---:|---:|
| Watchlist analytics | 21.8 | 92.2 | 430.8 | 536.2 |
| History | 14.9 | 86.1 | 239.6 | 517.8 |
| Reports | 18.2 | 126.0 | 187.1 | 378.5 |
| Notifications | 18.6 | 76.0 | 252.0 | 371.4 |
| Workspaces | 17.1 | 91.8 | 260.0 | 488.8 |
| Projects | 12.4 | 72.2 | 188.1 | 383.1 |

**100 ms p95 assessment.** All six passed at 1. At 10 only reports missed. None passed at 25 or 50. History was all hits. Analytics was all hits through 25, then mixed with 94 hits and six misses at 50. No per-request cache flags linked to durations survive, so the mixed 536.2 ms cannot yield hit-only or miss-only percentiles. The other four routes recorded zero cache lookups. Even all-hit history rose to 517.8 ms, ruling out misses as the sole explanation. Six database connections, authenticated membership checks and a shared event loop can queue work. No pool-wait spans establish attribution. Measure pool waits, event-loop delay and individual cache outcomes before tuning.

### Replay, intelligence and retrieval

The read-only Parquet replay selected the same first 120,000 distinct timestamped Bluesky events and sorted by event time and ID. It reconstructed post creates from normalized fields because original wire frames were unavailable. A single isolated Kafka partition acknowledged the sample in 33.490 s. Sequential produce then consume, match and persist took 133.015 s (902.2 events/s), excluding sample preparation. Byte order, IDs, offset 120,000, ledger count, post count and 174 matching posts all reconciled. The consumer called the real SQL batch writer. No collected posts are included in report artifacts.

[Paired intelligence trials](results/live-dec23/intelligence.json) offered 1,500 synthetic posts over 15 s per case. Python analytics throughput moved from 99.8 to 99.3/s and p95 from 157 to 171 ms. Spark moved from 83.6 to 87.3/s and p95 from 3,937 to 3,890 ms. Intelligence p95 was 125 ms in both enabled cases. These are single on/off pairs at 100/s with a quarter matching. The Spark difference may reflect timing variation. Sentiment inference was separate.

[Vector results](results/live-dec23/vector.json) used 2,048 synthetic posts, 24 labeled documents and 12 queries repeated four times per window. HNSW built in 0.299 s and occupied 4,251,648 bytes. Over 24 hours exact/HNSW p95 was 4.42/2.07 ms with 100% top-10 overlap. Over one hour it was 2.05/2.67 ms with 97.5% overlap. No approximate query underfilled. Exact search remains attractive for selective windows. Overlap measures agreement with exact retrieval, independently of human relevance.

### History, observability and dependency review

Synthetic lifecycle tests covered preview, competing leases, late correction, export, expiry and replay in disposable schemas and temporary files. The test suite exercised apply behavior only on its synthetic fixtures. No retention service was activated. The dbt fixture wrote 300 synthetic posts twice across an hour and month boundary into four isolated Parquet files (29,560 bytes). All 20 dbt build checks passed. DuckDB returned 300 staging rows, 300 posts across two hours and 300 history events from a separate synthetic daily CSV fixture.

[Monitoring verification](results/live-dec23/monitoring.json) found six healthy targets for Prometheus, Grafana, the processor and three exporters. Grafana returned five provisioned dashboards and 64 top-level panels. Queries through its Prometheus datasource returned 40 processed events against 40 ledger rows, one broker, zero consumer lag and healthy PostgreSQL and Redis. The test checked dashboard definitions and live queries. It did not render every panel or exercise every optional service.

[OSV](results/live-dec23/osv.json) matched six of 120 distinct public Python package/version pairs from host, Docker and Spark manifests. The CPU local suffix was removed for lookup. The 67 [records](results/live-dec23/advisories.json) group into 54 connected sets by shared advisory identifiers. Highest reported severity per set was critical for one, high for nine, moderate for 12, low for 27 and unavailable for five. Affected pins were torch 2.7.1+cpu, sentence-transformers 5.1.2, transformers 4.57.6, sqlparse 0.5.5, filelock 4.2.4 and pillow 13.0.0. This scan excludes OS packages, JVM artifacts and unpinned transitives. Advisory matches require reachability review.

**December 23 finding, superseded by the December 24 remediation above.** [GHSA-jhr6-gm9c-rqjv](https://github.com/advisories/GHSA-jhr6-gm9c-rqjv) lists 5.6.0 as patched for unsafe local model loading. The worker uses a pinned revision and disables remote code. Keep model sources trusted and validate an updated pin with the semantic regressions before release. No dependency or model changes were made and no exploit was attempted.

### Gemini evaluation awaiting approval

The configured Google endpoint and model gemini-3.8-flash were inspected locally. The [packet builder](gemini_plan.py) prepared data/m14/dec23-gemini.json with one synthetic probe, six RAG requests and four research requests. Proposed maximum is 11 requests, zero retries, 4,096 input and 512 completion tokens per request (45,056 and 5,632 total). The input check uses a conservative serialized size estimate. Verify free access and token availability before any authorized execution. No paid use is allowed. Zero provider calls were made. The historical paid proposal is superseded.

---

## Historical offline evidence and earlier access attempts

The sections below preserve earlier findings and pending items as recorded before live execution. Use the live section above for current results and security status.

![Offline measurements with historical M8 comparisons grouped separately](results/charts.svg)

## Live evaluation follow-up · 06:18 UTC

[Updated summary](results/preflight-00e7efda/summary.json) · [CSV](results/preflight-00e7efda/values.csv) · [Charts](results/preflight-00e7efda/charts.svg)

Docker engine access failed with permission denied. Hosted CI remains unverified because the Actions API connection was blocked and the public page was inaccessible. The isolated database connection variable was absent. No dependency advisory review ran because pip-audit was unavailable and network access restricted. The last regression run still has 28 isolated PostgreSQL skips, two Spark skips and one Kafka/pgvector semantic skip. No new regressions or live benchmarks were executed.

| Evaluation | Status after preflight |
|---|---|
| Synthetic Python and local Spark | 0 of 26 M14 live trials started. Prioritize the paired 1,000/s cases when available. |
| Real archive | Prior Bluesky profiling and local matcher only. The sample was in memory. Reconstruct the same ordered selection from unchanged Parquet before isolated Kafka replay. No verified multi-source run. |
| Authenticated HTTP | Prior ASGI simulation only. No endpoint has a live pass or failure against the 100 ms cached p95 target. |
| Security and persistence | Migrations, login, foreign resources, 12 claimants, stale fencing, reports and notification persistence remain unverified in M14. |
| Recovery and overhead | No service interruption, recovery time, event reconciliation, worker lag or full intelligence comparison measured. |
| Retrieval, storage and monitoring | Expanded pgvector filtering and HNSW timings, dbt, synthetic expiration, Grafana and scheduler scraping pending. Retention untouched. |
| Research | Existing deterministic and scripted evidence retained. Actual provider results absent. |

### External evaluation proposal · approval pending

The offline packet builder pins the synthetic RAG fixture by checksum and reuses the prior ranked source order. It prepares one compatibility probe, six evidence-bearing RAG cases and four research requests. One unrelated case has no selected evidence and should abstain locally. The two research questions each have a planning request and an independent selection request using fixed tool outputs. This tests selection separately from planning. It does not measure a full adaptive model-driven investigation.

The historical paid proposal is withdrawn. See the Gemini-only plan above.

Only the payload field is intended for sending after approval. Keep reference answers and review metadata local. Stop if the probe fails, the call or token budget would be exceeded, or usage cannot be reconciled. Record model snapshot, latency, usage, cost, tool selections, abstention, answer correctness, citation validity and independent relevance per case. Do not reuse an unrestricted provider command. The resume table below remains limited to prior offline evidence.

## Methods and resources

Run e5f48ca977644bbdbbf27ac58783c97a started at 06:03:40 UTC on Windows build 22631, Intel family 6 model 165, eight logical CPUs, 17,008,959,488 bytes physical RAM, 6,030,209,024 initially available. Host defaults applied. Python 3.11.9, CPU PyTorch 2.7.1, Transformers 4.57.6, PyArrow 26.0.1, NumPy 2.3.5, LangGraph 1.3.5 and FastAPI 0.165.2. No running service versions, Kafka partitions or database settings apply to these offline jobs. Initial free bytes at repository inspection were 11,861,225,472 on C and 92,646,404,096 on K. At the end of the principal run they were 11,882,016,768 and 90,501,959,680. Drive changes include concurrent host activity and staged cache copies.

One sequential run per job. Total elapsed includes imports, fixture setup, warm-up and shutdown. CPU is kernel plus user time over wall time on a one-core scale. Working sets are measured per process, sampled approximately every 100 ms for the mean and read from Windows for the peak. No system-wide or service attribution. Short jobs have high measurement error. No confidence intervals.

| Job | Wall s | Mean CPU % | Mean / peak MiB |
|---|---:|---:|---:|
| Archive scan and matching | 3.425 | 42.9 | 155.0 / 201.4 |
| Classifier | 9.247 | 61.0 | 331.8 / 851.3 |
| Retrieval | 7.258 | 53.4 | 257.6 / 440.3 |
| Research | 2.522 | 31.0 | 71.8 / 85.5 |
| API | 4.125 | 53.0 | 86.2 / 107.8 |

## Streaming and intelligence

**No M14 live trials ran.** The following is the [README M8 comparison](../README.md#milestone-8--benchmarks-and-provider-evaluation), one 20-second synthetic run per cell on a shared Docker host with varying contention. Each cell gives durable events/s, p95 commit-visible seconds and peak acknowledged sink backlog. All six historical cases matched aggregate references.

| Offered/s | Python | Spark local |
|---:|---:|---:|
| 100 | 100.0 / 0.95 / 130 | 75.7 / 10.95 / 1,190 |
| 500 | 454.3 / 3.62 / 1,975 | 251.4 / 25.28 / 8,700 |
| 1,000 | 409.9 / 28.47 / 11,650 | 787.2 / 12.43 / 13,300 |

Python incurs less scheduling overhead for small batches. Spark can amortize work across larger batches, but trigger waits, local shuffle and the driver-side PostgreSQL sink can dominate. Changing contention and different backlog trajectories preclude attributing the crossover to one cause. Local Spark provides no evidence of distributed performance.

The new plan covers 100, 500, 1,000 and 2,000/s for three 60-second offers each per engine, plus one 600-second run per engine at 1,000/s. Two partitions, one warm-up event excluded from throughput, 100 ms paced bursts, identical generated identities and minute distribution relative to case start. Spark uses local[2], a 2 s trigger, 10,000 offset cap, 600 s event-time watermark and a dedicated checkpoint. Watermark-based deduplication bounds state and can exclude sufficiently late data. Restart depends on compatible source, state and sink settings. The shared ledger protects overlapping replay while retained. Input delivery remains at least once. Archive replay may duplicate rows before dbt deduplication.

The enhanced harness checks every expected ledger ID and cardinality, minute posts, normalized tags and languages, minute membership and cross-minute distinct counts. It reports the last durable count observed before the deadline as a lower bound, effective throughput including drain, startup, acknowledgement rate, rotating send-to-visibility samples, p50/p95/p99, CPU, RSS, relation growth and sampled backlog. Polling every ~100 ms plus query cost adds latency. These are visibility bounds, not commit timestamps. Progress samples compare acknowledged events with Python group commits or completed Spark checkpoint offsets. Those boundaries differ from database visibility. Progress may lag at exit. No live validation of this instrumentation. Broker bytes, transaction failure counts, malformed/duplicate input counts and robust lag on aborted runs still need instrumentation.

**Earlier intelligence trial.** data/intelligence-benchmark/20261213-163747/results.json and README document one 15 s, 1,500-post, two-partition run per cell at 100/s. Python off/on measured 99.8/100.2 posts/s and p95 141/172 ms. Local Spark measured 88.1/82.8 and 4,750/3,829 ms. Added relations grew 520/584 KiB respectively. This does not isolate sentiment, embeddings or scheduling. Independent consumers let core analytics proceed while inference accumulates lag, at the cost of freshness and shared resource contention. At the observed classifier-only rate of 84.91 inputs/s, a hypothetical 1,000 eligible uncached texts/s would exceed one worker by about 915/s before database overhead. Eligibility, caching, batching and host contention change this arithmetic. No queue growth was observed directly. No before/after optimization claim.

## Archive replay, storage and retention

The local legacy Bluesky Parquet schema has no separate source column. The scan found 204,451 rows, 203,760 distinct nonempty IDs and 691 duplicate or missing keys. The first 120,000 unique timestamped rows encountered were ordered by original timestamp and ID in memory. Ordering within that sample was preserved. Gaps were compressed entirely for a single accelerated matcher loop. No timestamps were rewritten and historical age never entered latency. The sample spanned 8 December 14:38:09 to 10 December 04:59:59 UTC, with possible collection gaps. Live ingestion rate is unknown. No verified Hacker News or GitHub archive was available in this schema. No raw data was exported.

6,134 sampled bodies were empty. UTF-8 text size p50/p95/p99 was 80/302/720 bytes, excluding the envelope. First-language counts included English 74,467, Japanese 18,472, Korean 2,322 and Portuguese 2,049. The other bucket includes language codes outside the simple lowercase pattern. With fixed evaluation phrases rail, bus and transit, 174 posts matched (0.145%). The local Matcher loop took 1.193695 s excluding I/O, deduplication and sorting. This is a matcher microbenchmark. Actual workspace watchlists were unavailable. No controlled real-data Kafka or database replay occurred.

25,982,702 Parquet bytes / 204,451 physical rows = 127.09 bytes/row. Assuming 100 physical rows/s continuously, unchanged text mix, compression and file packing, this implies 1.098 decimal GB/day or 32.94 GB/30 days for Parquet only. This is a static observed ratio, not measured incremental growth. Do not size Kafka, WAL, indexes, backups or pgvector from it. [M11](../M11.md) previously measured 73.3 ms for one maintenance pass and matching totals of 300 for minute and daily queries. M14 did not run dbt, preview expiration, purge anything or verify post-expiration preservation. Keep application retention in preview.

## API and sessions

HTTPX ASGI transport, real middleware, session hashing, context and response validation, two synthetic identities with distinct workspace keys, fake session rows and async in-memory dependencies. Cache hits return serialized data. Forced misses read a fixed four-post snapshot and never populate the cache. Reports and inbox are empty. No login cost, network, TLS, Redis or SQL. Two warm-up requests then 100 measured closed-loop calls per endpoint/cache/concurrency cell across 1, 10, 25 and 50 tasks. In total 3,600 measured requests, zero errors and zero timeouts. Hit and miss paths recorded 100% and 0% hits respectively. These short bursts cannot validate a live SLO.

| Path at 50 tasks | Cache | Req/s | p50 / p95 / p99 ms |
|---|---|---:|---:|
| snapshot | hit | 1,589 | 24.62 / 31.01 / 31.47 |
| snapshot | miss | 1,452 | 29.45 / 46.69 / 48.56 |
| posts/total | hit | 1,475 | 26.57 / 34.98 / 35.66 |
| posts/total | miss | 1,369 | 31.09 / 48.85 / 50.80 |
| languages | hit | 1,516 | 26.33 / 31.99 / 32.48 |
| languages | miss | 1,470 | 28.64 / 44.97 / 47.02 |
| reports | none | 895 | 50.67 / 76.62 / 77.56 |
| notifications | none | 1,867 | 22.42 / 26.62 / 27.36 |
| workspaces | none | 2,077 | 19.51 / 23.48 / 23.87 |

**Cached p95 below 100 ms** held for all 12 synthetic hit cells. Live status is unmeasured for every endpoint. Intelligence, historical analytics, semantic API, SQL timings and real Redis availability remain pending. Snapshot totals are global analytics, distinct from watchlist mentions. No generation timings are pooled with these results. The synthetic SSE generator delivered the first item, suppressed the item following revocation, closed and returned 401 on reconnect. Network delivery delay and real connection cleanup remain unmeasured.

## Retrieval and sentiment

Pinned all-MiniLM-L6-v2 at 1110a243fdf4706b3f48f1d95db1a4f5529b4d41. Exact local dot products over normalized vectors. The 24 original posts and 12 handwritten queries were extended with 30 documents and 90 templated queries across ten ambiguous names, with comparison, paraphrase, source and age variants. Labels were fixed in code independently of model outputs. New judgments are machine-authored and await human review. Artificial tag filters narrow candidate sets in memory and do not validate database predicates. Ten no-evidence questions still receive rankings because no abstention threshold is applied. They are excluded from positive metrics. Among 92 answerable queries, MRR was 0.94746.

| K | Hit | Recall | Precision |
|---:|---:|---:|---:|
| 1 | 90.22% | 80.43% | 90.22% |
| 5 | 98.91% | 98.37% | 23.48% |
| 10 | 100% | 100% | 11.96% |

Single-query embedding p50/p95/p99 was 8.07/9.69/10.61 ms. Warm-up including model load took 5.230 s. The 102-query loop took 0.850 s excluding corpus encoding. The small number of relevant items constrains precision at larger K. Historical data/m8-semantic-benchmark.json, PostgreSQL 16.16 and pgvector 0.8.7, records 2,072 synthetic rows, 4,251,648 index bytes and 0.635 s construction. Across 48 queries per time window, 24 h exact/HNSW database p95 was 6.22/5.27 ms with 100% overlap recall@10. At 1 h it was 3.29/4.31 ms with 97.5% overlap. These earlier results do not cover the expanded corpus or complete API.

Pinned CardiffNLP twitter-roberta-base-sentiment-latest revision 3216a57f2a0d9c45a2e6c20157c20c49fb4bf9c7, CPU two threads, 128 tokens. Thirty English templates × five product names, 50 examples/class. The intended overall statement polarity was assigned before inference, including negation, mixed reviews, sarcasm and comparisons. No human adjudication. The repetitions are correlated and do not measure entity-level attribution or field accuracy. Two separate French/Spanish controls were both marked unsupported.

| True class | Predicted negative / neutral / positive | Precision | Recall | F1 |
|---|---|---:|---:|---:|
| Negative | 45 / 1 / 4 | 1.000 | .900 | .947 |
| Neutral | 0 / 50 / 0 | .781 | 1.000 | .877 |
| Positive | 0 / 13 / 37 | .902 | .740 | .813 |
| Macro | 132/150 correct | .895 | .880 | .879 |

Accuracy 88%. Zero unavailable classifications on English inputs. One warm-up call took 96.09 ms after load. Fifteen batches of ten took 1.76654 s in total, 84.91 inputs/s, batch p50/p95/p99 119.99/139.58/145.09 ms. Positive recall was the largest weakness.

## Research and RAG

The existing seven M8 RAG fixtures ran retrieval only. Three answerable cases each had recall@K 1.0. Two unanswerable and two adversarial cases have no scored generation. The M12 suite plus 25 new questions used fixed fixtures, predetermined tools and statuses, including historical, missing, partial and malicious inputs. Deterministic planning matched 53/53 tool sets, argument checks, statuses and finding-presence checks. 41/53 returned complete or partial findings. 37/37 complete cases covered expected tools. 162/162 selected numerical checks matched constants. All 164 findings passed the existing citation validator. This checks internal consistency, not independent relevance or entailment. Median recorded execution was 15 ms, 199 steps including context and coverage. Regression tests included scope, invalid claims, injection, cancellation, budgets and provider failure paths.

Scripted adapter replay passed 45/45 eligible cases using plans from the deterministic workflow. This tests adapter handling, not independent model planning. **External generation pending.** No usage or cost observations. The bounded candidate set is evaluation/rag.json with synthetic nonpersonal evidence. Before any approved execution enforce the approved model and total call cap including probes and retries. Record latency, usage, costs, tools and separate human correctness and citation reviews. Never send archived content or workspace data.

## Reliability, security and observability

The regression log reports 107 Python tests in 4.722 s, 76 passed, 31 skipped and zero failures. All 13 Node tests passed. A separate fake stream-instrumentation test exercised both progress readers and rejected a deliberately missing identity. These are functional checks. Recovery times, actual durable counts, duplicates, missing events and final lag for live interruptions are unknown.

| Scenario | Expected and observed offline | Still needed |
|---|---|---|
| Ingestor failure | Fake partial send retried affected records, waited for DLQ, preserved checkpoint on exhaustion and replacement failure, replayed reconnect overlap | Broker outage, process kill, retained-history reconciliation |
| PostgreSQL failure | Semantic worker test withheld offsets after simulated database failure | Real outage, commit-before-offset crash, aggregate identity reconciliation |
| Cache outage | Fake Redis error fell back and publisher served clients | Redis restart, hit ratio and delay under load |
| Archive and processors | HN fixture restart passed, distinct from archive restart | Archive interruption, Python restart, Spark restore, duplicate replay and both handoffs |
| Scheduler | Daily 01:30 and 02:30 returned 365 and 364 instants, Sunday weekly 52 and 51, all matching an independent half-hour UTC grid for New York in 2026 | Claims, crash, expired lease, stale fencing, disabled and revoked schedules, missed-run coalescing, manual races, backlog and recovery |
| Alerts and delivery | Alert metric unit test passed | Concurrent evaluation, cooldown, insufficient data, notification visibility, persistence and duplicate prevention |

Worker code claims with row locks and SKIP LOCKED. The final transaction rechecks lease identity, expiration, rule version and editor access before saving a report and notifying. Alerts lock due rows and use conflict handling. These controls still need live races. m14.database extends M13 tests with concurrent foreign lookups and a 12-claim race, simulated expiry and two competing executions. It has not run. No single-delivery assertion is warranted.

### Defensive review

- Anonymous requests to all 50 documented protected method/path pairs returned 401. Public login, registration and health routes were excluded. This is an OpenAPI inventory, not exhaustive coverage of non-schema routes or authenticated authorization decisions.
- The in-process control checks returned 409 for a foreign workspace header, 401 for an unknown session, 403 for foreign origin and missing browser guard, and 413 for excessive declared length. Concurrent workspace list requests returned the expected synthetic identity. The fake pool cannot test SQL predicates or actual membership changes.
- Reviewed accounts/security.py, identity, report and inbox predicates, workspace preference checks, intelligence cache keys, research authorization, legacy assignment and worker fencing. The gate checks expiry, revocation and membership. Private writes recheck membership under lock. Cookies use HttpOnly and SameSite strict with Secure under configured HTTPS. Registration defaults off. Login uses client and account throttles. Argon2id uses 64 MiB per operation, three passes, one lane and two application slots per process. Multi-process exhaustion resistance remains unmeasured.
- Reviewed paths use bound parameters, workspace-aware derived intelligence cache keys, recipient-scoped notifications and legacy-only project reassignment. Global dashboard aggregates intentionally use shared keys. A scan of dashboard/static and intelligence JavaScript found no innerHTML or insertAdjacentHTML occurrences. This does not verify all rendering sinks or log redaction.
- Workspace isolation is application-enforced without PostgreSQL row-level security. Background workers are trusted. Database-backed privilege changes, nested IDs, research scope, cache separation, login throttling, registration, report and schedule roles, injection defenses, sensitive logging, dependency advisories and exhaustive data-path review remain open. pip-audit was unavailable and network access restricted. No confirmed high or critical defect was reproduced. No security certification or formal penetration testing is claimed.

Promtool accepted the configuration, found 12 rules and passed the supplied rule tests. Live Kafka lag, database health, cache availability, streaming and API histograms, inference and research counters, authentication and denial outcomes, scheduler scraping, notifications and Grafana panels were not reconciled with workloads. No screenshots were taken.

## Resume and interview evidence

Each entry references the principal run from the [runbook](../M14.md). Limit claims to the tested boundary.

| Role | Defensible statement | Evidence and timing |
|---|---|---|
| Data engineering | Profiled 204,451 local Parquet rows and replayed 120,000 distinct Bluesky records through a three-phrase matcher in event-time order. | archive.json, 3.425 s job, 1.193695 s in-memory matching only. No broker or sink. |
| Software engineering | Tested 50 documented protected operations for anonymous rejection and exercised 3,600 in-process requests across two synthetic identities and 1–50 concurrent tasks. | inventory.json and requests.csv, 2.018 s and 4.125 s jobs, mocked storage, no live security or latency guarantee. |
| Applied AI | Evaluated pinned CPU models with 91/92 answerable queries hitting top five and macro F1 0.879 on 150 balanced synthetic sentiment cases. | rankings.json and sentiment.json, 0.850 s exact query loop and 1.76654 s batch inference, 54 documents, 30 sentiment templates, provisional labels. |
| Applied AI | Checked 162 selected numerical expectations across 53 deterministic research prompts. | research.json and evaluation.json, 2.522 s job including scripted replay. No hosted LLM quality claim. |

The architecture separates streaming, inference and archive acknowledgements to limit coupling. Each additional consumer has independent lag and replay behavior. Transactional ledger deduplication protects aggregates within retained history, while cache freshness, checkpoint progress and searchable evidence can diverge. These trade-offs explain why a single throughput or latency number cannot characterize the platform.
