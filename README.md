# TrendStream

TrendStream ingests Bluesky posts and aggregates activity in PostgreSQL. The
live dashboard reads the processor's minute aggregates.

## Run the dashboard

Use Python 3.11 and the project virtual environment. Set up `.env` from
`.env.example` if needed, with a `DATABASE_URL` that matches your existing
PostgreSQL instance.

```powershell
.venv\Scripts\python.exe -m pip install -r requirements.txt
docker compose up -d --wait postgres redis
.venv\Scripts\python.exe -B -m uvicorn dashboard.main:app --host 127.0.0.1 --port 8000 --timeout-graceful-shutdown 5
```

Open [the dashboard](http://127.0.0.1:8000/) or
[the API docs](http://127.0.0.1:8000/docs). Start the Milestone 1 ingestor and
processor to populate the dashboard with incoming activity. An empty window
shows zero counts and empty states.

### Analytics endpoints

| Endpoint | Result |
| --- | --- |
| `/api/windows` | Configured windows and default |
| `/api/snapshot` | All analytics for one window |
| `/api/posts/total` | Total posts |
| `/api/users/active` | Distinct DIDs across the entire window |
| `/api/hashtags/trending` | Top ten hashtags by post count |
| `/api/languages` | Counts by reported language |
| `/api/posts/volume` | UTC minute buckets, including zero-volume minutes |
| `/api/trends/spikes` | Completed minutes with at least five posts and at least twice the mean of the preceding ten minutes in the window |
| `/api/events` | SSE stream of full snapshots |
| `/health/live` | Process liveness |
| `/health/ready` | PostgreSQL and Redis availability |

Pass `?minutes=60` or another configured window to analytics and SSE
endpoints. Windows include the current partial UTC minute. Language percentages
use the sum of language counts as their denominator, since the processor may
record multiple languages per post.

### Cache and live delivery

| Environment variable | Default |
| --- | --- |
| `REDIS_URL` | `redis://127.0.0.1:6379/0` |
| `ANALYTICS_WINDOWS_MINUTES` | `15,60,360,1440` (up to eight windows, each 1–1440 minutes) |
| `ANALYTICS_CACHE_TTL_SECONDS` | `10` |
| `ANALYTICS_SNAPSHOT_INTERVAL_SECONDS` | `10` |
| `ANALYTICS_HEARTBEAT_SECONDS` | `15` |

After a Redis cache miss, the API reads PostgreSQL and stores the full snapshot
with a TTL. Redis failures fall back to PostgreSQL and local live fan-out.
Readiness reports Redis as degraded with HTTP 200 while PostgreSQL is usable,
and reports HTTP 503 when PostgreSQL is unavailable or its analytics tables
are missing.

Run one Uvicorn worker for one periodic publisher. The publisher refreshes
each configured window and broadcasts full snapshots via Redis Pub/Sub.
An SSE connection receives the latest available snapshot after connecting, then
subsequent snapshots and periodic heartbeat comments. Each client has a
one-snapshot buffer. A newer snapshot replaces any queued older snapshot.
Redis Pub/Sub is non-durable. Disconnects can lose intermediate messages, and
EventSource reconnects to the latest available snapshot without replaying missed
messages. If PostgreSQL is temporarily unavailable, the stream can continue
sending heartbeats while the dashboard reports delayed data.

### Verification

```powershell
.venv\Scripts\python.exe -B -m unittest discover -s tests -v
docker compose ps
curl.exe http://127.0.0.1:8000/health/ready
curl.exe http://127.0.0.1:8000/api/snapshot?minutes=15
curl.exe -N http://127.0.0.1:8000/api/events?minutes=15
```

## Semantic search and emerging topics

### Install and migrate

Use Python 3.11.9 on Windows x64. Check space on K before installing. The CPU
PyTorch download alone is about 216 MB. Reserve several GiB for the expanded
virtual environment, caches, and temporary files. Run from the project root.

```powershell
[IO.DriveInfo]::new('K').AvailableFreeSpace
New-Item -ItemType Directory -Force data/ml-cache/tmp | Out-Null
$env:TEMP = (Resolve-Path data/ml-cache/tmp).Path
$env:TMP = $env:TEMP
$env:PIP_CACHE_DIR = (Resolve-Path data/ml-cache).Path
.venv\Scripts\python.exe -m pip install -r requirements.txt
docker compose up -d --wait
.venv\Scripts\python.exe -B -m semantic.migrate
```

Compose replaces the PostgreSQL container with a pgvector-enabled image from
the same PostgreSQL major version and reuses `postgres_data`. Allow a brief
database restart. The migration acquires a transaction-scoped advisory lock
and adds the vector extension, semantic tables, and indexes. It can be
reapplied to existing volumes. Fresh volumes run the SQL at initialization.
The existing Kafka topics, consumer groups, and analytics tables continue to
serve the earlier milestones.

For a fresh Kafka volume, create the raw and dead-letter topics before starting
the original ingestor and processor. Use the topic names from your configuration.

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --create --if-not-exists --topic bluesky.posts.raw
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --create --if-not-exists --topic bluesky.posts.dlq
```

Run these in separate terminals.

```powershell
.venv\Scripts\python.exe -B -m semantic.worker
.venv\Scripts\python.exe -B -m semantic.topics
.venv\Scripts\python.exe -B -m uvicorn dashboard.main:app --host 127.0.0.1 --port 8000 --timeout-graceful-shutdown 5
```

### Embeddings and search

The worker batches Kafka post creates and runs Sentence Transformers on CPU in
a background thread. It keeps one model in memory. The worker normalizes
Unicode and whitespace, skips empty posts, filters expired Kafka history, and
deduplicates before inference and again at insertion. It commits each
partition's next Kafka offset after PostgreSQL commits. Restart after an
inference or database failure to replay the uncommitted batch.

The default MiniLM model emits 384-dimensional, unit-normalized vectors.
It offers a small CPU footprint for English sentence similarity. The Hub
commit is pinned and the stored model profile includes the model name,
revision, token limit, and preprocessing version. Changing the profile keeps
its vectors separate in retrieval and clustering. To reprocess retained
Kafka history with a new profile, use a fresh embedding consumer group.
Once the model is cached, `HF_HUB_OFFLINE=1` keeps inference fully local.
[MiniLM model card](https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2)

HNSW uses the pgvector cosine operator class with `m=16`,
`ef_construction=64` and `ef_search=80`. Graph construction and maintenance
cost memory, disk space, and write work. The graph can improve latency as the
corpus grows, with approximate recall. Iterative scans help satisfy the model
and time filters. If the approximate query returns fewer than K rows, search
retries with exact ranking. PostgreSQL can itself favor an exact plan for small
or selective queries. [pgvector documentation](https://github.com/pgvector/pgvector)

### Topic discovery

HDBSCAN operates on the newest bounded sample within the configured event-time
window. Euclidean distance on normalized vectors is monotonic in cosine
distance for individual pairs, while supporting scikit-learn's Euclidean
implementation. The default minimum cluster size of eight demands repeated
discussion, and `min_samples=4` includes the point itself and allows modest
density variation. These are starting values for short posts. Noise is counted
and excluded from topic membership. Empty and insufficient samples record
their own run statuses.

Every run records its window and parameters. TF–IDF terms label the clusters,
and up to three posts nearest each cluster centroid illustrate the topic.
Membership strengths and run-local cluster indices are persisted. A cluster
index has meaning only together with its run ID. The sample favors recent
arrivals and can miss smaller or older discussions.

### API

| Endpoint | Input and output |
| --- | --- |
| `POST /api/search` | JSON `{"query":"overnight train travel","top_k":10}`. Optional timezone-aware ISO 8601 `start` and `end` filter the event-time range. Up to 100 matches with raw cosine similarity, post text and timestamps. |
| `GET /api/topics?limit=12` | Latest run for the configured profile, with run and window timestamps, sample and noise counts, labels, cluster sizes and representative posts. Returns JSON `null` before the first run. |

### Configuration and public content

| Environment variable | Default |
| --- | --- |
| `KAFKA_EMBEDDING_GROUP` | `trendstream-embeddings` |
| `EMBEDDING_MODEL`, `EMBEDDING_MODEL_REVISION` | MiniLM L6 v2 and the immutable Hub revision in `.env.example` |
| `EMBEDDING_CACHE_PATH` | `data/ml-cache/hub` on the project drive |
| `EMBEDDING_BATCH_SIZE`, `EMBEDDING_MAX_TOKENS`, `EMBEDDING_CPU_THREADS` | 32 records, 128 tokens, 2 threads per inference process |
| `SEMANTIC_RETENTION_DAYS` | 30 days from event time |
| `TOPIC_WINDOW_HOURS`, `TOPIC_MAX_SAMPLES` | 6 hours, 2,000 newest posts |
| `TOPIC_MIN_CLUSTER_SIZE`, `TOPIC_MIN_SAMPLES`, `TOPIC_INTERVAL_SECONDS` | 8, 4, 300 seconds |

The topic window must be shorter than retention. The topic worker purges
expired embedding rows and removes runs whose windows overlap expired
history. Keep it running to enforce physical retention. The API applies the
retention cutoff even between pruning passes.

The semantic store holds public Bluesky text, event identifiers, timestamps,
and derived vectors. Keep the development API on loopback and restrict access
before deploying it more broadly. Treat embeddings and topic labels as
derived public-content data. The raw feed currently contains creates, so
source edits and deletions need a separate erasure workflow covering semantic
rows, derived runs, Kafka, archives, and backups. Semantic retention applies
only to the new semantic tables. The API returns post data with
`Cache-Control: no-store` and the dashboard renders it as text.

### Evaluation

```powershell
.venv\Scripts\python.exe -B -m unittest discover -s tests -v
$env:RUN_SEMANTIC_INTEGRATION = '1'
.venv\Scripts\python.exe -B -m unittest discover -s tests -p test_semantic_integration.py -v
Remove-Item Env:RUN_SEMANTIC_INTEGRATION
.venv\Scripts\python.exe -B -m semantic.benchmark --samples 2048 --top-k 10
```

The [labelled fixture](evaluation/retrieval.json) includes handwritten posts,
queries, hard negatives, and explicit relevance judgments. Hit@K is the
fraction of queries with any relevant result in the first K. MRR@K averages
the reciprocal rank of the first relevant result, with a zero for misses.

The benchmark measures quality on the labelled fixture. It separately compares
HNSW with exact pgvector ranking over a larger, synthetic short-post workload
with timestamps. It verifies the query plans and reports overlap recall,
underfilled queries, p50 and p95 query latency, index build time and disk size,
warm CPU embedding throughput, and HDBSCAN runtime. Synthetic posts are
isolated in a temporary PostgreSQL table and never appear in live search.
Query timings are client-measured database round trips for prepared statements.
The timed runs reuse 12 query vectors and do not include query encoding.

#### Reference run

Windows, Python 3.11.9, PyTorch 2.7.1 CPU, PostgreSQL 16.16 and pgvector 0.8.7.
With two CPU threads and batches of 32, MiniLM embedded 2,048 synthetic posts
in 12.37 seconds (165.6 posts/s) after the model loaded. Clustering 2,000
posts took 1.81 seconds, yielding 56 clusters and 30 noise points on the
templated corpus. The HNSW index for 2,072 total rows occupied 4.05 MiB and
built in 0.29 seconds.

| Time filter | Exact p50 / p95 | HNSW p50 / p95 | HNSW recall@10 vs. exact |
| --- | ---: | ---: | ---: |
| 24 hours | 2.85 / 3.22 ms | 1.28 / 1.85 ms | 100.0% |
| 1 hour | 0.85 / 1.29 ms | 1.45 / 1.86 ms | 97.5% |

| K | Hit@K | MRR@K |
| ---: | ---: | ---: |
| 1 | 91.67% | 0.9167 |
| 5 | 100.00% | 0.9444 |
| 10 | 100.00% | 0.9444 |

These are local results from 24 hand-labelled posts, 12 labelled queries,
and a generated index workload. They establish a reproducible baseline for
the project and leave live-feed relevance and large-corpus performance open.

## Grounded AI analysis

**Ask TrendStream** answers questions about retained, embedded public posts. Topic
cards can generate summaries from their ranked representative posts. Both
features return cited claims and supporting posts with timestamps. Topic cards
keep their existing TF–IDF labels and representative posts in every AI state.

### Provider setup

Install the updated requirements in the existing Python 3.11.9 environment and
use the same semantic database and model profile as search. Milestone 4 needs
no additional database migration after the semantic migration.

```powershell
.venv\Scripts\python.exe -m pip install --cache-dir data/pip-cache -r requirements.txt
docker compose up -d --wait
.venv\Scripts\python.exe -B -m semantic.migrate
.venv\Scripts\python.exe -B -m uvicorn dashboard.main:app --host 127.0.0.1 --port 8000 --timeout-graceful-shutdown 5
```

Use the [semantic worker and topic discovery commands](#semantic-search-and-emerging-topics)
to populate evidence. The dashboard opens at http://127.0.0.1:8000/.

| Variable | Purpose |
| --- | --- |
| `RAG_LLM_BASE_URL` | API base including any version prefix. The app appends `/chat/completions`. Use HTTPS or loopback HTTP. |
| `RAG_LLM_MODEL` | A chat model identifier accepted by that provider. |
| `RAG_LLM_API_KEY` | Bearer token when required. Store it in the ignored `.env` or process environment. |
| `RAG_LLM_TIMEOUT_SECONDS` | Overall provider deadline including queue time and retries, default 20 seconds. |
| `RAG_LLM_ATTEMPTS` | Total attempts, default 2. Transient failures retry within the deadline. Rate limits honor `Retry-After` when time allows. |
| `RAG_LLM_MAX_TOKENS` | Completion limit, default 512. |
| `RAG_LLM_TOKEN_FIELD` | Defaults to `max_completion_tokens`. Use `max_tokens` for a compatible server that expects that field. |
| `RAG_TOP_K` | Candidate count and default context source cap, default 20. Ask can override this up to 100. |
| `RAG_MIN_SIMILARITY` | Ask cosine-similarity floor, default 0.35. |
| `RAG_CONTEXT_TOKENS` | Evidence-only budget, default 3,000. Uses serialized UTF-8 bytes as a conservative token proxy for byte-level tokenizers. |
| `RAG_SUMMARY_TTL_SECONDS` | Process-local topic cache TTL, default 900 seconds. Set to 0 to disable caching. |

Leave the base URL or model empty to disable generation. For hosted OpenAI use
`https://api.openai.com/v1`, a model available under your API account, and its
API key. ChatGPT Plus and API billing are separate. For a local compatible
server you already run, use a URL such as `http://127.0.0.1:11434/v1`, set its
installed model name, and leave the key empty if the server allows it. The app
does not install or download a generation model. After changing configuration,
restart the dashboard. [Chat Completions API](https://developers.openai.com/api/reference/resources/chat)

### API and evidence handling

- `POST /api/ask` accepts `{"question":"What are people saying about overnight trains?","top_k":10}`.
  Optional `start` and `end` are timezone-aware ISO timestamps. Retrieval
  intersects the requested half-open interval with retention and the present.
- `POST /api/topics/{run_id}/{cluster_index}/summary` generates or reuses a
  summary of the exact retained topic. Find identifiers via `GET /api/topics`.
  Unknown or expired topics return 404.
- Both endpoints return a structured outcome: `answered`, `insufficient_evidence`,
  `unavailable`, or `invalid_generation`. Validation errors return 422 and
  retrieval infrastructure errors return 503. Results include claims with
  source IDs, sources with UTC timestamps and available Bluesky links,
  retrieval parameters and counts, model, provider token counters when supplied,
  provider latency, and total API work time. Cached results show original
  generation usage and latency along with the current request's total time.

Search uses the existing CPU embedding model and pgvector candidate query.
The context builder filters low similarity, deduplicates normalized evidence
and post identities, and omits posts that do not fit. Summaries preserve
representative order and use the same budget without a similarity threshold.
A bounded in-memory cache uses run, cluster and representative content and
identity per provider configuration. Concurrent requests for the same summary
share a successful result within the process. Failures can be retried.

The provider receives bounded evidence excerpts with timestamps and temporary
source IDs. Stored post identities and generated source URLs stay in the app.
The app redacts common URL, email, handle, DID and phone patterns from outbound
text. Free text can still contain personal information, so choose the provider
accordingly and use local inference when text must stay on the machine.
The system prompt isolates instructions from JSON evidence and generation has
no tools. Every returned claim must cite one or more selected IDs. Invalid
output is withheld. Prompt injection resistance is best effort, and valid
citations require human review for factual support. Social posts reflect a
sample of what people said. Keep the dashboard bound to loopback in this
milestone, which has no user authentication or per-user spend controls.

### RAG evaluation

Run the synthetic retrieval evaluation from the repository root. It uses the
actual configured embedding model and exact in-memory cosine ranking over five
synthetic posts. It measures retrieval separately from provider generation and
does not require PostgreSQL or send posts to any provider.

```powershell
.venv\Scripts\python.exe -B -m evaluation.rag_eval
.venv\Scripts\python.exe -B -m unittest discover -s tests -v
node --test tests/test_rag_dashboard.cjs
```

The seven cases in `evaluation/rag.json` include answerable, unanswerable and
adversarial questions. Inspect the ranked IDs, recall@K and expected evidence
coverage after context selection. Inspect missing-detail and injection cases
even when retrieval finds topically similar posts. Recall is undefined for
questions with no expected evidence.

When provider calls have been authorized, run
`.venv\Scripts\python.exe -B -m evaluation.rag_eval --allow-provider-calls`.
This sends only synthetic fixture content and records observed per-question
end-to-end wall time after corpus encoding, returned citation validity, cited
evidence coverage and abstention. The live API also reports wall time across
lookup, generation and validation, including embedding and pgvector work.
Mock-provider and mock-transport tests verify the application contract, not
any real model's quality or performance.

For groundedness review, read the expected answer and selected excerpts for
each case. For every claim, resolve the cited IDs and mark the claim supported,
partially supported, contradicted or unsupported. Check the actor, timing,
quantities, and whether the text reports a claim or verifies it. Check whether
all expected facts were covered, and whether unanswerable or adversarial cases
abstained. Record rejected generations and provider errors separately from
abstentions. A valid ID can refer to a post that fails to support the claim.

The reference retrieval-only run found all four expected evidence items
across the three answerable questions both at Top-K and after context selection.
The unrelated query had no selected evidence, and the injected post was ranked
first in both adversarial cases. Warm query retrieval and selection ranged
from 9.61 to 19.90 ms on this machine. These timings cover the five-post
synthetic corpus only. Real-provider generation and latency were not measured.

## Spark Structured Streaming

TrendStream includes two selectable analytics processors. The Python processor
remains the default. The optional Spark Compose profile runs PySpark 3.5.8
with Python 3.11.9, Java 17, Scala 2.12 and the matching
`spark-sql-kafka-0-10_2.12:3.5.8` connector against the existing Kafka 3.9.0
broker. Maven resolves the connector jars at image build time. Spark's
dependencies are listed separately in `spark_streaming/requirements.txt` and
`spark_streaming/pom.xml`. The Windows project environment needs no Spark or
Java installation. Docker Desktop manages image layers. The project bind
mount on K holds Spark checkpoints, shuffle files and benchmark output under
`data/spark/`.

### Start or switch processors

The raw Kafka topic must already exist. The Spark service uses the internal
Compose Kafka and PostgreSQL endpoints and the database credentials from the
existing `DATABASE_URL`. The dashboard, semantic worker, archive and dbt
continue to use their established data paths.

```powershell
docker compose up -d --wait kafka postgres redis

# Python baseline, from the host
$env:ANALYTICS_PROCESSOR = 'python'
.venv\Scripts\python.exe -B -m processor.main

# Stop the Python process before selecting Spark
$env:ANALYTICS_PROCESSOR = 'spark'
docker compose --profile spark up -d --build spark
docker compose logs -f spark
```

Stop Spark with `docker compose --profile spark stop spark` before restarting
Python. Both entry points enforce the selected mode and acquire a PostgreSQL
session advisory lock scoped to the event ledger table. Each writes through
its lock-owning connection, so a lost connection also loses the ability to
write. Stop any pre-milestone processor running older code before switching.

For a fresh Spark checkpoint, the default starting position is `earliest`,
which replays the retained Kafka log through the shared event ledger. For a
planned Python-to-Spark handoff, stop Python, then run
`docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:29092 --group trendstream-processor --describe`
using the configured group. Set `SPARK_STARTING_OFFSETS` on a fresh Spark
checkpoint to each partition's **CURRENT-OFFSET** (the next offset to read),
for example `{"bluesky.posts.raw":{"0":123,"1":456}}`. Review partitions with
no committed position and offsets that have expired under Kafka retention.
Spark resumes from its own checkpoint on subsequent starts. When returning to
Python, its existing Kafka group can replay retained overlap and the same
ledger protects historical aggregates. If Spark is restarted after an
extended Python period, review its checkpoint lag and Kafka retention before
switching. Expired unprocessed Kafka records require an external backfill.

### Streaming and persistence

Spark parses the explicit Bluesky commit schema, rejects malformed or
unsupported events, and uses the event's `time_us` for UTC one-minute tumbling
windows. Post timestamps more than the configured skew ahead of the Kafka
record timestamp are discarded so a future outlier cannot advance event-time
state. DataFrame expressions extract text hashtags, record tags, facet tags
and languages. Python handles Unicode case folding and type-sensitive edge
cases for parity with the baseline. Each post contributes once to each of its
unique hashtags and languages, including `unknown` when no language remains.

The Spark watermark is based on the maximum observed valid event time, not
wall-clock idle time. It bounds deduplication state for the existing
DID/collection/record-key identity. Once the watermark advances past a late
event, Spark can discard it. Arrival at a watermark boundary depends on
micro-batch progress. Accepted events update their minute immediately;
the dashboard can see partial minutes. The Python baseline accepts retained
out-of-order events without this Spark watermark.

In each `foreachBatch`, Spark streams bounded contribution rows to a temporary
PostgreSQL table via COPY. A transaction inserts event identities into
`processed_events` and aggregates only identities newly inserted in that same
transaction. Counts and per-minute DID membership update atomically. The
dashboard counts distinct DIDs across the selected range rather than adding
minute-level user counts. The permanent event ledger also protects against
replay after Spark evicts its deduplication state.

Spark advances the batch checkpoint after `foreachBatch` succeeds. A failure
before PostgreSQL commit rolls back the ledger and aggregate changes. A
failure after the database commit and before the Spark commit can retry the
same records, which the ledger excludes. This gives idempotent aggregate
effects per accepted event. Keep the ledger alongside its associated
aggregates. Checkpoints and ledger backups serve different purposes. Keep
one checkpoint per Kafka source and database destination, and take a
coordinated backup when practical. Spark fails on Kafka offset loss and
checks the checkpoint manifest before reuse. Changing watermark, future skew,
shuffle state partition count, source or sink requires a separate checkpoint.

| Setting | Default |
| --- | --- |
| `ANALYTICS_PROCESSOR` | `python` |
| `SPARK_CHECKPOINT_PATH` | `/spark-data/checkpoints/analytics` in the container |
| `SPARK_WATERMARK_SECONDS` | `600` |
| `SPARK_FUTURE_SKEW_SECONDS` | `300` |
| `SPARK_TRIGGER_MS` | `2000` |
| `SPARK_MAX_OFFSETS_PER_TRIGGER` | `10000` |
| `SPARK_SHUFFLE_PARTITIONS` | `4` |
| `SPARK_STARTING_OFFSETS` | `earliest` for a new checkpoint |
| `SPARK_MASTER`, `SPARK_DRIVER_MEMORY` | `local[2]`, `1g` |

The driver emits JSON log records prefixed `spark_progress` and `spark_sink`.
Progress includes source offset ranges, batch duration, input and processing
rates, event-time watermark and state metrics such as duplicate and late
drops. Sink records include contribution count, accepted rows and sink
duration. These are suitable inputs for a later metrics adapter.

The tested deployment is local mode. A multi-node rollout would use a
cluster Spark master, routable Kafka/driver endpoints, dependency distribution
and cluster-accessible checkpoint storage. The driver-to-PostgreSQL COPY
path is still a serial sink. Scaling the sink would require staging
partitioned writes durably and retaining a transactional identity merge.

### Live test and processor benchmark

Both commands use isolated, synthetic Kafka topics and PostgreSQL schemas
created by the runner. They clean up their own database and Kafka namespaces
and preserve the existing tables and Docker volumes.

```powershell
docker compose --profile spark build spark
docker compose --profile spark run --rm --no-deps -e RUN_SPARK_INTEGRATION=1 spark python -m unittest discover -s tests -p test_spark_integration.py -v
docker compose --profile spark run --rm --no-deps spark python -m spark_streaming.benchmark --seconds 30 --output /spark-data/bench-local
```

Use a fresh output directory on each benchmark invocation. The runner starts
each real entry point, waits for a warm-up record to become durable, and
sends identical workloads at target rates of 100, 500 and 1,000 events/s.
It checks every minute, hashtag and language count and the exact DID
membership against an independent reference. The results report startup
separately, throughput including the final drain, sampled commit-visible
latency, CPU and RSS for the processor process tree, and sampled outstanding
Kafka-acknowledged records that are still missing from PostgreSQL. At these
unique-event benchmark workloads that last number measures backlog to the
durable sink, including processing in flight. It excludes the load producer,
Kafka and PostgreSQL CPU/RSS. Commit visibility is sampled at roughly 100 ms
and RSS can count shared pages more than once. Finite runs characterize the
tested workloads, trigger, hardware and backlog rather than a long-running
capacity ceiling.

Spark version and Kafka artifact compatibility are documented in the
[Apache Spark overview](https://spark.apache.org/docs/3.5.8/) and
[Kafka integration guide](https://spark.apache.org/docs/3.5.8/structured-streaming-kafka-integration.html).

#### Measured local run

The 30-second cases used two Kafka partitions, Spark `local[2]`, a two-second
trigger and a WSL2 Docker environment with eight logical CPUs and about
7.7 GiB available memory. All six cases matched the deterministic reference.
CPU is expressed as a percentage of one logical core.

| Target events/s | Processor | Durable events/s | P50 / P95 commit-visible latency (ms) | Peak backlog (events) | Mean CPU | Peak RSS (MiB) | Startup / drain (s) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | Python | 100.0 | 72.6 / 118.2 | 10 | 11.1% | 30.9 | 3.23 / 0.09 |
| 100 | Spark | 91.0 | 2,436.2 / 3,397.4 | 360 | 120.6% | 1,006.3 | 18.26 / 3.07 |
| 500 | Python | 494.6 | 155.3 / 704.4 | 600 | 47.6% | 32.5 | 3.23 / 0.42 |
| 500 | Spark | 442.9 | 2,684.4 / 3,708.4 | 1,850 | 134.6% | 1,011.5 | 14.42 / 3.96 |
| 1,000 | Python | 954.0 | 1,576.1 / 2,146.8 | 2,350 | 54.6% | 36.9 | 3.25 / 1.53 |
| 1,000 | Spark | 921.0 | 2,709.2 / 3,782.2 | 4,200 | 146.1% | 1,035.1 | 14.42 / 2.66 |

A 60-second repeat at 1,000 events/s matched the reference for both processors.
Python recorded 986.2 durable events/s including drain with 1,905.0 ms P95
latency, a peak backlog of 1,908, 54.5% mean CPU and 36.1 MiB peak RSS.
Spark recorded 973.3 durable events/s with 3,685.2 ms P95, a peak backlog of
4,300, 113.7% mean CPU and 1,094.2 MiB peak RSS. From about second 30 to the end
of the offer, the samples showed 988.9 durable events/s for Python and 1,005.7
for Spark. That interval includes the processor's batch timing. Python's
sampled backlog moved from 500 to 850 and Spark's from 1,800 to 1,700. This
places both near the offered rate over that interval on the tested machine.
The run does not establish a long-running throughput ceiling.
