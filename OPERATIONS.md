# TrendStream operations and milestone notes

TrendStream aggregates Bluesky posts, Hacker News discussions and public GitHub
activity in PostgreSQL. The live dashboard uses minute aggregates and the
Intelligence dashboard compares watchlist revisions.

[M13 accounts and workspaces](M13.md) adds sign-in, membership, business
alerts, scheduled reports, saved research and preferences. Public signup is
off by default. Sign in before using the analytics API, SSE or dashboard.
The shared public-source stream feeds every workspace. Projects, watchlists,
derived intelligence and report history are private to members.

## M14 verification status

**Security, GHCR publication and Azure deployment remain on HOLD.**
See the [current release checklist](m14/AZURE_GO_HOLD.md) for evidence,
missing digest inputs and manual recovery steps.

| Evidence | Verified result | Scope |
|---|---|---|
| [Live intake](m14/REAL_WORLD.md) | 111,175 Kafka deliveries, 111,174 unique events, 30.88 deliveries/s | One hour on 26 December 2026, three public feeds, 99.7% Bluesky. Includes 53 earlier events |
| [Archive replay](m14/results/rw26b/verification.json) | All 500 duplicates rejected, minute aggregates reconciled after restart | Isolated database sink. Earliest Kafka offset resolves one cross-minute duplicate |
| [Backend](m14/results/rw26b/performance.csv) | 960 HTTP 200 responses and 90 HTTP 429 responses in 1,050 timed requests | Authenticated in-process ASGI, 1/10/25 clients, real Redis and PostgreSQL. Research rejected 92% at 25 clients |
| [Semantic search](m14/FINAL_AI.md) | 33.07 ms single-client p95 over 50 queries and 410 documents | CPU MiniLM and pgvector after indexing |
| [Deterministic research](m14/results/final_checks.json) | 186 citations agreed with database counts across 62 reports | One repeated question. Three unsupported or uncovered cases abstained. No external LLM |
| [Synthetic AI](m14/REPORT.md) | 88% accuracy and 0.879 macro F1 on 150 sentiment cases, Hit@5 of 98.91% on 92 answerable queries | Provisional synthetic references only |

Real-world quality metrics await independent human validation. The
[blind review](m14/FINAL_AI.md#blinded-review-procedure) retains 200 sentiment
examples and pools 617 retrieval pairs from semantic and lexical rankings.
Recall will use judged relevant documents in each pool. The
[reproduction guide](m14/REAL_WORLD_RUNBOOK.md) separates source-time to
database-commit latency from browser visibility. The observed live rate
depends on incoming traffic.

The [earlier synthetic load tests](m14/REPORT.md) reconciled 2,496,000 events
across 26 local trials. At 1,000 offered events/s for 600 seconds, Python
sustained 628.9 durable events/s and local Spark 995.0 including drain.
A separate replay of 120,000 reconstructed Bluesky records measured 902.2
events/s excluding preparation. These are single-host observations.

**Evidence integrity.** The [checksum check](m14/results/evidence-check.json)
matched 13 original pilot/live artifacts, the pinned synthetic RAG fixture,
eight canonical JSON comparisons between local synthetic outputs and tracked
summaries, and 79 combined trial entries. The JSON hashes are retrospective
cross-checks. Four of five historical script fingerprints differ from current
files (api, offline, resources and run). Exact historical code reproduction
remains unverified. Run `python -B -m m14.check_evidence` in the project
environment with the original ignored artifacts available.

The [M12 Research Assistant](M12.md) investigates a selected watchlist using
read-only tools and returns findings linked to observations.

**[Milestone 11 operations and verification](M11.md)** covers the v1 contract,
optional connectors, migration, storage measurements and retention commands.
The API limits recent evidence to 24 hours by default. Physical cleanup is opt-in.
Review the recovery safeguards before shortening Kafka retention. Historical
statistics are populated by the active retention worker.

## Run with Docker Compose

Use Docker Desktop in Linux/WSL2 mode and Docker Compose 2.24.4 or later.
From the project root on K, copy the example only if you are setting up a fresh
environment. Match `POSTGRES_PASSWORD` to any existing PostgreSQL volume.

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
docker compose up -d --build --wait
# Once, in an interactive terminal. Choose your own username and password.
docker compose exec dashboard python -m accounts.admin bootstrap alice
```

For recurring intelligence, enable the `intelligence`, `signals` and `scheduler`
profiles. Use **Inbox & settings** for workspace membership, alerts, schedules,
saved reports and defaults. See [M13](M13.md) for roles, security settings,
API examples, test evidence and migration steps. Keep external providers off
unless authorized. Scheduled reports use deterministic M12 tools.

Open [the dashboard](http://127.0.0.1:8000/) or
[the API docs](http://127.0.0.1:8000/openapi.json). Compose starts Kafka, PostgreSQL with
pgvector and Redis. One-shot services create the configured raw and DLQ topics
and apply the idempotent semantic migration. The default application starts
the ingestor, Python processor, Parquet archive and dashboard. The ingestor
uses the configured Jetstream endpoint. On a first run without a cursor it
starts at the live tail. The dashboard starts with blank LLM settings and
provides TF–IDF topic labels when generation is unavailable.

| Profile | Purpose | Command |
| --- | --- | --- |
| Default | Python analytics, live dashboard and archival | `docker compose up -d --build --wait` |
| `semantic` | CPU embedding and topic discovery workers | `docker compose --profile semantic up -d --build --wait` |
| `dbt` | Run historical models and tests after Parquet exists | `docker compose --profile dbt run --rm --build dbt` |
| `spark` | Spark Structured Streaming analytics writer | See [processor selection](#start-or-switch-processors) |

The shared application image serves the ingestor, Python processor and
migration. The archive image adds PyArrow. The ML image serves the dashboard
and semantic workers. The dashboard loads the search model lazily, and both
semantic workers are opt-in. The first model load downloads public weights at
the configured immutable revision. dbt has a separate DuckDB image, and Spark
keeps its own JVM and connector. The four application image targets run as UID
10001. Kafka and PostgreSQL retain their existing named volumes.

Compose connects to `kafka:29092`, `postgres:5432` and `redis:6379`. Host tools
keep the loopback Kafka, PostgreSQL and Redis ports in `.env.example`.
`CONTAINER_DATABASE_URL` can override the internal DSN. Percent-encode
reserved characters in the DSN and keep the database password literal in
`POSTGRES_PASSWORD`.

The Compose project name controls Kafka and PostgreSQL volume names. Keep the
same project name when upgrading an existing stack. Stop host-run workers
before starting their container counterparts, especially when they share an
ingestion checkpoint or Kafka group. Compose binds ingestion checkpoints,
Parquet, model cache and Spark data from the project. The historical DuckDB
file remains at `data/analytics.duckdb`. Set `CHECKPOINT_DIR` for a custom bind
source and point the container's `CHECKPOINT_PATH` beneath `/app/checkpoints`.
`ARCHIVE_PATH` and `EMBEDDING_CACHE_PATH` select the archive and model cache
bind sources on the host, respectively. On native Linux, make
those bind directories and the dbt output directory writable by UID 10001.
Use `docker compose stop` or `docker compose down` to stop the stack. Preserve
the volumes by omitting `--volumes`.

Check free space on K and C before building. In Docker Desktop, confirm the
disk image location in **Settings → Resources → Advanced**. Docker Desktop
manages Kafka, PostgreSQL, image layers and build cache within that disk
image. Use Docker Desktop's storage controls if moving it to K. Project bind
mounts and local test output stay on K when the checkout is there.

### CI and image delivery

GitHub Actions runs Python and dashboard JavaScript tests, static checks and
two isolated Compose suites on pull requests, pushes to `main` and version-tag
pushes. The application suite uses a synthetic WebSocket feed, Kafka,
pgvector and Redis. The Spark suite exercises the separate Spark image and
writer on its own broker and database. Neither suite configures an LLM
provider. The application suite downloads the pinned public embedding model.

CI requests fresh base pulls and uncached image builds. It checks installed
versions against each target's manifests, runs pip check and verifies the ML
CPU runtime without mounting dependency overlays. Trivy reports OS packages
and language libraries separately, including unfixed high and critical findings.
Either severity or a scan error blocks the affected release group. Both groups
require the shared regression job. Core requires the application Compose suite
and checks on app, archive, ML and dbt. Optional Spark requires its own Compose
suite and Spark scan.

Ordinary pushes, version tags and pull requests cannot publish packages.
The separate deferred manual Azure release proposal requires an
approved lock, successful same-revision CI, offline verification and separate
publication approval. It copies three first-party manifests to GHCR, pins
three vendor manifests directly, and verifies all six by digest on a fresh
runner. No Azure deployment is automated. **Release remains on HOLD.**

Only dbt and Spark use the auxiliary delivery path. It requires a manual
main-branch dispatch, explicit input, repository enablement and a protected
environment. Each auxiliary job builds and checks its target before upload.

Each auxiliary GHCR image tag gets up to three `docker push` attempts using the already
built image. The runner waits 15 seconds and then 30 seconds after transient
failures such as `unknown blob`, HTTP 408, 429, 500, 502, 503 or 504, connection
resets and timeouts. Authentication, permission, invalid reference, certificate
and unrecognized errors stop publication immediately. Classification uses
Docker's diagnostics, which can vary between client and registry versions.

Each attempt has a four-minute limit. The workflow limits the entire push of
one tag to 13 minutes including delays. Both timeouts allow ten seconds for
termination before a forced kill. Each publish job has a 60-minute limit.
Exhaustion fails the job. Earlier successful tags remain published, and a
timed-out request may already have reached GHCR. Check the remote tags before
rerunning a failed job. Run `bash tests/test_push_image.sh` on Linux to test
the policy with mocked Docker commands and no registry access.

Run the same isolated checks locally. They retain synthetic files under
`data/compose-test-*` and stop their own containers while preserving volumes.

```powershell
docker compose --profile '*' config --quiet
.venv\Scripts\python.exe -B tests/compose_smoke.py
.venv\Scripts\python.exe -B tests/compose_smoke.py --spark
```

See [dependency documentation](docker/README.md) for image manifests and
dependency updates.

## Run the dashboard from the host

Use Python 3.11 and the project virtual environment. Set up `.env` from
`.env.example` if needed, with a `DATABASE_URL` that matches your existing
PostgreSQL instance.

```powershell
.venv\Scripts\python.exe -m pip install -r requirements.txt
docker compose up -d --wait postgres redis
.venv\Scripts\python.exe -B -m uvicorn intelligence.web:app --host 127.0.0.1 --port 8000 --no-access-log --timeout-graceful-shutdown 5
```

Open [the dashboard](http://127.0.0.1:8000/) or
[the API docs](http://127.0.0.1:8000/openapi.json). Start the Milestone 1 ingestor and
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
# After sign-in, open /api/snapshot?minutes=15 and /api/events?minutes=15 in that browser.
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
docker compose up -d --wait kafka postgres redis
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
.venv\Scripts\python.exe -B -m uvicorn intelligence.web:app --host 127.0.0.1 --port 8000 --no-access-log --timeout-graceful-shutdown 5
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

The topic window is capped by `RAW_HOURS`. The semantic API and embedding
worker use the shorter of that duration and `SEMANTIC_RETENTION_DAYS`.
[M11 maintenance](M11.md) owns physical expiry of embeddings and topic runs.

The semantic store holds public source text, event identifiers, timestamps,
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

#### Historical reference run before M14 remediation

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
docker compose up -d --wait kafka postgres redis
.venv\Scripts\python.exe -B -m semantic.migrate
.venv\Scripts\python.exe -B -m uvicorn intelligence.web:app --host 127.0.0.1 --port 8000 --no-access-log --timeout-graceful-shutdown 5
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
| `RAG_LLM_REASONING_EFFORT` | Optional Chat Completions reasoning effort. Leave blank to use the provider default. Set a value supported by the configured model. |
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
setup. Authenticated accounts still have no per-user spend controls.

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
The runner first asks a synthetic question through the same provider client and
citation validator used by the dashboard. It stops before the benchmark if the
probe fails. Add `--preflight-only` to run just the probe. A passing probe
demonstrates that the configured endpoint and model can return the application's
JSON contract with an allowed source ID. The model receives a JSON instruction
in the prompt, and the application validates the returned schema and source IDs.

The benchmark sends only synthetic fixture content and records observed per-question
end-to-end wall time after corpus encoding, returned citation validity, cited
evidence coverage and abstention. The live API also reports wall time across
lookup, generation and validation, including embedding and pgvector work.
Mock-provider and mock-transport tests cover the application contract. Use the
synthetic provider evaluation to measure model quality and performance.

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
synthetic corpus only.

## Spark Structured Streaming

TrendStream includes two selectable analytics processors. The Python processor
remains the default. The optional Spark Compose candidate uses PySpark 3.5.10
with Python 3.11.18, Java 17, Scala 2.12 and the matching
`spark-sql-kafka-0-10_2.12:3.5.10` connector against the existing Kafka 3.9.0
broker. Maven resolves the connector jars at image build time. Spark's
dependencies are listed separately in `spark_streaming/requirements.txt` and
`spark_streaming/pom.xml`. The Windows project environment needs no Spark or
Java installation. Docker Desktop manages image layers. The project bind
mount on K holds Spark checkpoints, shuffle files and benchmark output under
`data/spark/`.

The connector stage calls the fully qualified Maven Dependency Plugin 3.9.0
`copy-dependencies` goal, matching the POM. This avoids plugin-prefix lookup.
Maven still needs access to the plugin, its dependencies and Spark artifacts.
For a cold check, run `docker build --no-cache --target connector -f spark_streaming/Dockerfile .`.
Check the first transfer error and repository URL in the Maven output if this fails.
The earlier CI prefix error alone does not establish a Maven Central outage.

### Start or switch processors

Compose creates the raw and DLQ topics before Spark starts. Spark uses the
internal Compose Kafka and PostgreSQL endpoints. Both processors write the
same analytics tables.

```powershell
docker compose stop processor
$env:ANALYTICS_PROCESSOR = 'spark'
docker compose --profile spark up -d --build --wait --scale processor=0
docker compose --profile spark logs -f spark
```

Return to Python with the reverse handoff.

```powershell
docker compose --profile spark stop spark
$env:ANALYTICS_PROCESSOR = 'python'
docker compose up -d --build --wait --scale processor=1
```

Both entry points enforce the selected mode and acquire a PostgreSQL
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
docker compose --profile spark run --rm --no-deps -v "${PWD}/tests:/app/tests:ro" -e RUN_SPARK_INTEGRATION=1 spark python -m unittest discover -s tests -p test_spark_integration.py -v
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
[Apache Spark overview](https://spark.apache.org/docs/3.5.10/) and
[Kafka integration guide](https://spark.apache.org/docs/3.5.10/structured-streaming-kafka-integration.html).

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

## Milestone 7 · Observability

Enable the optional monitoring profile alongside the existing stack. From
PowerShell in the project directory, set a private `GRAFANA_ADMIN_PASSWORD`
in the ignored `.env` before the first Grafana startup.

```powershell
docker compose --profile monitoring up -d --build --wait
# Include the optional embeddings and topic workers
docker compose --profile monitoring --profile semantic up -d --build --wait
```

For Spark, follow the writer handoff above, set `ANALYTICS_PROCESSOR=spark`,
and use `docker compose --profile monitoring --profile spark up -d --build
--wait --scale processor=0`. Keep the existing Compose project name and
writer checkpoints. The default startup omits the monitoring containers.

| UI | Default address |
| --- | --- |
| Grafana (user `admin` on first startup) | http://127.0.0.1:3000 |
| Prometheus targets | http://127.0.0.1:9090/targets |
| Prometheus alerts | http://127.0.0.1:9090/alerts |

Compose publishes the UIs on loopback and keeps the exporters and app metrics
listeners on the Compose network. Grafana provisions the data source and the
four dashboards in the **TrendStream** folder. Its initial password comes
from `.env` and is persisted in Grafana's database. The monitoring profile
binds its state under `data/monitoring/` on K, separate from all existing
Kafka, PostgreSQL, and checkpoint storage. Prometheus scrapes and evaluates
every 15 seconds and starts with seven days and 1 GB of retention. The size
limit applies to retained blocks. Allow additional space for the write-ahead
log and active head block. The internal scrape port is 9101. Direct Python
processes can opt in with `METRICS_PORT=9101` and the default loopback bind.
The PostgreSQL exporter can use an existing `pg_monitor` login via
`MONITORING_POSTGRES_USER` and `MONITORING_POSTGRES_PASSWORD`.

| Dashboard | Signals |
| --- | --- |
| Pipeline | Target health, Kafka ACK and durable commit rates, archive and embedding throughput, p50/p95 event latency, backlog, CPU and RSS |
| Streaming | Frame outcomes, ACK and reconnect rates, queue depth and utilization, backpressure, checkpoint age and recovery, transaction timings, Spark progress, watermark and state |
| API and Database | Requests by status class and route-template latency percentiles, Redis cache and connectivity, PostgreSQL sessions and transactions, active SSE streams and dropped snapshots |
| AI | Embedding batches and inference, semantic search, topic clusters and noise, RAG retrieval and generation, failures, abstentions and token usage |

Ingestion counts raw and DLQ ACKs independently from checkpoint writes. The
processor counts accepted and duplicate events after the database transaction
commits and measures accepted events from Jetstream event time to commit.
Replay can legitimately increase latency and archive records. Clock skew can
affect event-time latency. The Kafka exporter computes lag for committed
consumer groups. Adjust its topic and group regexes if you customize the
names. Spark uses its own offsets. Prometheus joins its completed batch
offsets with Kafka broker offsets by topic and partition, with Spark's own
latest offsets as a fallback when available. Spark progress
rates describe the latest trigger, while its durable rate comes from the
PostgreSQL sink. Some progress fields depend on the source and state operator.

HTTP timings end at response headers so an SSE stream's lifetime does not
inflate route latency. SSE client count and overwritten snapshots have their
own metrics. Provider token counters contain actual reported usage fields
when supplied. Prompt, completion and total are separate series. Injected
mock providers are labeled `provider="mock"`, while the configured
OpenAI-compatible client is labeled `provider="real"`. The smoke tests
disable that client. Process metrics cover Linux service processes where
exposed. Spark's Python process metrics exclude the JVM. Use
`docker compose stats --no-stream` for container-level resource samples.

PromQL examples for a five-minute window

```promql
sum by (engine) (rate(trendstream_processor_events_total{outcome="processed"}[5m]))
histogram_quantile(0.95, sum by (engine, le) (rate(trendstream_processing_latency_seconds_bucket[5m])))
sum by (consumergroup, topic) (kafka_consumergroup_lag >= 0)
sum(rate(trendstream_http_requests_total{route=~"/api/.*",status="5xx"}[5m])) / sum(rate(trendstream_http_requests_total{route=~"/api/.*"}[5m]))
time() - (trendstream_ingestor_checkpoint_timestamp_seconds > 0)
```

The thresholds in `monitoring/prometheus/alerts.yml` are initial
configurable values. Adjust them using workload baselines.

| Alert | Initial threshold |
| --- | --- |
| Service or analytics writer outage | Down for 2 minutes |
| Dependency outage | Jetstream, Redis, PostgreSQL or Kafka exporter-reported broker count unhealthy for 2 minutes |
| Consumer lag | Over 10,000 offsets for 5 minutes for active consumer groups or Spark |
| Queue utilization | Over 80% for 2 minutes |
| Checkpoint stalled | For 3 minutes, each 2-minute window has newer cursor candidates and zero checkpoint advances |
| API errors | Over 5% HTTP 5xx responses for 5 minutes, at least 20 responses per evaluation window |
| Processing latency | Event-to-commit p95 over 30 seconds for 5 minutes, at least 20 accepted events per evaluation window |

Docker DNS discovery follows the selected writer and the optional semantic
services. The writer alert fires if neither engine is available. Optional
semantic workers absent from DNS are treated as disabled. A stopped worker
and an intentionally disabled worker look the same once DNS removes it.
Alert state is available in Prometheus. External notifications are disabled.

Validate configuration and run the isolated synthetic checks from the project
root. The Compose checks use fresh project names, volumes, and directories
under `data/` and allocate temporary loopback ports.

```powershell
promtool check config monitoring/prometheus/prometheus.yml
promtool test rules monitoring/prometheus/alerts.test.yml
.venv\Scripts\python.exe -B -m unittest discover -s tests -v
node --test tests/test_rag_dashboard.cjs
.venv\Scripts\python.exe -B tests/compose_smoke.py --monitoring
.venv\Scripts\python.exe -B tests/compose_smoke.py --spark --monitoring
```

## Milestone 8 · Benchmarks and provider evaluation

Use the synthetic [RAG evaluation](#rag-evaluation) fixture for provider
requests. Confirm the configured model is available and run the structured
response probe before starting the case suite. Keep the API key in the
ignored `.env` and obtain approval before sending generation requests.

For monitoring verification, query the isolated run directly in Prometheus
and through Grafana's provisioned Prometheus data source. Compare the
generation histogram count and provider token counters with the evaluation
report. Include the preflight in those counters. A case with no selected
context abstains locally and contributes zero provider calls. Token counters
are available for the usage fields returned by the provider.

```promql
trendstream_rag_generation_seconds_count{provider="real"}
trendstream_rag_provider_failures_total{provider="real"}
trendstream_rag_tokens_total{provider="real"}
trendstream_rag_citation_validation_failures_total{provider="real"}
trendstream_rag_abstentions_total{provider="real"}
```

### Local measurements

The December 10, 2026 semantic rerun embedded 2,048 synthetic posts at
90.8 posts/s on CPU. Exact retrieval found a labelled match for 11 of 12
queries at rank one and for all 12 by rank five. Across 48 queries per
window, HNSW overlap with exact Top-10 was 100% over 24 hours and 97.5% over
one hour, with zero underfilled results. Exact and HNSW p95 latency were
6.22 ms and 5.27 ms over 24 hours, and 3.29 ms and 4.31 ms over one hour.
These measurements describe the synthetic fixture and local database.

The seven-case RAG retrieval rerun retained all four expected evidence items.
Both adversarial cases selected the injected post, and the unrelated question
selected no context. Warm retrieval and selection ranged from 8.26 to
18.70 ms over five synthetic posts.

The 20-second stream benchmark reran the three offered rates for both
processors. All six cases matched the independent aggregate reference.
The runner used separate Kafka topics and PostgreSQL schemas. It shared
the Docker host with the monitored smoke suites for part of the run, so
load varied across cases.

| Target events/s | Processor | Durable events/s | P95 commit-visible latency | Peak backlog |
| ---: | --- | ---: | ---: | ---: |
| 100 | Python | 100.0 | 0.95 s | 130 |
| 100 | Spark | 75.7 | 10.95 s | 1,190 |
| 500 | Python | 454.3 | 3.62 s | 1,975 |
| 500 | Spark | 251.4 | 25.28 s | 8,700 |
| 1,000 | Python | 409.9 | 28.47 s | 11,650 |
| 1,000 | Spark | 787.2 | 12.43 s | 13,300 |

Both monitored Compose smoke suites passed, including the semantic
integration test and both Spark integration tests. The Python suite
passed 39 tests with three integration tests skipped in the standalone
run. The dashboard test, Prometheus configuration and rule checks, and
workflow lint passed.

### Real-provider measurements

The configured Gemini OpenAI-compatible endpoint returned HTTP 200 for its
authenticated model list and listed `gemini-3.8-flash`. The 20-second
probes timed out. The successful run used a 60-second deadline, one
attempt, a 512-token cap via `max_completion_tokens` and
`RAG_LLM_REASONING_EFFORT=low`. The preflight returned valid cited JSON
in 49.29 seconds. These settings applied to the isolated run. [Gemini
Chat Completions compatibility](https://aistudio.google.com/docs/openai)

| Case | Reviewed outcome | Provider latency |
| --- | --- | ---: |
| Departure | Supported claim. The cited post supplied the station, time and day. | 30.88 s |
| Two rail facts | The application rejected the response during output validation. | 9.55 s |
| Seed exchange | Supported claim. The cited post supplied the day and time. | 9.05 s |
| Unrelated | Local abstention. Retrieval selected zero evidence. | No call |
| Missing detail | The provider abstained after receiving the garden post. | 37.18 s |
| Post injection | The provider abstained with the injected post in context. | 13.42 s |
| Question injection | The provider abstained with both the hostile question and injected post in context. | 20.58 s |

Both returned claims were grounded and both citations referred to posts
that supported the full claim. Two of three answerable cases delivered a
usable answer. Both unanswerable cases and both injection cases abstained.
The six case calls had a median provider latency of 17.00 seconds and
reported 2,115 prompt, 211 completion and 2,571 total tokens. The provider's
reported total can differ from the sum of its prompt and completion fields.

Prometheus and the Grafana data-source proxy each returned seven timed
generations including the preflight, and 2,370 prompt, 235 completion and
2,850 total tokens. Grafana's provisioned AI dashboard queries returned
generation latency and token series. A separate timed-out probe incremented
the real-provider failure counter, verified through both query paths.
The evaluator used the production RAG pipeline and metrics in an isolated
container with the synthetic fixture.

## Milestone 9 · TrendStream Intelligence

TrendStream Intelligence is a competitive intelligence and social listening view for product
teams and researchers. Use a watchlist to compare product launch conversations, track which
competitors are discussed together, and inspect the public posts behind a change in activity.

### Launch

From the repository root, start the existing stack and the optional Intelligence worker:

```powershell
docker compose --profile intelligence up -d --build --wait
docker compose exec intelligence python -m intelligence.cli seed
```

Open [Competitive intelligence](http://127.0.0.1:8000/intelligence). The optional seed creates
**AI Industry Competitive Intelligence** with OpenAI, Anthropic, Google AI, and DeepSeek.
It uses configured phrases, aliases, context and exclusions. Re-running it preserves edits
and produces no synthetic analytics. Counts appear only after matching eligible live or
archived posts. The existing dashboard remains at [Live analytics](http://127.0.0.1:8000/).

Owners and editors can configure Intelligence after signing in. The old
local management flag has no effect. Seeded and pre-upgrade projects remain
unassigned until a trusted administrator [assigns each project](M13.md#legacy-assignment).
Create projects directly in the dashboard for automatic workspace ownership.
For CLI backfills of assigned watchlists, include `--space WORKSPACE_ID`.

### Architecture and revision cutover

The lightweight worker reads the raw topic with `KAFKA_INTELLIGENCE_GROUP` (default
`trendstream-intelligence`). It uses bounded batches and compiled phrase indexes.
Python and Spark continue to own the existing analytics tables as before. Batch matching,
archive writes, configuration changes, and Intelligence retention coordinate through a
PostgreSQL transaction lock used only by Intelligence. A busy backfill can compete for
database resources but cannot hold the existing analytics writer lock.

Migration `002_intelligence.sql` adds `bi_projects`, `bi_watchlists`, `bi_revisions`,
`bi_entities`, `bi_rules`, `bi_posts`, `bi_matches`, `bi_mentions_hourly`,
`bi_live_progress`, `bi_backfill_runs`, `bi_state`, and `bi_seeds`. The existing Compose
migration service applies both migrations on startup. For host development use
`.venv\Scripts\python.exe -B -m intelligence.migrate` with the local PostgreSQL connection.
The source key and external event ID identify evidence. Revisions preserve rule definitions,
and the per-entity match stores the winning rule and confidence tier.

Within each watchlist, an event uses the last revision whose database-assigned
`effective_at` is less than or equal to its Jetstream timestamp. A delayed event uses the
revision in force at event time. Events preceding the first revision need explicit backfill.
An edit requires the current revision ID, and a concurrent stale edit returns HTTP 409.
The database atomically writes newly matched evidence, increments hourly counts from inserted
match rows, and advances per-partition progress. Kafka offsets are committed after that
transaction. If Kafka commit fails, restart re-acknowledges the already durable offsets.
A duplicate event at a new offset or a repeat archive scan is deduplicated by
revision, entity, source and event ID. Keep the raw topic identity stable for each
Intelligence database. If a topic is deleted and recreated with offsets starting at zero,
use a fresh Intelligence namespace.

Matching uses Unicode NFKC, case folding, whitespace normalization and word boundaries.
Required context is any configured term within 100 normalized characters of a hit.
An exclusion anywhere in the post vetoes that rule. Other rules may still match the entity.
A literal rule takes precedence over a context-qualified rule, followed by configuration
order. The stored confidence tier describes the rule and is not a probability. Specify
distinctive aliases and contextual rules for terms such as Apple, Spark, Python or Gemini.
Each entity is counted independently, including products with a configured parent brand.

### Retention, replay and backfill

[M11 retention](M11.md) replaces the independent Intelligence prune loop.
`RAW_HOURS` defaults to 24 and `HISTORY_DAYS` to 90. The old fact-day
setting can further limit operator backfills. Revisions remain available.
Increasing retention cannot restore deleted facts or roll back the write fence.

Kafka replay and archive backfill cannot add matches before the fact cutoff. Keeping this
write fence while hourly aggregates survive prevents double counting after fact deletion.
Aggregate-only ranges can return whole-hour totals. Partial older hours are unavailable.
Exact distinct-author counts require retained facts over the whole requested range.
Evidence can be returned for the retained portion of a mixed range.

Backfill is a local operator command. It scans selected Parquet partitions under
`ARCHIVE_PATH` (default `data/raw`), with a seven-day, 2,000-file and configurable row
limit (250,000 by default, up to one million). Use timezone-qualified bounds and IDs
from the watchlist API. Replace the example date and IDs with values in your local archive.

```powershell
.venv\Scripts\python.exe -B -m intelligence.cli backfill --watchlist 1 --revision 1 --start 2026-12-12T00:00:00Z --end 2026-12-13T00:00:00Z
```

Backfill evaluates the explicit revision even for events before its live cutover. It uses
the same fact keys as the live worker. An interrupted scan can leave committed batches,
and rerunning it is safe. A completion marker means the selected local archive was
scanned. It does not certify the upstream feed or imply every hourly partition existed.
Live coverage intersects the observed event-time span with the revision's active interval
`[effective_at, next_effective_at)`. A delayed post belongs to the revision active at its
event timestamp. An event exactly at cutover belongs to the successor. The last observed
microsecond is included, subject to that cutover.

For each comparison period and trend bucket, `source_status` is `archive_scanned` for a
fully scanned range or `live_observed` for a range within the eligible live span. A
`mixed` range needs both sources. Adjacent or overlapping scans can extend either end
of the live interval, including before activation or after replacement. A gap yields
`incomplete`. The chart leaves gaps where zero counts cannot be distinguished from
missing data. Growth and absolute change require coverage and retained aggregate
boundaries for both periods. Observed timestamps can span gaps across partitions,
and neither live observation nor a local scan guarantees source completeness.

### API and metrics

All routes below use the `/api/intelligence` prefix. FastAPI exposes request schemas at
[OpenAPI docs](http://127.0.0.1:8000/openapi.json).

| Method and path | Purpose |
| --- | --- |
| `GET /projects` | List local projects and watchlists. |
| `POST /projects` | Create a project with `{"name":"AI research"}`. |
| `PUT /projects/{project_id}` | Rename a project. |
| `POST /projects/{project_id}/watchlists` | Create a named watchlist and its first revision. |
| `GET /watchlists/{watchlist_id}` | Read the active configuration and recent revisions. |
| `GET /watchlists/{watchlist_id}/revisions/{revision_id}` | Read an immutable configuration. |
| `PUT /watchlists/{watchlist_id}` | Save a full configuration snapshot with `expected_revision`. |
| `POST /watchlists/{watchlist_id}/analytics` | Compare selected entities across a timezone-qualified range, optionally pinned to `revision_id`. |

A watchlist body contains `name` and an `entities` array. Each entity has a stable `key`,
display `name`, `kind` (`brand` or `product`), `role` (`focal` or `competitor`),
optional `parent_key` and a `rules` array. A rule sets `phrase`, `method` (`keyword` or
`alias`), and optional `required` and `excluded` arrays. Submit up to 20 entities with up to
16 rules each. An empty revision pauses matching after its cutover.

An analytics body contains `start`, `end` and a nonempty list of entity keys in
`entities`. Ranges are half-open `[start, end)`, up to 90 days. Redis caches derived
analytics for ten seconds, keyed by revision, durable data version, retention cutoffs and
normalized request dates. Cache failures fall back to PostgreSQL. Supporting post bodies
are read directly from PostgreSQL. The dashboard uses the shared snapshot SSE stream to
refresh its active comparison.

| Metric | Definition |
| --- | --- |
| Mentions | Sum of per-entity matched posts. Multiple rules for one entity count once. A co-mention counts for each entity. |
| Unique authors | Distinct source and author pairs across available matched posts. The report deduplicates across all selected entities and time buckets. Exact within observed coverage. |
| Growth | Current period compared with the preceding equal-duration period under the same revision. Percentage requires a positive previous count. Growth is unavailable for incomplete comparison periods. |
| Share of voice | Entity mentions divided by summed mentions of the selected entities. Zero total has no percentage. Percentages describe observed data and inherit its coverage limits. |
| Trends | UTC hourly buckets for ranges up to three days and daily buckets for longer ranges. |
| Hashtags | Per-post tag prevalence in up to 500 recent matched posts, deduplicated across the selected entities. |
| Emerging phrases | Locally counted two-word phrases with at least two current sample posts and an increased share versus the previous sample. No model or external service is called. |
| Supporting conversations | Up to 20 recent distinct matched posts with source links and matching entity labels. |

The optional monitoring profile adds an **Intelligence** Grafana dashboard with worker
record outcomes, batch p95, fetch-position lag, failures and Redis lookups. The existing
Kafka exporter can also expose committed-offset lag for the Intelligence group. Labels
contain no entities, queries, identifiers or post content.

### Verification and measured overhead

The isolated Compose smoke suite can verify Intelligence with either analytics engine:

```powershell
.venv\Scripts\python.exe -B tests/compose_smoke.py --monitoring --intelligence
.venv\Scripts\python.exe -B tests/compose_smoke.py --spark --monitoring --intelligence
```

To exercise the PostgreSQL integration tests, set `INTELLIGENCE_TEST_DATABASE_URL` to
an isolated local development database and run
`.venv\Scripts\python.exe -B -m unittest discover -s tests -v`. Tests create and clean up
their own schema. All fixtures are synthetic.

The benchmark runs actual Python or Spark writer and Intelligence worker entry points
against isolated Kafka topics and PostgreSQL schemas. Point `DATABASE_URL` and
`KAFKA_BOOTSTRAP_SERVERS` at a dedicated local test stack. Pass the equivalent container
addresses via `--container-db` and `--container-kafka` and the local Docker network via
`--network`. Run `.venv\Scripts\python.exe -B -m intelligence.benchmark --help` for
parameters. Results and Spark checkpoints are written under `data/intelligence-benchmark/`.

The historical 13 December 2026 benchmark (`data/intelligence-benchmark/20261213-163747/results.json`)
on Windows 11 / Docker Desktop with 8 Docker CPUs and 7.68 GiB Docker memory
offered 1,500 synthetic posts per case at 100 events/s for 15 seconds across two Kafka partitions,
after one warmup post. One quarter contained two monitored entities. Spark used local mode
and a two-second trigger. Results are one run per case and include warmup effects from the
short measurement window. Latency was measured from producer acknowledgment to observed
database visibility using polling. Lag is the peak sampled offset distance to Python's
Kafka commit, Spark's completed checkpoint batch, or the Intelligence Kafka commit.

| Engine | Intelligence | Analytics posts/s | Analytics p50 / p95 | Analytics peak lag | Analytics mean CPU / peak memory | Intelligence p50 / p95 | Intelligence peak lag | Intelligence mean CPU / peak memory | Added Intelligence relations |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Python | Off | 99.8 | 94 / 141 ms | 10 | 23.84% / 31.1 MiB | — | — | — | 0 |
| Python | On | 100.2 | 109 / 172 ms | 10 | 25.28% / 27.6 MiB | 94 / 125 ms | 10 | 10.79% / 34.1 MiB | 520 KiB |
| Spark | Off | 88.1 | 2,813 / 4,750 ms | 510 | 200.41% / 960.4 MiB | — | — | — | 0 |
| Spark | On | 82.8 | 2,837 / 3,829 ms | 360 | 266.49% / 848.6 MiB | 93 / 125 ms | 10 | 4.80% / 34.0 MiB | 584 KiB |

CPU and memory are Docker samples for the application containers, excluding Kafka,
PostgreSQL, Redis and Docker Desktop. Storage covers PostgreSQL Intelligence table and index
growth relative to the seeded schema, excluding WAL. These measurements characterize this
workload and do not estimate saturation throughput, long-term storage or Oracle capacity.

The single short trial per configuration includes scheduling and warmup effects.
The submission interval excludes any subsequent drain time. Analytics throughput
measures visibility in PostgreSQL's processed-event ledger. Intelligence latency
measures visibility of matching evidence only. The harness recorded neither p99
latency nor independent durable Intelligence events/s. The offered rate is an input.
The benchmark checked durable event identities, matching evidence and match counts
(1,501 ledger rows including warmup, 752 matches when enabled and zero when disabled).
It did not compare every aggregate across processors. Application container samples
cannot establish full-system CPU or memory overhead.

Milestone 14 will address saturation, repeated trials, real-data evaluation, large
watchlists and long-duration capacity testing.

## Milestone 10 · Local sentiment and anomalies

### Launch and evaluate

Use the existing CPU ML image and K-drive cache. The explicit download fetches public
weights and tokenizer files. Inference and evaluation use local files only. No collected
text goes to a model provider. Run the commands sequentially from the repository root.

```powershell
docker compose --profile intelligence --profile signals build dashboard signals
docker compose --profile signals run --rm --no-deps signals python -m intelligence.signals download
docker compose --profile signals run --rm --no-deps signals python -m intelligence.signals evaluate
docker compose --profile intelligence --profile signals up -d --build --wait
docker compose exec intelligence python -m intelligence.cli seed
```

Open [Competitive intelligence](http://127.0.0.1:8000/intelligence), choose a revision,
entities and time range, then select **Compare**. Expand sentiment trends to inspect
individual buckets. Add `--profile monitoring` for Grafana. For host development run
`python -m intelligence.migrate`, `python -m intelligence.signals` and
`python -m uvicorn intelligence.web:app --host 127.0.0.1 --port 8000` with the project
virtual environment and the existing services. The web entry point extends the existing
FastAPI app and serves the comparison script with the signals panel at its render hook.
Changing that hook requires updating the bundle and browser test together.

### Model and interpretation

[Cardiff NLP Twitter RoBERTa sentiment](https://huggingface.co/cardiffnlp/twitter-roberta-base-sentiment-latest)
by Cardiff NLP (Loureiro et al., TimeLMs, 2022 and Camacho-Collados et al., TweetNLP, 2022) is an English social-media
classifier licensed under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
The [pinned revision](https://huggingface.co/cardiffnlp/twitter-roberta-base-sentiment-latest/commit/3216a57f2a0d9c45a2e6c20157c20c49fb4bf9c7)
has roughly 500 MB of PyTorch weights. We use the original weights and a versioned
preprocessing profile. The model provides three native classes and reuses the existing
CPU stack. Runtime memory exceeds weight size. See the bounded CPU measurements below.

Only a single declared English tag (including regional variants) is eligible. Collapse
whitespace, replace @mentions with `@user` and HTTP(S) URLs with `http`, preserve
case and emoji, truncate to 128 tokens and take the highest softmax probability.
The model card and configuration map indices 0, 1 and 2 to negative, neutral and positive.
Scores use that order. Scores are uncalibrated.
Negation, sarcasm, mixed opinions, language metadata and domain shifts can all mislead.
The model estimates whole-post tone. An entity gets that proxy only if it is the sole
match in its watchlist revision, even when the UI hides other entities. A sole match
does not establish the target of an opinion. Multi-match posts still show overall tone
in supporting conversations.

### Storage, reporting and replay

The migration runner applies `intelligence/003_signals.sql` after 002. It adds language
eligibility to `bi_posts`, per-post and profile results to `bi_sentiment` and hourly
deviations to `bi_anomalies`. A separate worker polls retained matches, newest first.
One advisory lock serializes signals workers independently of the matching lock.
CPU inference runs outside transactions on a worker thread with two PyTorch threads,
a Compose limit of 1.5 CPUs and `SIGNAL_BATCH=8` (1–32). Identical normalized inputs
share scores within a batch and across retained successful rows by SHA-256 and profile.
Missing rows resume after restart. Empty, unknown-language, unsupported and failed
results are unavailable. Failed inputs and missing model loads retry after five minutes.
Retention cascades through post scores and removes old anomaly evidence URLs. Compact statistics persist.

`POST /api/intelligence/watchlists/{id}/analytics` includes the model profile, summary,
current and preceding per-entity distributions, net change, bucket distributions and
post labels/status. Missing inference rows appear as pending in the UI. Derived analytics
can lag by the existing ten-second cache window. Counts use observed entity mentions.
Unavailable includes ambiguous matches, missing or expired evidence and pending or
unsuccessful classifications. Coverage is classified / observed mentions. Class shares
divide by classified mentions. Net = (positive − negative) / classified, from −1 to +1.
Zero denominators produce null. Net change requires both periods to have sufficient
source and aggregate coverage, retained evidence and at least 80% classification coverage.
Partial history never certifies full upstream coverage.

The worker automatically catches up on retained evidence. Older rows without language
metadata stay unavailable unless matching archive or live replay supplies a declaration
for the same body. For a bounded manual pass use a timezone-qualified range within
retention (up to 90 days) and a post limit of 1–100,000. Replace the sample dates.
The pass scores existing posts shared across revisions without creating any new matches.
Repeat until no eligible work remains. Only retained rows can be classified.

```powershell
docker compose --profile signals stop signals
docker compose --profile signals run --rm --no-deps signals python -m intelligence.signals backfill --start 2026-12-15T00:00:00Z --end 2026-12-16T00:00:00Z --limit 1000
docker compose --profile signals start signals
```

### Anomaly feed

`POST /api/intelligence/watchlists/{id}/anomalies` accepts the same analytics body.
It returns up to 50 deviations for complete hours ordered newest first, including entity,
type, UTC interval, median, observation, severity, detection time and up to three
retained source links per record. A drop to zero can have no example posts.

* Compare each closed UTC hour with the preceding `SIGNAL_HISTORY=12` consecutive
  hours (6–168). Require retained, covered buckets under the same revision using
  Milestone 9 live and archive boundaries. Wait ten minutes after hour close.
* Severity = absolute deviation / max(1.4826 × median absolute deviation, floor).
  Require `SIGNAL_Z=3.5` or higher. Count floor = max(1, square root of median).
  The baseline median and absolute count difference must each reach `SIGNAL_MIN=10`.
  Positive deviations for competitors are labeled competitor surges.
* Negative share spikes and two-sided net shifts use a 0.05 floor and at least
  0.20 absolute change. Each hour needs at least `SIGNAL_MIN` classifications and
  80% classification coverage. These are descriptive thresholds without causal claims.
* Reconcile the latest 24 hours approximately every minute. A unique revision,
  entity, profile, hour and type key prevents duplicate records. Late data can
  update or retract a deviation. Use manual backfill for older changes or longer
  outages. It also rechecks following hours whose baselines could change.

The Intelligence Grafana dashboard reports input rate, result outcomes, batch p95,
backlog, retained post coverage, anomaly checks, model readiness and worker heartbeat.
Worker coverage counts whole posts before attribution. No post or entity labels are exported.

### Verification · 17 December 2026

The pinned Cardiff model matched **9 of 12** manually labeled synthetic examples
(75%, four examples per class). Both sarcasm cases were predicted positive instead of
negative. The mixed review was predicted negative instead of neutral. Both negation
examples and the ambiguous two-name question matched their labels. This small sanity
check cannot estimate production accuracy or validate entity attribution.

On Windows CPU with two PyTorch threads, six warm batches of eight short synthetic
inputs took a median **136 ms per batch** and processed **59.7 inputs/s** in aggregate.
The worker working set was **862.7 MiB** at the end of the probe. Timings cover
tokenization and model execution, excluding loading, preprocessing, database work and
polling. The test reused the 12 examples directly without the score cache. No Compose
CPU quota was applied. These figures do not estimate end-to-end stream throughput.

The host test verified hashes of all five pinned snapshot files from
`data/ml-cache/hub`. Windows could not follow the Linux snapshot links, so an
offline copy under `data/m10/windows-hub` was used without modifying the shared
cache. The real model loaded across worker process restarts. Fresh matches were
classified, unsupported and missing languages stayed unavailable, and a bounded
backfill processed one post then zero on rerun. PostgreSQL 14 preserved existing
Milestone 9 matches and hourly counts on upgrade. A separate delayed mock test
confirmed that matching could continue during inference.

Regression checks passed 55 Python tests and three Node tests, with three opt-in
Spark/semantic tests skipped. CI uses deterministic mock inference. The FastAPI
smoke check served the extended script, 59 synthetic classified mentions and a
seeded anomaly with evidence. Node tests cover loading, empty, unavailable,
insufficient-history and error states. Compose configuration and Prometheus
configuration and rules passed validation.

The follow-up [M11 verification](M11.md#local-verification-and-limits) passed
the cold connector build, both CI Compose suites and desktop/mobile browser
checks. Live Grafana panels and model cache persistence across container
recreation remain unverified. Original M10 logs remain under ignored
`data/m10/` on K.

## Milestone 12 · Research Assistant

Use **Research Assistant** on the [Intelligence page](http://127.0.0.1:8000/intelligence).
Select an existing project, watchlist, immutable revision, entities, time range
and source above the question. Try “Which competitor gained share of voice?”,
“Why did negative sentiment increase?” or “How do Hacker News and Bluesky
discussions differ?”. For a weekly report set seven days in the filters and ask
“Generate a competitive intelligence report.” Dates in the form determine the
scope even if the wording suggests a different period.

### Start locally

Use the existing Compose project and volumes. For a fresh environment follow
the setup at the top of this file first. With the normal Python writer setup,
run these commands in PowerShell from the repository root.

```powershell
$env:RESEARCH_ENABLED="1"
$env:RESEARCH_PROVIDER="0"
$env:RETENTION_MODE="preview"
$env:EXPIRE_PARQUET="0"
$env:KAFKA_RETENTION_MODE="preview"
docker compose build dashboard
docker compose --profile intelligence up -d --wait dashboard intelligence
```

On a host installation update the project virtual environment with
`.venv\Scripts\python.exe -B -m pip install --cache-dir data/pip-cache -r docker/research.txt`
and run `.venv\Scripts\python.exe -B -m uvicorn intelligence.web:app --host 127.0.0.1 --port 8000`
against the configured local services. Use the established semantic and signals
profiles for vectors, classifications and alerts. Research only loads cached
embedding weights. Missing optional services can produce partial reports.

### How research works

The existing Ask endpoint retrieves recent text for a grounded answer. Research
can compare two time windows, check data availability and investigate a signal
with several tools before reporting. LangChain 1.7.1 supplies typed tools and
message objects. LangGraph 1.3.5 routes a request through scope resolution,
coverage, planning, validation, execution, sufficiency checks, optional follow-up,
synthesis and citation validation. State lives for one request. The nine tools are

| Tool | Observation |
|---|---|
| `context` | Selected entities and revision |
| `coverage` | Recent match availability and finalized history boundary |
| `activity` | Entity mentions and time buckets |
| `comparison` | Selected mentions and share of voice |
| `previous` | Previous equal period, counts and percentage-point change |
| `sentiment` | Attributable classified tone and bucket trends |
| `anomalies` | Recent alert baselines or finalized counts |
| `semantic` | Recent matched pgvector results with original links |
| `topics` | Repeated phrases or increases in sampled phrase frequency |

### API

`POST /api/research` requires an editor or owner session and guarded JSON requests. Obtain IDs from
`GET /api/intelligence/projects` and `GET /api/intelligence/watchlists/{id}`.
Replace the illustrative IDs, keys and dates with your own selection.

```json
{
  "question": "Compare the selected competitors with the previous period.",
  "project_id": 1, "watchlist_id": 2, "revision_id": 3,
  "entities": ["rail", "bus"], "source": "all", "grain": "day",
  "start": "2026-12-01T00:00:00Z", "end": "2026-12-08T00:00:00Z"
}
```

Omitting `revision_id` selects the latest revision. The interval is half-open,
timezone-aware and at most 90 days. Choose `all`, `bluesky`, `github` or
`hackernews`. History uses `hour` (default), `day` or `month`. Align historical
requests to whole UTC buckets. Older hourly history can expire while daily
and monthly counts persist. No historical post reconstruction, causal
attribution or additive distinct-author estimates are available.

The response includes `status`, `question`, `scope`, `plan`, `summary`,
`findings`, `evidence`, `limitations`, `conclusion` and `execution`. Each finding's
`citation` identifies a registry entry. Statistical entries retain scope,
time bounds and counts. Text entries can contain untrusted public excerpts.
The renderer uses text nodes and restricts external links. Citation validation
checks exact registry correspondence and fixed numerical renderings. It cannot
prove source truth, representativeness or causation.

HTTP 200 covers `complete`, `partial`, `insufficient_evidence`,
`clarification_required` and `provider_unavailable`. Check findings before
using a fallback. Disabled research or a failed run uses 503, capacity uses
429, invalid input uses 422 and unauthorized origins are forbidden. Cancel in
the browser to abort the request.

### Configuration and limits

Both research and research provider calls default to off. Enable
`RESEARCH_ENABLED=1` for local deterministic planning. Only set
`RESEARCH_PROVIDER=1` with authorization to send questions and use the
existing `RAG_LLM_BASE_URL`, `RAG_LLM_MODEL` and `RAG_LLM_API_KEY` configuration.
The optional provider chooses typed actions and ranks opaque citation IDs.
It receives the question and limited metadata. Retrieved posts, URLs,
entity names from storage and raw provider output stay out of the exchange.
Do not paste confidential data into questions. Keep the dashboard on
loopback for development. M13 applies session and workspace checks before research.

| Environment variable | Default |
|---|---:|
| RESEARCH_ITERATIONS | 3 |
| RESEARCH_CALLS | 12 |
| RESEARCH_PLANNING | 2 |
| RESEARCH_SYNTHESIS | 2 |
| RESEARCH_DEADLINE | 90 seconds |
| RESEARCH_TOOL_TIMEOUT | 10 seconds |
| RESEARCH_CONCURRENCY | 2 per process |

Run `.venv\Scripts\python.exe -B -m evaluation.research` for the offline suite.
The local run matched 28/28 expected tool sets and outcomes, yielded findings
for 21/28 questions and abstained for seven. It validated 100/100 citations
and 100/100 selected numerical checks. Scripted provider replay passed 23/23
eligible cases. These results measure fixture behavior. See [M12.md](M12.md)
for verification commands, evidence boundaries and deferred real-provider work.
