# TrendStream contributor guide

## Architecture

- `ingestor` reads the legacy Bluesky Jetstream WebSocket. It sends post creates
  to the raw Kafka topic, sends malformed frames to the DLQ, and skips other
  supported event types. A bounded FIFO queue provides backpressure and a single
  publisher schedules Kafka sends in batches.
- `processor` consumes the raw topic, aggregates posts, languages, hashtags and
  active users by UTC minute, and commits Kafka offsets after the PostgreSQL
  transaction. The transaction deduplicates on DID, collection and record key.
- `archive` uses a separate Kafka consumer group and writes hour-partitioned
  Parquet before committing offsets. Kafka replay can duplicate archive rows.
  The dbt staging model deduplicates by event ID, and its marts run in DuckDB.
- `dashboard` serves FastAPI analytics and a browser dashboard from PostgreSQL
  aggregates. Redis provides snapshot caching and Pub/Sub. A shared publisher
  refreshes configured windows independently of SSE client count.
- `semantic.worker` consumes raw post creates with an independent Kafka group,
  embeds on CPU, and commits explicit partition offsets after idempotent vector
  persistence. Workers and API search must use matching model profiles.
- `semantic.topics` periodically clusters a capped recent sample in a separate
  process and prunes semantic data. Cluster indices belong to a single run.
- `docker-compose.yml` runs Kafka 3.9.0 in KRaft mode and PostgreSQL 16 with
  pgvector. Compose initializes topics and applies the idempotent semantic
  migration. Host clients use loopback ports 9092 and 5433. Kafka auto-topic
  creation is disabled. Keep the Compose project name and named volumes when
  upgrading an existing stack.

## Ingestion recovery

The legacy `/subscribe` endpoint uses a Unix-microsecond `cursor` query parameter
and `time_us` event timestamps. A URL with no cursor starts at the live tail.
The checkpoint stores the highest accepted timestamp from acknowledged batches.
On reconnect, the receiver drains accepted work and requests the saved cursor
minus `CHECKPOINT_REWIND_SECONDS` (default 5). Keep repeated subscription filters
and allow overlap to reach downstream consumers. Replay depends on the server's
retained history and timestamp ordering. The v2 sequence-based protocol has
different cursor semantics.

A batch must receive all required raw and DLQ acknowledgements before the
checkpoint can advance. Skipped frames and malformed frames without a valid
timestamp do not supply a cursor. Kafka send or acknowledgement errors retry
the affected records with capped attempts and exponential delays. If retries
are exhausted, delivery times out, or the checkpoint cannot be written, the
pipeline exits and leaves the last durable cursor as its restart position.
Ctrl+C stops intake and gives the publisher up to 30 seconds to drain queued
work. SIGTERM requests the same drain on platforms with asyncio signal handlers.

The default `CHECKPOINT_PATH` is
`checkpoints/jetstream.checkpoint.json`. Run one ingestor per checkpoint file.
Use a separate checkpoint when changing the subscription or topic destination.
Place custom checkpoint files and temporary files in ignored storage. A corrupt
checkpoint fails startup for operator review. Timestamp replay is at least once
within available Jetstream history, with a duplicate window after rewinds,
crashes and uncertain acknowledgements. A first-run crash before the first
checkpoint can create a gap unless the configured URL includes a starting cursor.

Sources: [Legacy Jetstream subscription parameters](https://github.com/bluesky-social/jetstream-legacy#consuming-jetstream)
and [Bluesky Jetstream protocol docs](https://bsky.network/docs/jetstream/).

## Development

- Use Python 3.11.9 and the project `.venv`. Run Python modules from the repository
  root. Keep dependency caches and generated data under ignored paths on K.
- Start from `.env.example`. Keep `.env`, credentials, checkpoints and collected
  data out of source control and tool output. Preserve existing Docker volumes.
- Run `.venv\Scripts\python.exe -B -m unittest discover -s tests -v` on Windows.
  Tests use temporary paths and fake Kafka delivery futures. Run Compose and
  service checks separately for integration verification.
- Install the CPU-only PyTorch wheel. Keep model weights, wheel caches, and
  temporary storage under ignored `data/` on K. Run the opt-in semantic
  integration test only against a local development stack. It creates and
  cleans up test namespaces. The benchmark uses synthetic posts and a
  PostgreSQL temporary relation. Keep collected public posts out of test data.
- Work in the current milestone. Preserve existing raw and DLQ payload formats
  and Kafka consumer groups. Keep existing staged changes intact and ask before
  destructive operations or pushing to GitHub.

## Grounded AI

- `rag` builds evidence-only prompts, validates citations and calls an optional
  OpenAI-compatible provider. `dashboard.rag_api` reuses semantic search and
  caches topic summaries by run and representative posts. Keep TF–IDF labels
  available when generation is disabled or fails.
- Treat questions, public posts and model output as untrusted. Keep stored
  identities and credentials out of provider payloads, and render output as
  text in the dashboard. Use synthetic fixtures for real-provider evaluation
  and obtain approval before any paid calls. Citation validity and factual
  support are separate review criteria.

## Spark analytics

- Use the optional Spark Compose profile and Linux dependency manifest. Keep
  checkpoints, Spark local storage and benchmark output under ignored
  `data/spark/` on K. Do not change the raw topic payload or existing groups.
- Select one analytics writer with `ANALYTICS_PROCESSOR`. Both processors lock
  the shared ledger table from the connection that writes the aggregates.
  Merge the ledger and aggregates in one database transaction and preserve
  minute/DID membership for range distinct counts.
- Keep Spark checkpoints scoped to the source, state settings and sink.
  Preserve `processed_events` when handing off an existing aggregate store.
  Use the synthetic Spark integration test and benchmark only against a local
  stack. Benchmark processors in separate topic and schema namespaces.

## Containers and CI

- Start the default stack with `docker compose up -d --build --wait`. Use the
  `semantic`, `spark` and `dbt` profiles as documented in the README. Stop
  the active writer before switching. Use `--scale processor=0` with Spark
  and restore it to 1 when switching back.
- Keep container dependency pins under `docker/`. Build PyTorch from the CPU
  wheel index. Keep generated files and model weights out of image contexts.
  Use Docker Desktop's WSL2 disk image location on K and keep project bind
  mounts on K.
- Use `tests/compose_smoke.py` and its `--spark` mode for isolated checks.
  Both use synthetic posts and test-owned storage and retain diagnostic
  artifacts under ignored `data/`. Preserve existing volumes.
- CI runs on pull requests and pushes. The test-gated GHCR publish job uses
  the built-in token for pushes to `main` and version tags. Delivery ends
  with package publishing. Obtain approval before pushing to GitHub.

## Observability

- The monitoring Compose profile runs Prometheus, Grafana and Kafka, PostgreSQL
  and Redis exporters. Persist their state under ignored `data/monitoring/` on K.
  Keep app scrape listeners and exporters on the Compose network and bind the
  monitoring UIs to loopback.
- Keep labels bounded. Use route templates, engine, provider mode and fixed
  outcomes. Keep content, identifiers, request parameters and credentials out
  of metrics. Count durable analytics after PostgreSQL commit. Spark progress
  and Kafka committed group offsets measure different boundaries.
- Keep alert rules and provisioned Grafana dashboards under `monitoring/`.
  Run `promtool check config monitoring/prometheus/prometheus.yml` and
  `promtool test rules monitoring/prometheus/alerts.test.yml` after edits.
  Use the isolated Compose smoke suite with `--monitoring` and
  `--spark --monitoring`. Keep real provider calls disabled in test stacks.

## Remaining work

- Broader automated tests and performance benchmarking.
