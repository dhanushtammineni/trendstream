# TrendStream

TrendStream tracks public conversations across Bluesky, Hacker News and GitHub.
Follow post volume, languages, hashtags and active users in real time. Use
watchlists to spot changes in product discussions, search the underlying posts
and share evidence-backed reports with your workspace.

[Open the offline demo](portfolio/index.html) by downloading the HTML file and
opening it in a browser. It uses a fixed snapshot and runs without a server.

![TrendStream dashboard showing post volume and language breakdown](portfolio/overview.png)

## Architecture

```mermaid
flowchart TB
    B[Bluesky Jetstream] --> I[WebSocket ingestor]
    H[Hacker News and GitHub] -.-> P[Source pollers]
    I --> K[(Kafka raw events)]
    I -->|Malformed frames| D[(Kafka dead letters)]
    P -.-> K

    K --> A[Minute aggregates]
    K --> C[Archive writer]
    K -.-> W[Watchlist matching]
    K -.-> E[CPU embeddings]

    A --> DB[(PostgreSQL)]
    W -.-> DB
    E -.-> V[(pgvector in PostgreSQL)]
    C --> Q[Hourly Parquet]
    Q -.-> T[dbt on DuckDB]

    DB --> F[FastAPI]
    V -.-> F
    F <--> R[(Redis cache and Pub/Sub)]
    F -->|HTTP and server-sent events| U[Browser dashboard]
```

Dashed paths show optional services. The default stack ingests Bluesky posts,
runs the Python processor and archives events in parallel.

- **Recovery.** The ingestor saves its cursor after Kafka acknowledges a batch.
  On reconnect it rewinds five seconds by default, so some posts can arrive twice.
- **Counting.** The processor records event keys and updates UTC minute totals
  in one PostgreSQL transaction before committing Kafka offsets. Replayed events
  count once while their keys are retained. The archive can contain duplicates
  until dbt removes them during staging.
- **Live updates.** FastAPI refreshes shared snapshots for each configured time
  window. Redis distributes updates to connected dashboard sessions.

## Run locally

Use Docker with Linux containers and Docker Compose 2.24.4 or later.
From the repository root, create the configuration on first use.

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

Set a unique `POSTGRES_PASSWORD` in `.env` for a new database. Keep the existing
password when reusing a volume. Leave external AI providers disabled for local
use. Starting the stack begins collecting public posts.

```powershell
docker compose up -d --build --wait
docker compose exec dashboard python -m accounts.admin bootstrap analyst
```

Run the bootstrap command once and enter a password when prompted.
[Sign in to TrendStream](http://127.0.0.1:8000/login) as `analyst`.
Use `docker compose stop` to stop the stack and retain its data.

## Optional services

| Compose profile | What it adds |
| --- | --- |
| `hackernews`, `github` or `multi` | Poll one additional source or both |
| `semantic` | Search by meaning and explore emerging topics after indexing |
| `intelligence`, `signals`, `scheduler` | Match watchlists, analyze sentiment and anomalies, and schedule workspace reports |
| `dbt` | Build DuckDB analytics tables from the Parquet archive |
| `spark` | Process events with Spark Structured Streaming in place of Python |
| `monitoring` | Monitor consumer lag, database writes and API requests with Prometheus and Grafana |
| `retention` | Preview data expiry and maintain historical aggregates when active |

For example, start all three sources with semantic search enabled.

```powershell
docker compose --profile multi --profile semantic up -d --build --wait
```

Run only one analytics writer at a time. Follow the [Spark switching instructions](OPERATIONS.md#spark-structured-streaming)
before enabling Spark.

For live demos, `PRESENTATION_MODE=1` starts Bluesky ingestion, Python analytics
and the optional embedding worker at the live tail on each process start.
Events from downtime can be missed. Set it back to `0` and rerun Compose to
resume normal recovery.

## Development

Run the unit tests from the project root with Python 3.11.9 and the project virtual environment.

```powershell
.venv\Scripts\python.exe -B -m unittest discover -s tests -v
```

See the [operations guide](OPERATIONS.md) for configuration, recovery and
integration checks. [Container findings](portfolio/README.md) remain open.
Use an isolated development host.
