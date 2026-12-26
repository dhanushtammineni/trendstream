# TrendStream

**Which product conversations deserve a closer look?** TrendStream turns public Bluesky, Hacker News and GitHub activity into time series, searchable evidence and workspace reports. Analysts can follow a watchlist, investigate a spike and check the observations behind a report.

[Offline dashboard](portfolio/index.html) · [Case study](portfolio/CASE_STUDY.md) · [Engineering guide](INTERVIEW_GUIDE.md) · [Operations](OPERATIONS.md)

## Try it in one minute

Download the raw `portfolio/index.html` file or open it from a local checkout. Double-click it in a modern browser. The **Snapshot — Not Live** demo needs no server, credentials or network. Switch the overview to five-minute bins, open **AI study**, then compare 1 and 25 clients under **Benchmarks**.

![Offline Bluesky dashboard with post volume and language breakdown](portfolio/overview.png)

## What the data supports

Of 110,843 unique Bluesky posts in one hour, 41 passed the English and context filters. Claude and ChatGPT represented 36 of 44 selected mentions. All ten development matches included Claude, but coding keywords also helped qualify ambiguous names. A useful next experiment is to repeat the comparison with independent attribution rules before recruiting developers for interviews. These counts cannot measure adoption or market share.

![Five assistants compared by mention count, post tone and discussion interval](portfolio/study.png)

## From event to evidence

```mermaid
flowchart LR
  B[Bluesky Jetstream] --> I[Bounded ingestor]
  I --> K[Kafka raw]
  I --> D[Dead letters]
  P[HN and GitHub pollers] --> K
  K --> A[Python or Spark]
  A --> S[(PostgreSQL)]
  K --> Q[Hourly Parquet]
  Q --> T[dbt on DuckDB]
  K --> E[CPU embeddings]
  E --> V[(pgvector)]
  K --> W[Watchlist processing]
  W --> S
  S --> F[FastAPI]
  V --> F
  F <--> R[Redis snapshots and Pub/Sub]
  F --> U[Browser via HTTP and SSE]
```

1. The receiver drains accepted work on reconnect and rewinds the last acknowledged cursor by five seconds by default. Bounded retries protect the checkpoint. Recovery depends on upstream history.
2. One analytics writer inserts event keys and minute aggregates in a PostgreSQL transaction. A crash before Kafka offset commit can replay the batch. The ledger prevents double counting while keys remain retained.
3. Independent archive and embedding groups isolate slower work. dbt removes archive replay duplicates. MiniLM and pgvector support semantic retrieval with matching model profiles.
4. Shared snapshot refresh limits repeated database work across viewers. Argon2 password checks, server-side sessions and workspace membership protect private reports. Prometheus and Grafana track lag, requests and durable writes.
5. CardiffNLP RoBERTa estimates post tone. LangChain tools and a LangGraph workflow check coverage, gather observations and validate citations. Optional RAG uses retrieved evidence. A valid reference alone cannot establish factual support.

## Measurements and trade-offs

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

At 1,000 offered events/s, Spark reduced drain time from 354.18 to 3.08 seconds at a peak summed RSS of 1,801.8 MiB versus 42.9 MiB. Choose Python for a smaller local footprint and evaluate Spark for sustained bursts. The real intake rate reflects supply. The API tests exclude network and browser time.

## Run the application locally

**Release remains on hold.** [Unresolved container findings](portfolio/README.md) and [release assessment](m14/AZURE_GO_HOLD.md) remain open. Azure deployment is deferred indefinitely. No production clearance is claimed.

For an isolated development host with Docker Desktop in Linux mode, follow the [Compose setup](OPERATIONS.md#run-with-docker-compose). Copy `.env.example` only on first setup, configure a unique database password, leave external providers disabled and preserve existing volume credentials. Starting the stack starts public ingestion.

```powershell
docker compose up -d --build --wait
docker compose exec dashboard python -m accounts.admin bootstrap analyst
```

Bootstrap once, then sign in at [localhost](http://127.0.0.1:8000/login). See [workspace setup](M13.md) for optional intelligence profiles. Run unit tests from the root with Python 3.11.9 using `.venv\Scripts\python.exe -B -m unittest discover -s tests -v`.

## Further reading

[Retention and recovery](M11.md) · [Research workflow](M12.md) · [Synthetic trials](m14/REPORT.md) · [Real evaluation](m14/REAL_WORLD.md) · [Evidence provenance and reproduction caveats](OPERATIONS.md#m14-verification-status) · [AI review](m14/FINAL_AI.md)
