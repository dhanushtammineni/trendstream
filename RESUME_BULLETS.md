# TrendStream résumé bullets

## Data Engineering

- Built a Kafka pipeline for three public feeds and reconciled 111,175 deliveries with 111,174 unique PostgreSQL events and a Parquet archive in a one-hour local evaluation.
- Benchmarked Python and Spark across 26 synthetic trials totaling 2,496,000 events. At 1,000 offered events/s for ten minutes, Spark sustained 995.0 events/s including drain versus 628.9 for Python.

## AI Engineering

- Implemented CPU MiniLM retrieval with pgvector and measured 33.07 ms single-client p95 over 50 searches against 410 indexed public documents.
- Evaluated RoBERTa sentiment on 150 synthetic examples (88% accuracy, 0.879 macro F1) and analyzed 41 filtered Bluesky posts with explicit attribution and classification limits.

## Software Engineering

- Built authenticated FastAPI analytics with workspace access controls, Redis snapshot caching and shared SSE updates. Tested seven routes with 1,050 in-process requests against local PostgreSQL and Redis.
- Identified a two-slot research bottleneck by separating successful throughput from HTTP 429 responses. At 25 concurrent clients, 46 of 50 research requests were rate-limited.

[Local evaluation](m14/REAL_WORLD.md) · [Synthetic tests](m14/REPORT.md) · [Case study](portfolio/CASE_STUDY.md)
