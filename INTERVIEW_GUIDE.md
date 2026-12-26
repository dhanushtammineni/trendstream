# TrendStream interview guide

## 30 seconds

I built TrendStream to help analysts decide which public conversations deserve investigation. Kafka separates collection from PostgreSQL analytics, Parquet archiving and semantic search. In one local hour I reconciled 111,175 deliveries to 111,174 unique events. The offline demo shows why filtering matters. Just 41 of 110,843 Bluesky posts qualified for a five-assistant comparison, so I used the results to suggest research questions and documented the uncertainty.

## 90 seconds

A product team can see a spike in discussion without knowing whether it reflects new activity, replayed data or ambiguous brand names. I built TrendStream to investigate all three.

Jetstream and optional pollers feed Kafka. The analytics writer records event identity and changes minute counts in one PostgreSQL transaction. If the process dies before committing its Kafka offsets, replay encounters the existing keys. A separate consumer archives Parquet for DuckDB and dbt. That let me revisit an hour of public data without making new API calls.

I compared Python and local Spark using paced synthetic data. At a thousand events per second for ten minutes, Spark drained in about three seconds and Python took almost six minutes. Spark also used considerably more memory. In a separate live hour the feeds supplied about 31 deliveries per second, so I would choose based on burst requirements and memory.

For investigation, FastAPI serves cached snapshots and workspace reports. MiniLM retrieves related posts, and a research graph checks observations and citations. In the assistant study, all ten development matches mentioned Claude, but coding terms also helped qualify the name. I would test that result with independently labeled examples before acting on it.

## Trace a record at the whiteboard

Draw the [architecture](README.md#from-event-to-evidence). Follow a post create through the bounded queue, Kafka acknowledgement, independent consumer groups and dashboard. Mark the Jetstream timestamp checkpoint, Kafka offsets, Spark checkpoint and database commit separately. The archive, vector index and analytics store can be at different positions.

| State | Responsibility and trade-off |
|---|---|
| processed_events | Event ID and event minute gate writes. Retention determines replay protection. |
| post_counts, language_counts, hashtag_counts | Minute aggregates avoid scanning raw text. Multiple labels can contribute to one post. |
| active_users | Minute and DID membership enables range distinct counts at extra storage cost. |
| bi_posts, bi_sentiment | Eligibility and per-post model profile results separate classification from aggregation. |
| ts_users, ts_sessions | Password hashes, session digests, active workspace, expiry and revocation support access checks. |
| Parquet and pgvector | Columnar replay and similarity search have independent persistence and recovery paths. |

## Questions and answers

### Streaming and recovery

1. **Why Kafka?** Independent consumer groups let archive, analytics and embeddings progress separately. The cost is broker storage, partition management and monitoring several lag measures.
2. **What enters the raw topic?** The legacy receiver accepts post creates, skips other supported events and routes malformed frames to the dead-letter topic. Pollers normalize their own public items.
3. **How is memory bounded?** A bounded FIFO blocks intake when full. A single publisher schedules batched sends and waits for required acknowledgements.
4. **What is the source cursor?** The legacy endpoint uses Unix microseconds. On reconnect the receiver drains accepted work and rewinds the durable timestamp by five seconds by default. The v2 protocol uses different semantics.
5. **When is a checkpoint safe?** All required raw and dead-letter deliveries must acknowledge. Skipped frames and malformed frames without a valid timestamp cannot advance the cursor.
6. **What if Kafka stays unavailable?** Affected sends retry with capped attempts and exponential delays. Exhaustion or checkpoint write failure stops the pipeline at its last durable position.
7. **Can intake lose events?** Yes. A first-run crash before a saved cursor can resume at the live tail. Limited server history and timestamp disorder also constrain recovery.
8. **What happens on shutdown?** Ctrl+C stops intake and allows up to 30 seconds for drain. SIGTERM requests the same behavior where asyncio signal handlers are available.
9. **Why commit PostgreSQL first?** An offset committed first could skip unwritten data. A crash after database commit causes replay, which the retained ledger absorbs.
10. **What identifies a duplicate?** Bluesky identity combines DID, collection and record key. A repeated text under another key remains a distinct event.
11. **How did you verify replay?** The isolated sink rejected all 500 previously archived rows and preserved aggregate totals. This exercised the database writer without another Kafka publication.

### Storage and processing

12. **Why PostgreSQL?** One transaction can insert ledger keys and update the corresponding minute aggregates. The same store supports relational workspace checks and pgvector.
13. **Why preserve minute membership?** A person active in two minutes contributes one to a range distinct count. Summing per-minute totals would count that person twice.
14. **How do you switch writers?** Stop the active writer, set ANALYTICS_PROCESSOR, scale the Python processor to zero for Spark and preserve the ledger. Both writers use a database advisory lock on the writing connection.
15. **How does Spark recover?** Structured Streaming resumes from its scoped checkpoint. Source, state settings and sink must remain compatible. Replayed writes still need database deduplication.
16. **Why distinguish Spark and Kafka lag?** Spark progress reflects completed checkpoint offsets. Python group lag uses broker commits. Neither directly establishes browser freshness.
17. **Why Parquet?** Hour partitions and column projection reduce analytical reads. A crash between file persistence and offset commit can leave duplicate rows.
18. **Where does dbt fit?** DuckDB executes dbt staging deduplication by event ID and downstream marts. The portfolio script reads Parquet directly and selects the first offset in the single-partition evaluation.
19. **Why does offset order matter?** One duplicate crossed minute bins. Reading files by filename could select the other copy and move a count. Kafka offsets order records only within their partition.
20. **How would you handle retention?** Compare replay horizons with ledger retention before pruning. Preserve membership for supported distinct windows. Preview cleanup and verify backups before activating deletion.

### API and AI

21. **How does authentication work?** Argon2 verifies passwords. An HttpOnly cookie carries a session token whose digest is looked up in ts_sessions. Expiry, revocation and workspace membership determine access.
22. **What is private?** Public intake is shared. Watchlists, derived intelligence and reports are workspace-scoped. The active workspace belongs to the session, so stale tabs require care.
23. **Why Redis and SSE?** A shared publisher refreshes configured windows independently of client count. Redis caches snapshots and distributes notifications. SSE fits one-way browser updates.
24. **What if Redis fails?** The analytics service can fall back to database-backed snapshots. Database pressure can rise. A reconnecting viewer should refresh the snapshot because Pub/Sub is transient.
25. **How do embeddings work?** CPU MiniLM maps text to 384-dimensional vectors. Search uses a compatible profile for queries against pgvector. Matching dimensionality alone cannot guarantee compatible vector spaces.
26. **How does the vector worker recover?** It uses its own group and explicitly commits partition offsets after idempotent persistence. Model changes require treating the new profile separately.
27. **Are topic IDs stable?** No. A separate process clusters a capped recent sample. Cluster indices belong to one run. TF–IDF labels remain available if generation fails.
28. **How did you classify the study?** The pinned CardiffNLP classifier runs on cleaned English-tagged posts with 128-token truncation. The highest probability gives one whole-post label inherited by every matching brand.
29. **How is RAG grounded?** Semantic retrieval supplies evidence for a constrained prompt. Citation checks validate references. A real citation can still be used to support a false claim, so entailment needs separate review.
30. **Why LangChain and LangGraph?** LangChain supplies typed tools and messages. LangGraph routes request-local state through scope, coverage, plan validation, execution, sufficiency, optional follow-up, synthesis and citation checks.
31. **How do you handle prompt injection?** Treat questions, posts and generated text as untrusted. Limit execution to validated read-only tools, exclude stored identities and credentials from provider payloads and render output as text.
32. **What was actually evaluated?** Deterministic research matched 186 citations to database counts across 62 reports on one repeated question. Three unsupported or uncovered cases abstained. Hosted model quality remains unmeasured.

### Evidence and bottlenecks

33. **Was 30.88/s a capacity limit?** No. It was 111,175 incoming deliveries over 3,600.053 seconds including catch-up. The test used one host, one raw partition and a shared event loop.
34. **How did you measure synthetic throughput?** Pace bursts every 100 ms and include drain in durable throughput. Across 26 trials, reconcile 2,496,000 events. At 1,000/s for 600 seconds, Spark reached 995.0/s and Python 628.9/s.
35. **What did Spark cost?** Peak summed RSS reached 1,801.8 versus 42.9 MiB. Visibility p95 including polling was 3.81 versus 357.14 seconds in that trial. Repeat on the target workload before sizing.
36. **What limits research throughput?** Two slots protect the route. At 25 clients only four of 50 succeeded. Fast 429s inflate attempted throughput. Measure queue waits and try bounded backoff before raising concurrency.
37. **What does search p95 prove?** The single-client authenticated path measured 33.07 ms over 50 queries with 410 documents. The test excludes external networking and cannot establish relevance or large-index performance.
38. **How would you validate the classifiers?** Independently label the retained 200-example sentiment review set and judge pooled retrieval pairs. Adjudicate disagreements. The 88% sentiment accuracy came from 150 synthetic examples.
39. **Why avoid a competitive ranking?** Only 41 posts qualified. Co-mentions yielded 44 pairs, and attribution terms overlap with coding keywords. Repeat across days with independent target labels and author-level sensitivity checks.
40. **Would you deploy today?** No. Container findings remain open, deployment is deferred and local test evidence cannot establish production readiness.

[Implementation notes](OPERATIONS.md) · [Synthetic methods](m14/REPORT.md) · [Local evaluation](m14/REAL_WORLD.md) · [AI review](m14/FINAL_AI.md) · [Study](portfolio/CASE_STUDY.md)
