# M14 release review — HOLD

No approved deployable digest. No cloud changes, pushes, paid calls, dependency upgrades or risk exceptions. Preserve all 26 trials and 2,496,000 reconciled synthetic events. This review leaves historical results untouched.

## Evidence

Run 51732076039, attempt 1, commit 9f7c2b25cd4dc4f35400fb73a9195a829c639d9e. Recomputed 35 core and 47 infrastructure SHA-256 values under data/m14/final-evidence. Both commit markers matched HEAD. These are checks against downloaded manifests, not independent signatures. All 14 build IDs matched the ID files, Trivy image IDs and CycloneDX metadata. See [baseline](M14-baseline.csv) for each reference, ID, historical repository digest, SBOM size and reported high/critical rows. Kafka and its initializer share one image. BusyBox has no results section and zero components. Coverage is unknown. Core repository digests are absent. Never use config IDs as registry pins.

The four prior hardening markers, integration marker and inference marker passed for the old build only. All four inventories report inaccessible /home/trendstream and /var/cache/apt/archives/partial. All 16 outstanding core CVEs remain unclassified here. No component mismatch or exception is assumed. New counts, independent applicability review, complete inventories, fresh SBOMs, passing gates and immutable registry references remain outstanding.

## Review changes

Compose applies read-only roots, all capabilities dropped, no privilege escalation and bounded scratch and private home mounts to 14 services. dbt runs without a network. Retention now uses an explicit archive bind so the example relative path works. Other connected services still share the Compose network. Egress restriction and live mount ownership remain unverified.

The runtime patch is applied and was verified by reverse dry run before adding the candidate test option.

The patch omits the unused home skeleton and removes only an empty apt partial directory during build. Compose supplies the private runtime home. Standalone runs that write home need an equivalent writable mount. No permission widening or inventory exclusions. Confirm clean walks after rebuild. The synthetic smoke patch restores a custom dump into a separate database and compares nonzero ledger, membership, aggregate and vector row counts. It does not validate disaster recovery of the entire VM.

## Local verification on 25 December

Python 3.11.9 with cached account dependencies passed 76 tests and skipped 31. Node passed 13 tests. Both historical manifests matched all 82 files. Docker Engine 29.10.1 resolved all nine infrastructure references for linux/amd64. The manual CI override records registry index digests. Kafka and its initializer share a digest. PostgreSQL, Redis, Kafka exporter and BusyBox still resolve to historical references. Local BusyBox reported a different repository digest, so repeat initialization with the pinned image on CI. Registry resolution alone establishes neither publisher authenticity nor maintenance coverage.

Compose rendered 14 hardened services and isolated dbt networking. Four cached Python images passed their target imports as UID 10001 with read-only roots, empty effective and bounding capability sets, no new privileges and writable tmpfs home and scratch. These images predate the runtime changes.

A no-build synthetic monitoring run with the five changed infrastructure digests reached all nine initial scrape targets, Grafana queries, Kafka ingestion, PostgreSQL aggregation, archive and 20 passing dbt checks. Dashboard sign-in returned HTTP 404. Cached ML images lack accounts. Replay, semantic and intelligence integration remain pending on fresh images. Prometheus 3.13.7 passed configuration and rule tests with writable temporary storage.

Separately, a disposable network-isolated PostgreSQL 16.16 instance with pgvector 0.8.7 ran the smoke restore block using synthetic data and the project schema. All four counts matched, the cosine HNSW index existed and a nearest-neighbor query returned the fixture.

## Hosted verification after review

Run normal PR CI and dispatch Manual core evidence on the same reviewed revision. Verify the commit in all three artifacts. The candidates job runs a fresh monitoring smoke with intelligence and restore, then collects infrastructure evidence even on failure. Compare the baseline and candidate image manifests, inventories, SBOMs and severity reports. Require successful core inference, complete inventory walks, account and research coverage, restart and replay, restore and all existing gates. Investigate missing components or failed checks before approval. No hosted execution yet.

## Compatibility review queue

The test pins have no deployment approval. Check publication date, maintenance status, official linux/amd64 manifest and registry provenance before testing. Use disposable copies of persisted state.

- Compare [Kafka 3.9.2](https://kafka.apache.org/blog/2026/02/21/apache-kafka-3.9.2-release-announcement/) with 3.9.0 for broker and initializer together. Verify KRaft identity, topic settings, offsets and replay across restart. Require a supported line before release. Verify [Kafka exporter](https://github.com/danielqsj/kafka_exporter/releases) against lag and group metrics. No newer compatible tag confirmed.
- Keep PostgreSQL 16 and [pgvector 0.8.7](https://github.com/pgvector/pgvector/blob/master/CHANGELOG.md) for the first refreshed build. Verify actual server minor, extension version, vector indexes and restored queries. A 1.x extension needs separate migration tests.
- Refresh [Redis 7.4](https://github.com/redis/redis/releases) only within supported maintenance, check persistence, caching and Pub/Sub. Compare [Redis exporter](https://github.com/oliver006/redis_exporter/releases) 1.100.0 and [Postgres exporter](https://github.com/prometheus-community/postgres_exporter/releases) 0.21.1 against existing collector flags, database scope and labels.
- Evaluate [Prometheus](https://prometheus.io/download/) 3.13.7 and [Grafana](https://github.com/grafana/grafana/releases) 12.4.18 on copies of TSDB and Grafana state. Validate rules, provisioning, queries and rollback. Defer monitoring-init with this profile.
- Keep pinned CPython 3.11 slim Trixie pending equivalent full-stack tests. Alpine changes libc and wheel compatibility for CPU torch and native extensions. A minimal runtime lacking apt and dpkg would also invalidate existing evidence checks. No package removal assumed safe.

## Manual Azure sequence after clearance only

Use the [host, TLS, retention and recovery checklist](m14/AZURE.md). One private Linux x86-64 VM, separate persistent disk and off-VM backups, host TLS proxy and loopback dashboard. Single point of failure. Start sizing at 4 vCPU and 16 GiB. [East US 2 D4as v5 Linux estimate](https://whichvm.com/azure/d4as-v5) at USD 0.172/hour consumes about USD 1.38 for 8 hours or USD 125.56 for 730 hours in equivalent eligible credits. Add disks, snapshots, public IP, logs and transfer separately. Confirm rates and credit eligibility before provisioning. Deallocate between labs. Persistent resources still cost money.

Use the existing project name and volume identities. Prepare protected .env with production auth, exact HTTPS origin, registration off, unique credentials, Python writer, preview retention and paid providers disabled. Prestage model revisions and writable UID 10001 paths. Supply an independently reviewed compose.release.yml overriding every selected service image by digest, including both Kafka services. No such lock exists yet. Pause writers and verify coordinated backups and rollback first.

    export ANALYTICS_PROCESSOR=python
    dc() { docker compose -f docker-compose.yml -f compose.release.yml "$@"; }
    dc config --quiet
    dc config --images
    dc pull kafka postgres redis kafka-init migrate processor archive dashboard ingestor
    dc up -d --no-build --wait kafka postgres redis
    dc run --rm --no-deps kafka-init
    dc run --rm --no-deps migrate
    dc up -d --no-build --no-deps --wait processor archive dashboard
    curl -fsS http://127.0.0.1:8000/health/ready

Before pulling, stop if any selected reference lacks an approved digest. Verify schema, groups, HTTPS login and synthetic reconciliation before authorizing live intake. Then run `dc up -d --no-build --no-deps --wait ingestor`. Stop intake first on rollback and drain consumers. Preserve volumes.

Default services cover Bluesky time series and archiving. The dashboard requires the ML image even without embeddings. Enable intelligence for enriched facts, signals for sentiment, semantic for search and topics, scheduler for automated reports and alerts, and multi for additional sources when those capabilities are promised. A reduced pilot lacks those capabilities. dbt is batch-only. Defer destructive retention, Spark and the monitoring profile with substitute operational monitoring. No Spark deployment until independently cleared.
