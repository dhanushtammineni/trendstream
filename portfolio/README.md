# TrendStream portfolio snapshot

Open index.html directly in a modern browser. Only that file is needed for the offline demo. No service, model, credentials or network connection is required. Keep the source archive private.

## Runtime assessment • 26 December 2026

Full deployment remains on HOLD. The 60-minute ceiling included an early stop for impractical remediation. Saved hardened trial 51820779692 (data/m14/hardened-51820779692-1.zip) already established independent blockers. Counts below are historical scan rows per target, not fresh scans or distinct CVEs across images.

| Target | OS records | Python records | High | Critical | Runtime boundary |
|---|---:|---:|---:|---:|---|
| app | 87 | 28 | 53 | 0 | Kafka, PostgreSQL, FastAPI and authentication |
| archive | 87 | 29 | 53 | 0 | Shared app pins plus Arrow and Parquet |
| ML | 87 | 89 | 53 | 0 | Shared pins, CPU Torch and inference dependencies |
| PostgreSQL | 66 | — | 29 | 1 | PostgreSQL 16 and pgvector |

Compared trial inventory, declared dependencies, saved APT simulations, Dockerfile stages, docker/*.txt, docker/core_inventory.py and docker/verify_images.py. No OS -dev packages appeared in the three Python inventories. Their local image IDs differed from trial IDs. No substitution was made for release testing.

* The mount executable has no evident workload use or incoming declared dependency in those inventories. APT simulated removing only mount in all three. Debian classifies it as required. [Debian policy](https://www.debian.org/doc/debian-policy/ch-archive.html#priorities) warns of maintenance risk. Four associated rows would leave 49 high rows per image untouched. This does not justify removing libmount. Essential warnings also rule out treating successful dry runs for util-linux, perl-base and ncurses-bin as safe removals.
* An archive worker does not start a web server, but its shared manifest still requires the web stack. Splitting pins would leave the OS blockers. Preserve package databases and the SQLite dependency of liblastlog2-2.
* Read-only inspection of the cached trial pgvector repository digest corroborated PostgreSQL 16 dependencies on libxml2 directly and via libxslt1.1. The critical row concerns libxml2. Keep libpq authentication dependencies and backup tools. The interactive pager less appears unnecessary for unattended operation but has no blocking row or demonstrated supported removal path. Local metadata inspection was not an identity or integration pass.

No supported removal met the criteria. No build, mutation, integration rerun or new clearance. Reopen only with evidence of a supported change addressing the blockers, then run the complete existing gates on those exact images.

## Reproduction

From the repository root with the original private archive and project environment available, run

    .venv\Scripts\python.exe -B portfolio/build_snapshot.py

This verifies the rw26b evidence hashes and compares the reconstructed aggregate JSON to the embedded payload. The optional --write flag replaces only that block. Captions and dates are specific to rw26b. Review them separately before changing datasets.

The Bluesky window ran 04:33:42.266366–05:33:42.319403 UTC on 26 December 2026. The first offset per event key determines its ingestion bin. One duplicate among 110,844 deliveries leaves 110,843 posts. Distinct author counts cannot be summed across minutes. Small language categories are pooled. No text, identities or individual hashtags are exported.

Backend results cover three sources and in-process authenticated requests. Research rate limits count separately from successful throughput. Commit latency ends at database commit return. Replay was isolated. Search latency does not establish relevance. No production capacity or independent AI quality claim follows from these measurements.

Offline Chrome checks covered desktop and narrow layouts, metric selection, five-minute grouping, language dialog, navigation, concurrency controls and CSV row counts (60 minute rows and 21 benchmark rows). No deployment was performed.
