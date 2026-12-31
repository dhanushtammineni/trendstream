# M14 real-world runbook · v1.0

Use a fresh disposable Compose project per attempt. Preserve the original stack, volumes, credentials, archives and checkpoints. A new live run observes different traffic. Use the saved aggregate evidence to review this run. Security clearance remains HOLD.

## Prerequisites

Windows, Docker Desktop running with storage on K, repository root on K, project Python 3.11.9, existing .env with POSTGRES_PASSWORD, standard local dashboard authentication, and the existing cached dependencies and model weights. No secrets are printed. Keep public registration disabled and use the standard local configuration. The evaluation uses the M14 accounts library directory from m14/run.py. Observed packages included aiokafka 0.12.0, asyncpg 0.30.0, PyArrow 26.0.1, DuckDB 2.0.1, HTTPX 0.28.1, FastAPI 0.165.2, torch 2.13.0+cpu and sentence-transformers 5.6.0. Use the pinned default models in semantic/config.py and intelligence/sentiment.py. Do not download missing models.

Run each block in order in PowerShell. Check every exit status. Stop on errors. Choose a fresh alphanumeric run name. The measured projects were tsreal26 and tsreal26b with run folders rw26 and rw26b. Never reuse those names. Only local ports 19092, 15433 and 16379 are used. The override is for the three named services only. The repository's main containers are not needed.

~~~powershell
git status --short
docker ps --format "{{.Names}} {{.Status}} {{.Ports}}"
Get-PSDrive C,K | Select-Object Name,Free
(Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory
$run = 'r' + (Get-Date -Format yyyyMMddHHmmss)
$dc = @('compose','-p',"ts$run",'-f','docker-compose.yml','-f','m14/real.yml')
$py = (Resolve-Path .venv/Scripts/python.exe).Path
$env:PYTHONPATH = (Resolve-Path data/m14/accounts/lib).Path
$env:HF_HOME = (Resolve-Path data/ml-cache).Path
$env:TEMP = $env:TMP = (Resolve-Path data/m14).Path
if ((Get-PSDrive C).Free -lt 6500000000 -or (Get-PSDrive K).Free -lt 10000000000 -or (Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory -lt 2600000) { throw 'Insufficient headroom' }
docker @dc up -d --wait --no-build --pull never postgres kafka redis
if ($LASTEXITCODE) { throw 'Compose failed' }
docker @dc ps
docker @dc exec -T postgres pg_isready -U trendstream
$run
~~~

## Intake and watchlist

Run the next block in the first shell. It creates and checks the empty evaluation topics, checks the ledger, then captures 60 minutes. While it runs, use a second terminal at the same root for the watchlist. No model is used during intake.

~~~powershell
& $py -B -m m14.real $run
~~~

In the second shell substitute the printed run name. Start promptly after the start marker appears. The watch process provisions an isolated evaluation account and revision, keeping its generated password in memory. It waits for the audit, then logs in and runs the API trials automatically. Keep this shell open.

~~~powershell
$run = 'REPLACE_WITH_RUN_NAME'
$env:PYTHONPATH = (Resolve-Path data/m14/accounts/lib).Path
$env:HF_HOME = (Resolve-Path data/ml-cache).Path
$env:TEMP = $env:TMP = (Resolve-Path data/m14).Path
if (Test-Path "data/m14/$run/start") { .venv/Scripts/python.exe -B -m m14.real_watch $run }
~~~

The runner samples free disk, Windows memory and CPU, Kafka committed lag, app counters and database bytes approximately every ten seconds. It stops intake at or below 6 GB on C, 10 GB on K or 1,050 MiB available RAM. For manual early stop create an empty file named stop in the new run folder. A guard stop is a partial run. Do not combine windows. Intake cancellation and archive flush generate expected cancellation outcomes. Keep private data on K. GitHub uses public requests with no token. The live source settings are in real.py.

## Reconcile and measure

After intake exits in the first shell, inspect the final aggregate row and reason. The commands below access only the isolated database. The audit runs additive migrations, compares the archive and ledger, submits 500 duplicate rows, previews retention, and materializes partial historical buckets without deleting detail. It must precede the watchlist backfill. Avoid concurrent manual execution of real_api.py.

~~~powershell
Get-Content "data/m14/$run/trace.jsonl" -Tail 1
(Get-Content "data/m14/$run/result.json" -Raw | ConvertFrom-Json).reason
docker @dc stop kafka
& $py -B -m m14.real_audit $run
~~~

Wait for the second shell to exit successfully. The first pilot instead ran real_api directly after audit and created a retrospective watchlist. The main run used real_watch. Only the full prospective run is used for the report.

~~~powershell
& $py -B -m m14.real_ml $run semantic
.\m14\real_sentiment.ps1 $run
docker @dc restart postgres
docker @dc exec -T postgres pg_isready -U trendstream
& $py -B -m m14.real_verify $run
& $py -B -m m14.real_charts $run
docker @dc stop postgres redis
git status --short
~~~

Wait for PostgreSQL readiness before verification. The ML image runs with networking disabled and read-only model input. Only the private inference folder is writable. No volume cleanup or publication is part of this procedure. The verification compares full aggregate keys, checks evidence against the archive, and reads history after restart. The chart utility runs the non-empty branch of the repository's dbt staging SQL in DuckDB with the path redirected to the evaluation archive. It runs consistency assertions and writes a CSV and SVG. The original filename-order diagnostic is retained separately. The corrected verifier selects the lowest offset on the single partition.

## Evidence and private review

The versioned report is [REAL_WORLD.md](REAL_WORLD.md). Public-safe evidence lives under results/rw26b. See audit.json for counts and millisecond histograms summarized as sample size, p50, p95 and p99. API and semantic JSON use the same ordering with microseconds. CSV latency values are milliseconds. The M14 in-memory API benchmark informed the ASGI approach. This run uses actual authentication, PostgreSQL and Redis. Existing synthetic benchmark rates are not included.

Keep all files under data/m14/RUN private. The review files contain untrusted public text. Use a local plain-text viewer, avoid external tools, and never commit their contents. The seed is 26. Reservoir sampling is deterministic for a given archive and filename order.

1. Provide two independent reviewers with separate private copies of review.json. Label sentiment toward the content as negative, neutral, positive or abstain for unclear or out-of-scope items. Keep inference/predictions.json hidden. Resolve disagreements before scoring, preserve exclusions and require at least 150 eligible validated examples. Report the class distributions and confusion matrix with reference classes as rows.
2. Keep relevance.json and ranking.json with the coordinator. Follow the [pooled review procedure](FINAL_AI.md#blinded-review-procedure) to create the blinded form and independently review the union of semantic and lexical candidates. Report recall relative to judged positives only.
3. Review grounding separately from citation existence. Compare numerical claims against the scoped database interval and independently check support in the attributed evidence. No paid or external provider is enabled.
