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
| `REDIS_URL` | `redis://localhost:6379/0` |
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
