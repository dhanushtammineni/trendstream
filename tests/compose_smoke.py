"""Run a synthetic end-to-end check in a fresh, isolated Compose project."""
import argparse
import json
import os
import subprocess
import tempfile
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.error import URLError
from http.cookiejar import CookieJar
from secrets import token_urlsafe
from urllib.request import HTTPCookieProcessor, Request, build_opener, urlopen

from compose_jetstream import POST_COUNT, RAIL
from compose_monitoring import Monitoring

ROOT = Path(__file__).resolve().parents[1]


def eventually(label, ready, seconds=90):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            if ready():
                return
        except (URLError, TimeoutError, subprocess.CalledProcessError, FileNotFoundError):
            pass
        time.sleep(1)
    raise AssertionError(f"Timed out waiting for {label}")


dashboard_client = build_opener(HTTPCookieProcessor(CookieJar()))
dashboard_origin = None


SMOKE_PASSWORD = token_urlsafe(30)


def sign_in(address):
    global dashboard_origin
    if dashboard_origin == address:
        return
    dashboard_origin = address
    body = {"login":"smoke-user","password":SMOKE_PASSWORD}
    request(address, "/api/auth/register", body)
    request(address, "/api/auth/login", body)


def request(base, path, data=None):
    body = json.dumps(data).encode() if data is not None else None
    req = Request(base + path, data=body, headers={"Content-Type": "application/json"})
    if base == dashboard_origin:
        req.add_header("X-TrendStream", "1")
    with (dashboard_client.open if base == dashboard_origin else urlopen)(req, timeout=30) as response:
        return json.load(response)


def snapshot_received(base):
    with dashboard_client.open(f"{base}/api/events?minutes=15", timeout=5) as response:
        assert response.headers.get_content_type() == "text/event-stream"
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            line = response.readline()
            if not line:
                return False
            if line.startswith(b"data: ") and json.loads(line[6:])["total_posts"] == POST_COUNT:
                return True
    return False


def smoke(compose, *, spark, monitoring):
    def scalar(query):
        return compose("exec", "-T", "postgres", "psql", "-v", "ON_ERROR_STOP=1",
                       "-U", "trendstream", "-d", "trendstream", "-Atc", query, capture=True).strip()

    def kafka_offsets(topic):
        return compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-get-offsets.sh",
                       "--bootstrap-server", "kafka:29092", "--topic", topic, capture=True)

    if spark:
        compose("up", "-d", "--wait", "--wait-timeout", "120", "postgres", "kafka")
        compose("run", "--rm", "--no-deps", "-e", "RUN_SPARK_INTEGRATION=1", "spark",
                "python", "-m", "unittest", "discover", "-s", "tests", "-p", "test_spark_integration.py", "-v")
    start = time.monotonic()
    if spark:
        services = ["ingestor", "spark"]
        if monitoring:
            services += ["archive", "dashboard", "prometheus", "grafana", "kafka-exporter",
                         "postgres-exporter", "redis-exporter"]
        compose("up", "-d", "--wait", "--wait-timeout", "120", *services)
    else:
        compose("up", "-d", "--wait", "--wait-timeout", "120")
    print(f"Compose startup excluding builds: {time.monotonic() - start:.1f}s", flush=True)
    eventually("PostgreSQL aggregate", lambda: scalar("SELECT sum(post_count) FROM post_counts") == str(POST_COUNT))
    print(f"First aggregate excluding builds: {time.monotonic() - start:.1f}s", flush=True)
    monitor = Monitoring(compose, eventually, request) if monitoring else None
    if monitor:
        monitor.initial_metrics("spark" if spark else "python")
    if spark:
        compose("stats", "--no-stream")
        rejected = compose("run", "--rm", "--no-deps", "processor", rejected=True)
        assert "Set ANALYTICS_PROCESSOR=python" in rejected
        rejected = compose("run", "--rm", "--no-deps", "-e", "ANALYTICS_PROCESSOR=python", "processor",
                           rejected=True)
        assert "already owns these aggregate tables" in rejected
        def spark_metadata():
            return compose("exec", "-T", "spark", "python", "-c",
                           "from pathlib import Path; "
                           "print(Path('/spark-data/checkpoints/analytics/metadata').read_bytes().hex())",
                           capture=True).strip()

        identity = spark_metadata()
        compose("restart", "spark")
        eventually("Spark query restarted", lambda: compose("logs", "--no-color", "spark", capture=True)
                   .count("Spark analytics query started") == 2)
        assert spark_metadata() == identity
        assert scalar("SELECT sum(post_count) FROM post_counts") == str(POST_COUNT)
        return

    rejected = compose("run", "--rm", "--no-deps", "processor", rejected=True)
    assert "already owns these aggregate tables" in rejected
    eventually("raw Kafka offsets", lambda: ":0:16" in kafka_offsets("bluesky.posts.raw"))
    eventually("DLQ Kafka offset", lambda: ":0:1" in kafka_offsets("bluesky.posts.dlq"))
    eventually("Parquet flush", lambda: compose(
        "exec", "-T", "archive", "find", "/app/data/raw", "-type", "f", "-name", "*.parquet",
        "-print", "-quit", capture=True).strip())
    compose("run", "--rm", "--no-deps", "dbt")
    compose("run", "--rm", "--no-deps", "dbt", "python", "-c",
            "import duckdb; db = duckdb.connect('../data/analytics.duckdb', read_only=True); "
            f"assert db.execute('SELECT count(*) FROM stg_posts').fetchone() == ({POST_COUNT},)")

    address = "http://" + compose("port", "dashboard", "8000", capture=True).strip()
    sign_in(address)
    assert request(address, "/health/ready")["redis"]
    eventually("SSE snapshot", lambda: snapshot_received(address))
    compose("--profile", "semantic", "up", "-d", "--wait", "--wait-timeout", "120", "embeddings", "topics")
    eventually("embeddings", lambda: scalar("SELECT count(*) FROM semantic_embeddings") == str(POST_COUNT), 240)

    def topics_ready():
        latest = request(address, "/api/topics")
        return latest and sorted(topic["member_count"] for topic in latest["topics"]) == [8, 8]

    eventually("two persisted topic clusters", topics_ready)
    if monitor:
        monitor.expect("up{job=~'embeddings|topics'}", [1, 1])
        monitor.expect("trendstream_embeddings_total", [POST_COUNT])
        monitor.expect("trendstream_topic_clusters", [2])
    latest = request(address, "/api/topics")
    summary = request(address, f"/api/topics/{latest['run_id']}/{latest['topics'][0]['cluster_index']}/summary", {})
    assert summary["reason"] == "provider_not_configured"
    matches = request(address, "/api/search", {"query": RAIL, "top_k": 3})["matches"]
    assert len(matches) == 3 and all(match["post_text"] == RAIL for match in matches)
    compose("exec", "-T", "dashboard", "python", "-c",
            "import os, torch; assert os.getuid() != 0 and torch.version.cuda is None")
    compose("stats", "--no-stream")

    # The checkpoint is owner-readable on Linux. Compose exec uses the ingestor's UID.
    checkpoint = "/app/checkpoints/jetstream.checkpoint.json"

    def read_checkpoint():
        return json.loads(compose("exec", "-T", "ingestor", "cat", checkpoint, capture=True))

    eventually("checkpoint", read_checkpoint)
    saved = read_checkpoint()
    compose("restart", "ingestor")
    eventually("reconnect with persisted rewind", lambda: f"cursor={saved['time_us'] - 5_000_000}" in
               compose("logs", "--no-color", "fixture", capture=True))
    eventually("replayed Kafka records", lambda: ":0:32" in kafka_offsets("bluesky.posts.raw"))
    assert read_checkpoint() == saved
    if monitor:
        monitor.expect("trendstream_ingestor_checkpoint_recoveries_total", [1])
        monitor.failure_checks(address, snapshot_received)
    compose("stop", "ingestor", "processor", "archive", "embeddings", "topics")
    compose("restart", "postgres", "kafka")
    compose("up", "-d", "--wait", "--wait-timeout", "120", "postgres", "kafka")
    assert scalar("SELECT sum(post_count) FROM post_counts") == str(POST_COUNT)
    assert scalar("SELECT count(*) FROM semantic_embeddings") == str(POST_COUNT)
    # Restore only inside the synthetic smoke project, into a fresh database.
    compose("exec", "-T", "postgres", "sh", "-ec", """
        dump=$(mktemp)
        trap 'rm -f "$dump"' EXIT
        pg_dump -U trendstream -Fc -f "$dump" trendstream
        createdb -U trendstream -T template0 smoke_restore
        pg_restore -U trendstream --exit-on-error -d smoke_restore "$dump"
    """)
    for table in ("processed_events", "active_users", "post_counts", "semantic_embeddings"):
        query = f"SELECT count(*) FROM {table}"
        restored = compose("exec", "-T", "postgres", "psql", "-v", "ON_ERROR_STOP=1",
                           "-U", "trendstream", "-d", "smoke_restore", "-Atc", query,
                           capture=True).strip()
        assert restored == scalar(query) and int(restored) > 0, table
    restored_vector = compose(
        "exec", "-T", "postgres", "psql", "-v", "ON_ERROR_STOP=1", "-U", "trendstream",
        "-d", "smoke_restore", "-Atc",
        "SELECT extversion, EXISTS (SELECT 1 FROM pg_index WHERE "
        "indexrelid = to_regclass('semantic_embeddings_cosine') AND "
        "indrelid = 'semantic_embeddings'::regclass AND indisvalid AND indisready), "
        "(SELECT count(*) FROM (SELECT event_id FROM semantic_embeddings ORDER BY embedding <=> "
        "(SELECT embedding FROM semantic_embeddings LIMIT 1) LIMIT 1) AS nearest) "
        "FROM pg_extension WHERE extname = 'vector'", capture=True).strip()
    assert restored_vector == "0.8.7|t|1", restored_vector
    print("Synthetic PostgreSQL restore verified across four tables and vector lookup", flush=True)

    expected_offset = POST_COUNT * (3 if monitor else 2)
    assert f":0:{expected_offset}" in kafka_offsets("bluesky.posts.raw")
    compose("run", "--rm", "--no-deps", "-e", "RUN_SEMANTIC_INTEGRATION=1", "embeddings",
            "python", "-m", "unittest", "discover", "-s", "tests", "-p", "test_semantic_integration.py", "-v")


def intelligence_smoke(compose, *, monitoring):
    compose("up", "-d", "--wait", "--wait-timeout", "120", "dashboard", "intelligence")
    compose("exec", "-T", "intelligence", "python", "-m", "intelligence.cli", "seed")
    address = "http://" + compose("port", "dashboard", "8000", capture=True).strip()
    sign_in(address)
    # The disposable project has a single synthetic owner and demo project.
    compose("exec","-T","postgres","psql","-v","ON_ERROR_STOP=1","-U","trendstream","-d","trendstream","-c",
            "UPDATE bi_projects SET workspace_key=(SELECT space FROM ts_members) WHERE workspace_key='local'")
    projects = request(address, "/api/intelligence/projects")
    watchlist = projects[0]["watchlists"][0]
    endpoint = f"/api/intelligence/watchlists/{watchlist['id']}/analytics"
    stamp = datetime.now(UTC)
    event = {"kind": "commit", "did": "did:plc:synthetic-intelligence", "time_us": int(stamp.timestamp() * 1_000_000),
             "commit": {"collection": "app.bsky.feed.post", "operation": "create", "rkey": "demo",
                        "record": {"text": "OpenAI ChatGPT and Anthropic Claude model #synthetic"}}}
    produce = """import asyncio, os, sys
from aiokafka import AIOKafkaProducer
async def main():
    async with AIOKafkaProducer(bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"]) as producer:
        for _ in range(2):
            await producer.send_and_wait(os.environ["KAFKA_RAW_TOPIC"], sys.argv[1].encode())
asyncio.run(main())
"""
    compose("exec", "-T", "intelligence", "python", "-c", produce, json.dumps(event))
    query = {"start": (stamp - timedelta(minutes=1)).isoformat(),
             "end": (stamp + timedelta(microseconds=1)).isoformat(),
             "entities": ["openai", "anthropic"]}
    eventually("Intelligence report", lambda: request(address, endpoint, query)["total_mentions"] == 2)
    compose("restart", "intelligence")
    eventually("Intelligence worker restarted", lambda: compose(
        "exec", "-T", "intelligence", "python", "-c",
        "import os; assert os.getuid() != 0", capture=True
    ) is not None)
    result = request(address, endpoint, query)
    assert result["total_mentions"] == 2 and result["unique_authors"] == 1
    assert len(result["posts"]) == 1 and result["posts"][0]["source_url"].startswith("https://bsky.app/")
    # A running container alone cannot prove that consumption resumed after restart.
    fresh = datetime.now(UTC)
    event["time_us"] = int(fresh.timestamp() * 1_000_000)
    event["commit"]["rkey"] = "after-restart"
    query["end"] = (fresh + timedelta(microseconds=1)).isoformat()
    compose("exec", "-T", "intelligence", "python", "-c", produce, json.dumps(event))
    eventually("fresh Intelligence event after restart", lambda: request(address, endpoint, query)["total_mentions"] == 4)
    result = request(address, endpoint, query)
    assert result["unique_authors"] == 1 and len(result["posts"]) == 2
    assert any(post["source_url"].endswith("/after-restart") for post in result["posts"])
    assert result["sentiment"]["unavailable"] == 4
    assert request(address, endpoint.replace("/analytics", "/anomalies"), query) == []
    with urlopen(address + "/static/intelligence.js", timeout=5) as response:
        assert b"Unusual activity" in response.read()
    print("Intelligence restart verified with fresh evidence and four mentions", flush=True)
    for source, url in (("github","https://github.com/example/test/issues/1#issuecomment-42"),
                        ("hackernews","https://news.ycombinator.com/item?id=42")):
        mixed = dict(event, source=source, schema_version=1, event_type="comment",
                     ingested_us=event["time_us"], did=source+":42", metadata={}, source_url=url,
                     commit=dict(event["commit"], collection="ts.comment", rkey="42"))
        compose("exec", "-T", "intelligence", "python", "-c", produce, json.dumps(mixed))
        filtered = dict(query, source=source)
        eventually("source-filtered matches", lambda: request(address, endpoint, filtered)["total_mentions"] == 2)
        assert request(address, endpoint, filtered)["posts"][0]["source_url"] == url
    assert request(address, endpoint, query)["total_mentions"] == 8
    with dashboard_client.open(address + "/intelligence", timeout=5) as response:
        assert b"Competitive intelligence" in response.read()
    if monitoring:
        monitor = Monitoring(compose, eventually, request)
        monitor.expect('up{job="intelligence"}', [1])
        dashboard = "/api/dashboards/uid/trendstream-intelligence"
        eventually("Intelligence Grafana dashboard", lambda: monitor.grafana_request(dashboard)["dashboard"]["panels"])
        for panel in monitor.grafana_request(dashboard)["dashboard"]["panels"]:
            for target in panel["targets"]:
                assert monitor.query(target["expr"].replace("$__rate_interval", "1m"), grafana=True)["status"] == "success"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--spark", action="store_true")
    parser.add_argument("--monitoring", action="store_true")
    parser.add_argument("--refreshed", action="store_true", help="Use hosted package refresh override")
    parser.add_argument("--candidates", action="store_true", help="Use M14 infrastructure candidates")
    parser.add_argument("--intelligence", action="store_true")
    parser.add_argument("--fresh", action="store_true", help="Pull bases and rebuild without layer reuse")
    parser.add_argument("--hardened", action="store_true", help="Hosted isolated DHI trial")
    args = parser.parse_args()
    if args.hardened and (args.spark or not (args.fresh and args.refreshed and args.monitoring
                                             and args.intelligence and os.getenv("GITHUB_ACTIONS") == "true")):
        parser.error("Use the dedicated hosted hardened trial workflow")
    data = ROOT / "data"
    data.mkdir(exist_ok=True)
    scratch = Path(tempfile.mkdtemp(prefix="compose-test-", dir=data))
    scratch.chmod(0o755)
    for name in ("checkpoints", "raw", "hub", "spark"):
        (scratch / name).mkdir()
    # Use fixture settings even when a local shell exports application configuration.
    prefixes = ("ANALYTICS_", "APP_IMAGE", "ARCHIVE_", "CHECKPOINT_", "COMPOSE_", "CONTAINER_DATABASE_URL",
                "DASHBOARD_", "DATABASE_URL", "DBT_IMAGE", "EMBEDDING_", "JETSTREAM_", "KAFKA_", "ML_IMAGE",
                "POSTGRES_", "RAG_", "REDIS_URL", "SEMANTIC_", "SPARK_", "TOPIC_",
                "METRICS_", "PROMETHEUS_", "GRAFANA_", "MONITORING_", "INTELLIGENCE_", "SIGNAL_", "RESEARCH_")
    env = {key: value for key, value in os.environ.items() if not key.startswith(prefixes)}
    env.update(COMPOSE_TEST_DIR=scratch.as_posix(), ANALYTICS_PROCESSOR="spark" if args.spark else "python")
    if args.monitoring:
        env.update(MONITORING_DATA_DIR=(scratch / "monitoring").as_posix(), GRAFANA_ADMIN_PASSWORD="compose-test")
        # The evidence collector verifies :local on the disposable trial runner.
        tag = "local" if args.hardened else "monitoring-test"
        env.update({f"{name}_IMAGE": f"trendstream-{name.lower()}:{tag}"
                    for name in ("APP", "ARCHIVE", "ML", "SPARK", "DBT")})
    env.update(RETENTION_MODE="preview", EXPIRE_PARQUET="0", KAFKA_RETENTION_MODE="preview",
               GITHUB_TOKEN="", GITHUB_REPOSITORIES="")
    command = [
        "docker", "compose", "--env-file", "docker/ci.env",
        "-p", scratch.name, "-f", "docker-compose.yml", "-f", "docker/compose.test.yml",
        "--profile", "test",
    ]
    if args.candidates or args.refreshed:
        command += ["-f", "docker/compose.candidates.yml"]
    if args.hardened:
        command += ["-f", "docker/compose.hardened.yml"]
    if args.refreshed:
        command += ["-f", "evidence/refreshed.json"]
    if args.spark:
        command += ["--profile", "spark"]
    if args.monitoring:
        command += ["--profile", "monitoring"]

    def compose(*arguments, capture=False, rejected=False, check=True):
        result = subprocess.run(command + list(arguments), cwd=ROOT, env=env, check=check and not rejected,
                                text=True, capture_output=capture or rejected, timeout=600)
        if rejected:
            assert result.returncode != 0, "Expected analytics writer startup to be rejected"
            return result.stdout + result.stderr
        return result.stdout

    services = ("ingestor", "spark") if args.spark else ("ingestor", "archive", "dashboard", "dbt")
    if args.spark and args.monitoring:
        services += ("archive", "dashboard")
    if args.intelligence:
        services += ("intelligence", "dashboard") if "dashboard" not in services else ("intelligence",)
    try:
        compose("--profile", "*", "config", "--quiet")
        compose("run", "--rm", "--no-deps", "fixture-storage")
        compose("build", *(["--pull", "--no-cache"] if args.fresh else []), *services)
        config = json.loads(compose("--profile", "*", "config", "--format", "json", capture=True))
        images = [config["services"][name]["image"] for name in services]
        subprocess.run(["docker", "image", "inspect", "--format", "{{index .RepoTags 0}} {{.Size}} bytes",
                        *sorted(set(images))], check=True)
        if args.hardened:
            # DHI creates the database but does not run docker-entrypoint-initdb.d.
            # Only apply the fixture schema in this fresh project's private volume.
            compose("up", "-d", "--wait", "--wait-timeout", "120", "postgres")
            compose("exec", "-T", "postgres", "psql", "-X", "-v", "ON_ERROR_STOP=1",
                    "-U", "trendstream", "-d", "trendstream", "-f", "/fixture/init.sql",
                    "-f", "/fixture/semantic.sql")
        smoke(compose, spark=args.spark, monitoring=args.monitoring)
        if args.intelligence:
            intelligence_smoke(compose, monitoring=args.monitoring)
        print(f"Compose integration passed. Synthetic artifacts: {scratch}", flush=True)
    except BaseException:
        compose("--profile", "*", "logs", "--no-color", "--tail", "30", check=False)
        raise
    finally:
        compose("--profile", "*", "down", check=False)


if __name__ == "__main__":
    main()
