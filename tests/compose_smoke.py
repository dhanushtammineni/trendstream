"""Run a synthetic end-to-end check in a fresh, isolated Compose project."""
import argparse
import json
import os
import subprocess
import tempfile
import time
from pathlib import Path
from urllib.error import URLError
from urllib.request import Request, urlopen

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


def request(base, path, data=None):
    body = json.dumps(data).encode() if data is not None else None
    req = Request(base + path, data=body, headers={"Content-Type": "application/json"})
    with urlopen(req, timeout=30) as response:
        return json.load(response)


def snapshot_received(base):
    with urlopen(f"{base}/api/events?minutes=15", timeout=5) as response:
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
    expected_offset = POST_COUNT * (3 if monitor else 2)
    assert f":0:{expected_offset}" in kafka_offsets("bluesky.posts.raw")
    compose("run", "--rm", "--no-deps", "-e", "RUN_SEMANTIC_INTEGRATION=1", "embeddings",
            "python", "-m", "unittest", "discover", "-s", "tests", "-p", "test_semantic_integration.py", "-v")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--spark", action="store_true")
    parser.add_argument("--monitoring", action="store_true")
    args = parser.parse_args()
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
                "METRICS_", "PROMETHEUS_", "GRAFANA_", "MONITORING_")
    env = {key: value for key, value in os.environ.items() if not key.startswith(prefixes)}
    env.update(COMPOSE_TEST_DIR=scratch.as_posix(), ANALYTICS_PROCESSOR="spark" if args.spark else "python")
    if args.monitoring:
        env.update(MONITORING_DATA_DIR=(scratch / "monitoring").as_posix(), GRAFANA_ADMIN_PASSWORD="compose-test")
        env.update({f"{name}_IMAGE": f"trendstream-{name.lower()}:monitoring-test"
                    for name in ("APP", "ARCHIVE", "ML", "SPARK", "DBT")})
    command = [
        "docker", "compose", "--env-file", "docker/ci.env",
        "-p", scratch.name, "-f", "docker-compose.yml", "-f", "docker/compose.test.yml",
        "--profile", "test",
    ]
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
    try:
        compose("--profile", "*", "config", "--quiet")
        compose("run", "--rm", "--no-deps", "fixture-storage")
        compose("build", *services)
        config = json.loads(compose("--profile", "*", "config", "--format", "json", capture=True))
        images = [config["services"][name]["image"] for name in services]
        subprocess.run(["docker", "image", "inspect", "--format", "{{index .RepoTags 0}} {{.Size}} bytes",
                        *sorted(set(images))], check=True)
        smoke(compose, spark=args.spark, monitoring=args.monitoring)
        print(f"Compose integration passed. Synthetic artifacts: {scratch}", flush=True)
    except BaseException:
        compose("--profile", "*", "logs", "--no-color", "--tail", "30", check=False)
        raise
    finally:
        compose("--profile", "*", "down", check=False)


if __name__ == "__main__":
    main()
