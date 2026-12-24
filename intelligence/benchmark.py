"""Four-case Kafka/PostgreSQL benchmark using actual container worker entry points."""
import argparse
import asyncio
import json
import os
import statistics
import subprocess
import time
from datetime import UTC, datetime
from pathlib import Path

from aiokafka.admin import AIOKafkaAdminClient

from spark_streaming.fixtures import event, namespace

from .cli import seed

ROOT = Path(__file__).resolve().parents[1]


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, encoding="utf-8", stderr=subprocess.STDOUT).strip()


def start(args, case, name, module, image, engine, spark_data):
    is_spark = engine == "spark" and module == "spark_streaming.main"
    options = {
        "DATABASE_URL": args.container_db, "KAFKA_BOOTSTRAP_SERVERS": args.container_kafka,
        "KAFKA_RAW_TOPIC": case, "ANALYTICS_SCHEMA": case, "ANALYTICS_PROCESSOR": engine,
        "KAFKA_CONSUMER_GROUP": case, "INTELLIGENCE_SCHEMA": case, "KAFKA_INTELLIGENCE_GROUP": case + "_bi",
        "SPARK_CHECKPOINT_PATH": "/spark-data/checkpoint", "SPARK_LOCAL_DIRS": "/spark-data/local",
        "HOME": "/tmp", "SPARK_TRIGGER_MS": "2000", "PYTHONDONTWRITEBYTECODE": "1",
    }
    env = [item for key, value in options.items() for item in ("-e", f"{key}={value}")]
    mount = ["--mount", f"type=bind,source={spark_data},target=/spark-data"] if is_spark else []
    docker("run", "-d", "--name", name, "--network", args.network, "--workdir", "/app",
           "--mount", f"type=bind,source={ROOT},target=/src,readonly", "-e", "PYTHONPATH=/src",
           "--user", "65534:65534" if is_spark else "10001:10001",
           *mount, *env, image, "python", "-B", "-m", module)


def identity(index):
    return f"did:plc:synthetic{index % 137}:app.bsky.feed.post:{index}"


def docker_stats(names):
    lines = docker("stats", "--no-stream", "--format", "{{json .}}", *names).splitlines()
    return {row["Name"]: {"cpu_percent": float(row["CPUPerc"].rstrip("%")),
                          "memory": row["MemUsage"].split(" / ")[0]}
            for row in map(json.loads, lines)}


def memory_bytes(text):
    for unit, scale in (("GiB", 1024**3), ("MiB", 1024**2), ("KiB", 1024), ("B", 1)):
        if text.endswith(unit):
            return round(float(text[:-len(unit)]) * scale)
    raise ValueError(text)


async def run_case(args, engine, enabled, folder):
    names = []
    async with namespace("bi_bench", partitions=2) as (case, db, producer):
        await db.execute((ROOT / "sql/migrations/002_intelligence.sql").read_text(encoding="ascii"))
        await db.execute((ROOT / "intelligence/003_signals.sql").read_text(encoding="ascii"))
        await seed(db)
        baseline = await storage(db)
        name = case + "-analytics"
        module = "spark_streaming.main" if engine == "spark" else "processor.main"
        spark_data = folder / f"spark-work-{int(enabled)}"
        if engine == "spark":
            spark_data.mkdir()
        try:
            await asyncio.to_thread(start, args, case, name, module,
                                    args.spark_image if engine == "spark" else args.app_image, engine, spark_data)
            names.append(name)
            if enabled:
                await asyncio.to_thread(start, args, case, case + "-intelligence",
                                        "intelligence.worker", args.app_image, engine, spark_data)
                names.append(case + "-intelligence")
            sent_at = {}
            async def send(index):
                row = event(index, datetime.now(UTC))
                row["commit"]["record"]["text"] = (
                    "OpenAI ChatGPT and Anthropic Claude model #synthetic" if index % 4 == 0
                    else "Unrelated synthetic discussion #synthetic"
                )
                await producer.send_and_wait(case, json.dumps(row).encode(), partition=index % 2)
                sent_at[index] = time.monotonic()

            await send(0)
            async with asyncio.timeout(90):
                while not await db.fetchval("SELECT count(*) FROM processed_events") or (
                    enabled and not await db.fetchval("SELECT count(*) FROM bi_matches")
                ):
                    if not await asyncio.to_thread(running, names):
                        raise RuntimeError("A benchmark worker exited during warmup. Check the retained logs.")
                    await asyncio.sleep(.5)
            admin = AIOKafkaAdminClient(bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"])
            try:
                await admin.start()
                result = await measure(args, db, admin, names, engine, enabled, case, send, sent_at, spark_data)
            finally:
                await admin.close()
            result["intelligence_storage_delta_bytes"] = await storage(db) - baseline
            return result
        finally:
            for container in reversed(names):
                logs = await asyncio.to_thread(docker, "logs", container)
                (folder / f"{engine}-{int(enabled)}-{container.rsplit('-',1)[-1]}.log").write_text(logs, encoding="utf-8")
                await asyncio.to_thread(docker, "rm", "-f", container)


async def storage(db):
    return await db.fetchval("""
        SELECT coalesce(sum(pg_total_relation_size(c.oid)),0)::bigint FROM pg_class c
        JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=current_schema()
        AND c.relname LIKE 'bi\_%' AND c.relkind='r'
    """)


def running(names):
    return all(line == "true" for line in docker(
        "inspect", "--format", "{{.State.Running}}", *names
    ).splitlines())


def spark_offsets(checkpoint):
    commits = [path for path in (checkpoint / "commits").glob("*") if path.name.isdigit()]
    if not commits:
        return 0
    batch = max(int(path.name) for path in commits)
    offsets = (checkpoint / "offsets" / str(batch)).read_text(encoding="utf-8").splitlines()
    topics = json.loads(offsets[-1])
    return sum(offset for partitions in topics.values() for offset in partitions.values())


async def measure(args, db, admin, names, engine, enabled, topic, send, sent_at, spark_data):
    count = args.rate * args.seconds
    started = time.monotonic()
    async def feed():
        for first in range(1, count + 1, 10):
            await asyncio.sleep(max(0, started + (first - 1) / args.rate - time.monotonic()))
            await asyncio.gather(*(send(index) for index in range(first, min(first + 10, count + 1))))
    feeder = asyncio.create_task(feed())
    pending = set(range(1, count + 1))
    bi_pending = {index for index in pending if index % 4 == 0} if enabled else set()
    latency, bi_latency, samples = [], [], []
    analytics_backlog = bi_backlog = kafka_lag = analytics_lag = 0
    next_sample = started
    sample_task = None
    analytics_done = None
    try:
        async with asyncio.timeout(args.seconds + 90):
            while pending or bi_pending or not feeder.done():
                if feeder.done():
                    feeder.result()
                now = time.monotonic()
                for group, table, timings in ((pending, "processed_events", latency),
                                              (bi_pending, "bi_posts", bi_latency)):
                    indexes = group.intersection(sent_at)
                    visible = await db.fetch(f"SELECT event_id FROM {table} WHERE event_id=ANY($1::text[])",
                                             [identity(index) for index in indexes])
                    for row in visible:
                        index = int(row["event_id"].rsplit(":", 1)[-1])
                        group.remove(index)
                        timings.append(time.monotonic() - sent_at[index])
                if not pending and analytics_done is None:
                    analytics_done = time.monotonic()
                analytics_backlog = max(analytics_backlog, len(pending.intersection(sent_at)))
                bi_backlog = max(bi_backlog, len(bi_pending.intersection(sent_at)))
                if sample_task and sample_task.done():
                    samples.append(sample_task.result())
                    sample_task = None
                if now >= next_sample and not sample_task:
                    sample_task = asyncio.create_task(asyncio.to_thread(docker_stats, names))
                    next_sample = now + 2
                    if engine == "spark":
                        analytics_offset = spark_offsets(spark_data / "checkpoint")
                    else:
                        offsets = await admin.list_consumer_group_offsets(topic)
                        analytics_offset = sum(max(0, value.offset) for value in offsets.values())
                    analytics_lag = max(analytics_lag, len(sent_at) - analytics_offset)
                    if enabled:
                        offsets = await admin.list_consumer_group_offsets(topic + "_bi")
                        committed = sum(max(0, value.offset) for value in offsets.values())
                        kafka_lag = max(kafka_lag, len(sent_at) - committed)
                await asyncio.sleep(.1)
        if sample_task:
            samples.append(await sample_task)
    finally:
        if not feeder.done():
            feeder.cancel()
            await asyncio.gather(feeder, return_exceptions=True)
    assert await db.fetchval("SELECT count(*) FROM processed_events") == count + 1
    assert await db.fetchval("SELECT count(*) FROM bi_matches") == (2 * (count // 4 + 1) if enabled else 0)
    def timings(values):
        if not values:
            return None
        ordered = sorted(values)
        return {"p50_ms": round(statistics.median(ordered) * 1000, 1),
                "p95_ms": round(ordered[int(.95 * (len(ordered) - 1))] * 1000, 1)}
    return {
        "engine": engine, "intelligence": enabled, "events": count, "offered_posts_per_second": args.rate,
        "analytics_posts_per_second": round(count / (analytics_done - started), 1),
        "analytics_latency": timings(latency), "intelligence_latency": timings(bi_latency),
        "analytics_peak_unpersisted_records": analytics_backlog,
        "analytics_peak_sampled_offset_lag": analytics_lag,
        "intelligence_peak_unpersisted_matching_posts": bi_backlog if enabled else None,
        "intelligence_peak_sampled_committed_offset_lag": kafka_lag if enabled else None,
        "containers": {name.rsplit("-", 1)[-1]: {
            "mean_sampled_cpu_percent": round(statistics.mean(s[name]["cpu_percent"] for s in samples), 2),
            "peak_sampled_memory_bytes": max(memory_bytes(s[name]["memory"]) for s in samples)
        } for name in names},
    }


async def main(args):
    if not 10 <= args.rate <= 1000 or not 5 <= args.seconds <= 120:
        raise ValueError("Use 10–1000 posts/s and 5–120 seconds")
    output = ROOT / "data" / "intelligence-benchmark" / datetime.now(UTC).strftime("%Y%m%d-%H%M%S")
    output.mkdir(parents=True)
    results = []
    for engine in ("python", "spark"):
        for enabled in (False, True):
            results.append(await run_case(args, engine, enabled, output))
            (output / "results.json").write_text(json.dumps(results, indent=2), encoding="utf-8")
            print(json.dumps(results[-1]), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--network", required=True)
    parser.add_argument("--container-db", required=True)
    parser.add_argument("--container-kafka", required=True)
    parser.add_argument("--app-image", default="trendstream-app:local")
    parser.add_argument("--spark-image", default="trendstream-spark:3.5.10")
    parser.add_argument("--rate", type=int, default=100)
    parser.add_argument("--seconds", type=int, default=15)
    asyncio.run(main(parser.parse_args()))
