"""Compare actual processor entry points against identical paced synthetic streams."""
import argparse
import asyncio
import csv
import json
import os
import statistics
import sys
import time
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path

import psutil
from aiokafka.admin import AIOKafkaAdminClient

from .fixtures import event, namespace


def encode(record):
    return json.dumps(record, ensure_ascii=False).encode()


def event_id(index):
    return f"did:plc:synthetic{index % 137}:app.bsky.feed.post:{index}"


def check_alive(process, log_path):
    if process.returncode is not None:
        raise RuntimeError(f"Processor exited with {process.returncode}; see {log_path}")


async def stop(process):
    if process.returncode is None:
        process.terminate()
        try:
            await asyncio.wait_for(process.wait(), 25)
        except TimeoutError:
            process.kill()
            await process.wait()


def sample_process(parent, cpu):
    rss = 0
    for process in [parent, *parent.children(recursive=True)]:
        try:
            times = process.cpu_times()
            cpu[process.pid] = times.user + times.system
            rss += process.memory_info().rss
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue
    return rss


async def verify_reference(db, amount, base):
    missing = await db.fetchval("""
        SELECT count(*) FROM generate_series(0,$1::integer) AS expected(i)
        WHERE NOT EXISTS (SELECT FROM processed_events
          WHERE event_id = format('did:plc:synthetic%s:app.bsky.feed.post:%s', i % 137, i))
    """, amount)
    if missing or await db.fetchval("SELECT count(*) FROM processed_events") != amount + 1:
        raise AssertionError(f"Ledger mismatch, {missing} missing identities")
    posts, hashtags, langs, users = Counter(), Counter(), Counter(), set()
    for index in range(amount + 1):
        minute = base + timedelta(minutes=index % 2)
        posts[minute] += 1
        for tag in ("transit", "strasse", "rail", "links"):
            hashtags[minute, tag] += 1
        for lang in (("en", "fr") if index % 2 else ("unknown",)):
            langs[minute, lang] += 1
        users.add((minute, f"did:plc:synthetic{index % 137}"))
    for columns, table, expected in [
        ("window_start, post_count", "post_counts", posts),
        ("window_start, hashtag, post_count", "hashtag_counts", hashtags),
        ("window_start, language, post_count", "language_counts", langs),
    ]:
        rows = await db.fetch(f"SELECT {columns} FROM {table}")
        observed = {tuple(row[:-1]) if len(row) > 2 else row[0]: row[-1] for row in rows}
        if observed != expected:
            raise AssertionError(f"Reference mismatch in {table}")
    actual = {tuple(row) for row in await db.fetch("SELECT window_start, did FROM active_users")}
    if actual != users:
        raise AssertionError("Reference mismatch in active_users")
    if await db.fetchval("SELECT count(DISTINCT did) FROM active_users") != min(amount + 1, 137):
        raise AssertionError("Reference mismatch in cross-minute distinct users")


async def run_case(engine, rate, seconds, base, output):
    amount = rate * seconds
    async with namespace("spark_bench", partitions=2) as (name, db, producer):
        case = output / f"{rate}-{engine}"
        case.mkdir()
        log_path = case / "processor.log"
        env = {
            **os.environ, "ANALYTICS_SCHEMA": name, "ANALYTICS_PROCESSOR": engine,
            "KAFKA_RAW_TOPIC": name, "KAFKA_CONSUMER_GROUP": name,
            "SPARK_CHECKPOINT_PATH": str(case / "checkpoint"), "SPARK_STARTING_OFFSETS": "earliest",
            "SPARK_WATERMARK_SECONDS": "600",
        }
        module = "processor.main" if engine == "python" else "spark_streaming.main"
        with log_path.open("wb") as log:
            launched = time.monotonic()
            process = await asyncio.create_subprocess_exec(sys.executable, "-m", module,
                                                           env=env, stdout=log, stderr=log)
            try:
                async with asyncio.timeout(100):
                    await producer.send_and_wait(name, encode(event(0, base)), partition=0)
                    while not await db.fetchval("SELECT EXISTS(SELECT 1 FROM processed_events)"):
                        check_alive(process, log_path)
                        await asyncio.sleep(0.1)
                startup = time.monotonic() - launched
                admin = AIOKafkaAdminClient(bootstrap_servers=env["KAFKA_BOOTSTRAP_SERVERS"])
                try:
                    if engine == "python":
                        await admin.start()
                    return await measure(process, log_path, db, producer, name, engine, rate,
                                         amount, base, startup, admin)
                finally:
                    if engine == "python":
                        await admin.close()
            finally:
                await stop(process)


async def measure(process, log_path, db, producer, topic, engine, rate, amount, base, startup, admin):
    async def storage():
        return await db.fetchval("""
            SELECT coalesce(sum(pg_total_relation_size(oid)),0)::bigint
            FROM pg_class WHERE relnamespace=current_schema()::regnamespace
            AND relkind IN ('r','m')
        """)

    initial_bytes = await storage()
    parent = psutil.Process(process.pid)
    initial_cpu = {}
    peak_rss = sample_process(parent, initial_cpu)
    rss_samples = []
    cpu = dict(initial_cpu)
    sent = 0
    observed = 0
    peak_backlog = 0
    pending = {}
    latencies = []
    trace = []
    offered_at = time.monotonic()
    batch_size = rate // 10

    async def send():
        nonlocal sent
        for first in range(1, amount + 1, batch_size):
            due = offered_at + (first - 1) / rate
            await asyncio.sleep(max(0, due - time.monotonic()))
            futures = []
            for index in range(first, min(first + batch_size, amount + 1)):
                if index == first + ((first - 1) // batch_size) % batch_size:
                    pending[event_id(index)] = time.monotonic()
                record = event(index, base + timedelta(minutes=index % 2))
                futures.append(await producer.send(topic, encode(record), partition=index % 2))
            await asyncio.gather(*futures)
            sent += len(futures)
        return time.monotonic()

    progress = []

    async def sample_lag():
        # Same boundaries as intelligence.benchmark, including the warm-up offset.
        while True:
            acknowledged = sent + 1
            if engine == "python":
                offsets = await admin.list_consumer_group_offsets(topic)
                committed = sum(max(0, value.offset) for value in offsets.values())
            else:
                checkpoint = log_path.parent / "checkpoint"
                batch = max((int(p.name) for p in (checkpoint/"commits").glob("*")
                             if p.name.isdigit()), default=-1)
                committed = 0
                if batch >= 0:
                    lines = (checkpoint/"offsets"/str(batch)).read_text(encoding="utf8").splitlines()
                    committed = sum(json.loads(lines[-1])[topic].values())
            progress.append((time.monotonic()-offered_at, acknowledged, committed,
                             max(0, acknowledged-committed)))
            if committed >= amount + 1:
                return
            await asyncio.sleep(1)

    lag = asyncio.create_task(sample_lag())
    feeding = asyncio.create_task(send())
    try:
        # Allow overloaded M14 cases to reconcile after the fixed offer window.
        async with asyncio.timeout(amount / rate + int(os.getenv("BENCHMARK_DRAIN_SECONDS","120"))):
            while observed < amount or pending:
                check_alive(process, log_path)
                if feeding.done():
                    feeding.result()
                acknowledged = sent
                observed, visible = await db.fetchrow("""
                    SELECT count(*) - 1,
                        COALESCE(array_agg(event_id) FILTER (WHERE event_id = ANY($1::text[])), '{}')
                    FROM processed_events
                    """, list(pending))
                current = time.monotonic()
                for identity in visible:
                    latencies.append((current - pending.pop(identity)) * 1000)
                backlog = max(0, acknowledged - observed)
                peak_backlog = max(peak_backlog, backlog)
                trace.append((current - offered_at, backlog, observed))
                rss_samples.append(sample_process(parent, cpu))
                peak_rss = max(peak_rss, rss_samples[-1])
                if observed < amount or pending:
                    await asyncio.sleep(0.1)
        send_done = await feeding
        try:
            await asyncio.wait_for(asyncio.shield(lag), timeout=15)
        except TimeoutError:
            if lag.done():
                raise
    finally:
        lag.cancel()
        await asyncio.gather(lag, return_exceptions=True)
        (log_path.parent / "progress.json").write_text(json.dumps(progress), encoding="utf8")
        if not feeding.done():
            feeding.cancel()
            await asyncio.gather(feeding, return_exceptions=True)

    finished = max(current, send_done, offered_at + amount / rate)
    # Include the full scheduled final tenth of a second to report the paced offer rate.
    effective_input = amount / max(send_done - offered_at, amount / rate)
    (log_path.parent / "backlog.json").write_text(json.dumps(trace), encoding="utf-8")
    growth = await storage() - initial_bytes
    await verify_reference(db, amount, base)
    window = amount / rate
    visible_by_deadline = max((n for t, _, n in trace if t <= window), default=0)
    metrics = {
        "engine": engine, "target_events_per_sec": rate, "events": amount,
        "window_seconds": window,
        "visible_per_sec_window_lower_bound": visible_by_deadline / window,
        "last_ack_seconds": send_done - offered_at,
        "acknowledged_events_per_sec": sent / (send_done - offered_at),
        "final_sink_backlog": trace[-1][1],
        "progress_boundary": "kafka_group" if engine == "python" else "spark_checkpoint",
        "peak_sampled_progress_lag": max((p[3] for p in progress), default=None),
        "last_sampled_progress_lag": amount + 1 - progress[-1][2] if progress else None,
        "postgres_growth_bytes": growth,
        "mean_sum_processor_rss_mib": statistics.mean(rss_samples) / 2**20,
        "p99_commit_visible_ms": statistics.quantiles(latencies, n=100, method="inclusive")[98]
        if len(latencies)>1 else latencies[0],
        "missing_identities": 0, "duplicate_aggregate_contributions": 0,
        "effective_offer_events_per_sec": round(effective_input, 1),
        "durable_events_per_sec": round(amount / (finished - offered_at), 1),
        "startup_to_first_commit_seconds": round(startup, 2),
        "drain_after_last_ack_seconds": round(max(0, finished - send_done), 2),
        "peak_acknowledged_sink_backlog": peak_backlog,
        "backlog_near_halfway": min(trace, key=lambda point: abs(point[0] - (send_done - offered_at) / 2))[1],
        "backlog_at_end_of_offer": min(trace, key=lambda point: abs(point[0] - (send_done - offered_at)))[1],
        "latency_sample_count": len(latencies),
        "p50_commit_visible_ms": round(statistics.median(latencies), 1),
        "p95_commit_visible_ms": round(statistics.quantiles(latencies, n=20, method="inclusive")[18], 1)
        if len(latencies) > 1 else round(latencies[0], 1),
        "avg_processor_cpu_pct_one_core": round(100 * sum(
            max(0, total - initial_cpu.get(pid, 0)) for pid, total in cpu.items()
        ) / (finished - offered_at), 1),
        "peak_sum_processor_rss_mib": round(peak_rss / 2**20, 1),
        "aggregate_reference_pass": True,
    }
    return metrics


async def benchmark(args):
    args.output.mkdir(parents=True, exist_ok=False)
    for rate in args.rates:
        for engine in args.engines:
            started = datetime.now(UTC)
            base = started.replace(second=0, microsecond=0) - timedelta(minutes=3)
            try:
                metrics = await run_case(engine, rate, args.seconds, base, args.output)
            except Exception as exc:
                (args.output / "failure.json").write_text(json.dumps(dict(
                    engine=engine, rate=rate, utc=started.isoformat(), error=type(exc).__name__)))
                raise
            metrics.update(utc=started.isoformat(), partitions=2, dataset="synthetic")
            with (args.output / "results.csv").open("a", newline="", encoding="utf-8") as file:
                writer = csv.DictWriter(file, fieldnames=metrics)
                if not file.tell():
                    writer.writeheader()
                writer.writerow(metrics)
            line = json.dumps(metrics)
            print(line, flush=True)
            with (args.output / "results.jsonl").open("a", encoding="utf-8") as file:
                file.write(line + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rates", nargs="+", type=int, default=[100, 500, 1000])
    parser.add_argument("--engines", nargs="+", choices=["python", "spark"], default=["python", "spark"])
    parser.add_argument("--seconds", type=int, default=20)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.seconds < 1 or any(rate < 10 or rate % 10 for rate in args.rates):
        parser.error("Use positive seconds and rates divisible by 10")
    asyncio.run(benchmark(args))
