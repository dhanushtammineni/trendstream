"""Process-local Prometheus metrics and a dedicated scrape listener."""
import os
from contextlib import contextmanager
from time import perf_counter, time

from prometheus_client import Counter, Gauge, Histogram, start_http_server

LATENCY_BUCKETS = (*Histogram.DEFAULT_BUCKETS[:-1], 15, 30, 60, 120)


def counter(name, help_text, *labels):
    return Counter(f"trendstream_{name}", help_text, labels)


def gauge(name, help_text, *labels):
    return Gauge(f"trendstream_{name}", help_text, labels)


def histogram(name, help_text, *labels, buckets=LATENCY_BUCKETS):
    return Histogram(f"trendstream_{name}", help_text, labels, buckets=buckets)


def serve():
    # Zero disables the listener. Compose enables it on its private network.
    port = int(os.getenv("METRICS_PORT", "0"))
    if port:
        start_http_server(port, addr=os.getenv("METRICS_HOST", "127.0.0.1"))


@contextmanager
def measure(duration, failures):
    started = perf_counter()
    try:
        yield
    except Exception:
        failures.inc()
        raise
    finally:
        duration.observe(perf_counter() - started)


PROCESS_EVENTS = counter(
    "processor_events", "Analytics events by processing outcome", "engine", "outcome"
)
OFFSET_COMMIT_FAILURES = counter("processor_offset_commit_failures", "Failed Kafka offset commits after database commit")
TRANSACTION = histogram("postgres_transaction_seconds", "Analytics sink transaction duration", "engine")
TRANSACTION_FAILURES = counter("postgres_transaction_failures", "Failed analytics transactions", "engine")
EVENT_LATENCY = histogram(
    "processing_latency_seconds", "Source event time to durable analytics commit", "engine",
    buckets=(.05, .1, .25, .5, 1, 2, 5, 10, 30, 60, 120, 300, 600, 1800, 3600),
)


def record_commit(engine, accepted_times, duplicates, *, committed=None):
    PROCESS_EVENTS.labels(engine, "processed").inc(len(accepted_times))
    PROCESS_EVENTS.labels(engine, "duplicate").inc(duplicates)
    committed = time() if committed is None else committed
    latency = EVENT_LATENCY.labels(engine)
    for timestamp in accepted_times:
        latency.observe(max(0, committed - timestamp))
