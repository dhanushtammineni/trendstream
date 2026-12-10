
import time
import math
import logging

from collections import deque

from telemetry import counter, gauge, histogram

FRAMES = counter("ingestor_frames", "Jetstream frames by routing outcome", "outcome")
ACKS = counter("ingestor_kafka_acks", "Kafka-acknowledged records by destination", "destination")
PUBLISH_FAILURES = counter("ingestor_publish_failures", "Failed Kafka delivery attempts", "stage")
PUBLISH_LATENCY = histogram("ingestor_publish_seconds", "Kafka send to acknowledgement or failure", "destination")
RECONNECTS = counter("ingestor_reconnections", "Jetstream reconnect attempts after a disconnect")
CONNECTED = gauge("ingestor_connected", "Jetstream WebSocket is connected")
QUEUE_DEPTH = gauge("ingestor_queue_depth", "Queued records awaiting the publisher")
QUEUE_CAPACITY = gauge("ingestor_queue_capacity", "Maximum queued records")
QUEUE_USED = gauge("ingestor_queue_utilization", "Fraction of queue slots used")
BACKPRESSURE = histogram("ingestor_backpressure_seconds", "Time waiting for a full queue")
CHECKPOINT = gauge("ingestor_checkpoint_timestamp_seconds", "Durable Jetstream cursor as Unix time")
CHECKPOINT_WRITES = counter("ingestor_checkpoint_writes", "Durable cursor advances")
CHECKPOINT_FAILURES = counter("ingestor_checkpoint_failures", "Failed checkpoint writes")
RECOVERY = counter("ingestor_checkpoint_recoveries", "Successful WebSocket connections using a saved cursor")
CHECKPOINT_INPUT = counter("ingestor_checkpoint_candidates", "Received records newer than the durable cursor")

for outcome in ("raw", "malformed", "skipped"):
    FRAMES.labels(outcome)
for destination in ("raw", "dlq"):
    ACKS.labels(destination)


def update_queue(queue):
    QUEUE_DEPTH.set(queue.qsize())
    QUEUE_USED.set(queue.qsize() / queue.maxsize if queue.maxsize else 0)

logger = logging.getLogger(__name__)


class IngestionMetrics:

    def __init__(self):
        self.received = 0
        self.published = 0
        self.skipped = 0
        self.malformed = 0
        self.failed = 0
        self.reconnections = 0

        self.start_time = time.monotonic()
        self.latencies = deque(maxlen=10000)

    def record_published(self, received_at):
        self.published += 1

        latency_ms = (
            time.monotonic() - received_at
        ) * 1000

        self.latencies.append(latency_ms)

    def percentile(self, p):
        if not self.latencies:
            return 0.0

        values = sorted(self.latencies)
        index = math.ceil(len(values) * p / 100) - 1

        return values[max(0, index)]

    def report(self, queue_size=0):
        elapsed = time.monotonic() - self.start_time

        throughput = (
            self.published / elapsed
            if elapsed > 0 else 0
        )

        logger.info(
            "Received=%d | Published=%d | "
            "Skipped=%d | Malformed=%d | "
            "Failed=%d | Reconnects=%d | "
            "Queue=%d | Rate=%.2f events/sec | "
            "P50=%.2f ms | P95=%.2f ms | P99=%.2f ms",
            self.received,
            self.published,
            self.skipped,
            self.malformed,
            self.failed,
            self.reconnections,
            queue_size,
            throughput,
            self.percentile(50),
            self.percentile(95),
            self.percentile(99),
        )
