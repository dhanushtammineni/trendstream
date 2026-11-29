
import time
import math
import logging

from collections import deque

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
