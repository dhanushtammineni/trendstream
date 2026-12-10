"""Convert bounded Structured Streaming progress fields into Prometheus metrics."""
import json
import math
from datetime import datetime

from telemetry import PROCESS_EVENTS, counter, gauge, histogram

ACTIVE = gauge("spark_query_active", "Structured Streaming query is running")
FAILURES = counter("spark_query_failures", "Unexpected Structured Streaming query failures")
INPUT_RATE = gauge("spark_input_rows_per_second", "Latest Spark-reported input rate")
PROCESS_RATE = gauge("spark_processed_rows_per_second", "Latest Spark-reported processing rate")
BATCH = histogram("spark_batch_seconds", "Spark trigger execution duration")
WATERMARK = gauge("spark_watermark_timestamp_seconds", "Spark event-time watermark")
STATE_ROWS = gauge("spark_state_rows", "Rows held by Spark state operators")
STATE_BYTES = gauge("spark_state_bytes", "Memory used by Spark state operators")
LATE = counter("spark_late_events", "Rows dropped by the Spark watermark")
LAG = gauge("spark_source_lag_offsets", "Spark latest source offsets minus completed batch end offsets")
LAG.set(float("nan"))
END_OFFSET = gauge("spark_source_end_offset", "Kafka end offset of the last completed Spark batch",
                   "topic", "partition")


def offsets(value):
    return json.loads(value) if isinstance(value, str) else value


def distance(new, old):
    return sum(max(0, end - old[topic][partition])
               for topic, partitions in new.items() for partition, end in partitions.items())


def record_progress(progress, *, new_batch):
    for key, metric in (("inputRowsPerSecond", INPUT_RATE), ("processedRowsPerSecond", PROCESS_RATE)):
        value = float(progress.get(key, 0))
        metric.set(value if math.isfinite(value) else 0)
    watermark = progress.get("eventTime", {}).get("watermark")
    if watermark:
        WATERMARK.set(datetime.fromisoformat(watermark).timestamp())
    sources = progress.get("sources", [])
    try:
        LAG.set(sum(distance(offsets(source["latestOffset"]), offsets(source["endOffset"]))
                    for source in sources))
    except (TypeError, ValueError, KeyError, AttributeError):
        LAG.set(float("nan"))
    if not new_batch:
        return
    for source in sources:
        for topic, partitions in (offsets(source.get("endOffset")) or {}).items():
            for partition, end in partitions.items():
                END_OFFSET.labels(topic, partition).set(end)
    states = progress.get("stateOperators", [])
    STATE_ROWS.set(sum(state["numRowsTotal"] for state in states))
    STATE_BYTES.set(sum(state["memoryUsedBytes"] for state in states))
    LATE.inc(sum(state.get("numRowsDroppedByWatermark", 0) for state in states))
    PROCESS_EVENTS.labels("spark", "duplicate").inc(sum(
        state.get("customMetrics", {}).get("numDroppedDuplicateRows", 0) for state in states
    ))
    # foreachBatch can re-read its input. Source offset deltas avoid inflated numInputRows.
    try:
        consumed = sum(distance(offsets(source["endOffset"]), offsets(source["startOffset"]))
                       for source in sources)
    except (TypeError, ValueError, KeyError, AttributeError):
        consumed = progress["numInputRows"]
    PROCESS_EVENTS.labels("spark", "consumed").inc(consumed)
    elapsed = progress.get("durationMs", {}).get("triggerExecution")
    if elapsed is not None:
        BATCH.observe(elapsed / 1000)
