
import os
import uuid

from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from processor.transformations import transform_event
from telemetry import counter, histogram, measure

RECORDS = counter("archive_records", "Records in published Parquet files, including replays")
FILES = counter("archive_files", "Published Parquet files")
WRITE_DURATION = histogram("archive_write_seconds", "Parquet batch preparation and write duration")
WRITE_FAILURES = counter("archive_write_failures", "Failed Parquet batches")


SCHEMA = pa.schema([
    ("event_id", pa.string()),
    ("did", pa.string()),
    ("event_time", pa.timestamp("us", tz="UTC")),
    ("text", pa.string()),
    ("hashtags", pa.list_(pa.string())),
    ("languages", pa.list_(pa.string())),
    ("kafka_partition", pa.int32()),
    ("kafka_offset", pa.int64()),
])


def normalize_message(message):
    event = message.value
    transformed = transform_event(event)

    return {
        "event_id": transformed["event_id"],
        "did": event["did"],
        "event_time": datetime.fromtimestamp(
            event["time_us"] / 1_000_000,
            tz=timezone.utc,
        ),
        "text": event["commit"]["record"]["text"],
        "hashtags": transformed["hashtags"],
        "languages": transformed["languages"],
        "kafka_partition": message.partition,
        "kafka_offset": message.offset,
    }


def write_batch(messages, archive_path):
    with measure(WRITE_DURATION, WRITE_FAILURES):
        return write_partitions(messages, archive_path)


def write_partitions(messages, archive_path):
    partitions = defaultdict(list)

    for message in messages:
        row = normalize_message(message)

        date = row["event_time"].strftime("%Y-%m-%d")
        hour = row["event_time"].strftime("%H")

        partitions[(date, hour)].append(row)

    total_rows = 0

    for (date, hour), rows in partitions.items():

        directory = (
            Path(archive_path)
            / f"date={date}"
            / f"hour={hour}"
        )

        directory.mkdir(
            parents=True,
            exist_ok=True,
        )

        filename = f"{uuid.uuid4().hex}.parquet"

        destination = directory / filename
        temporary = directory / f"{filename}.tmp"

        table = pa.Table.from_pylist(
            rows,
            schema=SCHEMA,
        )

        pq.write_table(
            table,
            temporary,
            compression="zstd",
        )

        os.replace(temporary, destination)
        FILES.inc()
        RECORDS.inc(len(rows))

        total_rows += len(rows)

    return total_rows
