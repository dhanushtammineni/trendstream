"""Local-mode Structured Streaming from Kafka into the shared analytics tables."""
import json
import logging
import os
import signal
import time
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv
from pyspark.sql import SparkSession

from processor.ownership import require_processor
from .sink import open_sink, write_rows
from .transforms import parse_events, window_events

logger = logging.getLogger(__name__)


def positive(name, default):
    value = int(os.getenv(name, default))
    if value < 1:
        raise ValueError(f"{name} must be positive")
    return value


@dataclass(frozen=True)
class Settings:
    bootstrap: str
    topic: str
    checkpoint: Path
    watermark_seconds: int
    future_skew_seconds: int
    shuffle_partitions: int
    max_offsets: int
    trigger_ms: int
    starting_offsets: str

    @classmethod
    def load(cls):
        return cls(
            os.environ["KAFKA_BOOTSTRAP_SERVERS"], os.environ["KAFKA_RAW_TOPIC"],
            Path(os.getenv("SPARK_CHECKPOINT_PATH", "/spark-data/checkpoints/analytics")),
            positive("SPARK_WATERMARK_SECONDS", 600), positive("SPARK_FUTURE_SKEW_SECONDS", 300),
            positive("SPARK_SHUFFLE_PARTITIONS", 4), positive("SPARK_MAX_OFFSETS_PER_TRIGGER", 10000),
            positive("SPARK_TRIGGER_MS", 2000), os.getenv("SPARK_STARTING_OFFSETS", "earliest"),
        )

    def verify_checkpoint(self, conn):
        database, schema, table_oid = conn.execute(
            "SELECT current_database(), current_schema(), 'processed_events'::regclass::oid"
        ).fetchone()
        identity = dict(version=1, bootstrap=self.bootstrap, topic=self.topic, database=database,
                        schema=schema, database_host=conn.info.host, database_port=conn.info.port,
                        table_oid=table_oid, watermark_seconds=self.watermark_seconds,
                        future_skew_seconds=self.future_skew_seconds, shuffle_partitions=self.shuffle_partitions)
        self.checkpoint.mkdir(parents=True, exist_ok=True)
        manifest = self.checkpoint / "trendstream.json"
        if manifest.exists():
            if json.loads(manifest.read_text(encoding="utf-8")) != identity:
                raise RuntimeError("Checkpoint does not match the Kafka source, sink, or state settings")
            return
        if any(self.checkpoint.iterdir()):
            raise RuntimeError("Existing checkpoint has no TrendStream identity manifest")
        with manifest.open("x", encoding="utf-8") as stream:
            json.dump(identity, stream)
            stream.flush()
            os.fsync(stream.fileno())


def session(settings):
    jars = sorted(Path(os.getenv("SPARK_KAFKA_JAR_DIR", "/opt/spark-kafka")).glob("*.jar"))
    builder = (
        SparkSession.builder.appName("TrendStream analytics")
        .master(os.getenv("SPARK_MASTER", "local[2]"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", settings.shuffle_partitions)
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "1g"))
    )
    if jars:
        builder = builder.config("spark.jars", ",".join(map(str, jars)))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def start_query(spark, settings, conn):
    records = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.bootstrap)
        .option("subscribe", settings.topic)
        .option("startingOffsets", settings.starting_offsets)
        .option("maxOffsetsPerTrigger", settings.max_offsets)
        .option("failOnDataLoss", "true").load()
    )
    events = window_events(parse_events(records, settings.future_skew_seconds),
                           f"{settings.watermark_seconds} seconds")

    def persist(batch, batch_id):
        started = time.perf_counter()
        rows, accepted = write_rows(conn, batch.coalesce(1).toLocalIterator())
        logger.info("spark_sink %s", json.dumps(dict(
            batch_id=batch_id, contribution_rows=rows, accepted_rows=accepted,
            sink_ms=round((time.perf_counter() - started) * 1000, 2),
        )))

    return (
        events.writeStream.outputMode("append").foreachBatch(persist)
        .option("checkpointLocation", str(settings.checkpoint))
        .trigger(processingTime=f"{settings.trigger_ms} milliseconds").start()
    )


def publish_progress(query, last):
    for progress in query.recentProgress:
        batch_id = progress["batchId"]
        if batch_id <= last or not progress["numInputRows"]:
            continue
        logger.info("spark_progress %s", json.dumps(progress, separators=(",", ":")))
        last = batch_id
    return last


def main():
    load_dotenv()
    require_processor("spark")
    settings = Settings.load()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stopping = False

    def stop(*_):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    with open_sink() as conn:
        settings.verify_checkpoint(conn)
        spark = session(settings)
        try:
            query = start_query(spark, settings, conn)
            try:
                last = -1
                logger.info("Spark analytics query started")
                while not stopping and not query.awaitTermination(0.5):
                    last = publish_progress(query, last)
            finally:
                query.stop()
                publish_progress(query, last)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
