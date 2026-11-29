
import json

from aiokafka import AIOKafkaProducer
from ingestor.config import KAFKA_BOOTSTRAP_SERVERS


def create_producer():
    return AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(
            value
        ).encode("utf-8"),
        key_serializer=lambda key: key.encode("utf-8"),
        acks="all",
        enable_idempotence=True,
        compression_type="gzip",
        linger_ms=20,
    )
