
import os
from pathlib import Path
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent

load_dotenv(BASE_DIR / ".env")

JETSTREAM_URL = os.environ["JETSTREAM_URL"]
KAFKA_BOOTSTRAP_SERVERS = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
RAW_TOPIC = os.environ["KAFKA_RAW_TOPIC"]
DLQ_TOPIC = os.environ["KAFKA_DLQ_TOPIC"]
