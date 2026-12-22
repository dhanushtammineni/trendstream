
import os
from pathlib import Path
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent

load_dotenv(BASE_DIR / ".env")

JETSTREAM_URL = os.getenv("JETSTREAM_URL", "")
KAFKA_BOOTSTRAP_SERVERS = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
RAW_TOPIC = os.environ["KAFKA_RAW_TOPIC"]
DLQ_TOPIC = os.environ["KAFKA_DLQ_TOPIC"]

# Resolve relative paths against the repository, including when launched from an IDE.
CHECKPOINT_PATH = BASE_DIR / os.getenv(
    "CHECKPOINT_PATH", "checkpoints/jetstream.checkpoint.json"
)
REPLAY_OVERLAP_US = int(os.getenv("CHECKPOINT_REWIND_SECONDS", "5")) * 1_000_000
if REPLAY_OVERLAP_US < 0:
    raise ValueError("CHECKPOINT_REWIND_SECONDS must be non-negative")
