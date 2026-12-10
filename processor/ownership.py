"""Shared selection and table-scoped writer lock for analytics processors."""
import os
import re

WRITER_LOCK = """
SELECT pg_try_advisory_lock(
    hashtextextended('trendstream:analytics:' || 'processed_events'::regclass::oid::text, 0)
)
"""
WRITER_TRANSACTION_LOCK = WRITER_LOCK.replace("pg_try_advisory_lock", "pg_try_advisory_xact_lock")
WRITER_UNLOCK = WRITER_LOCK.replace("pg_try_advisory_lock", "pg_advisory_unlock")
WRITER_BUSY = "An analytics processor already owns these aggregate tables"


def require_processor(engine):
    if os.getenv("ANALYTICS_PROCESSOR", "python") != engine:
        raise RuntimeError(f"Set ANALYTICS_PROCESSOR={engine} to run this processor")


def schema_name():
    name = os.getenv("ANALYTICS_SCHEMA", "public")
    if not re.fullmatch(r"[a-z_][a-z0-9_]{0,62}", name):
        raise ValueError("Invalid ANALYTICS_SCHEMA")
    return name


def database_address():
    options = {}
    if host := os.getenv("ANALYTICS_DB_HOST"):
        options["host"] = host
    if port := os.getenv("ANALYTICS_DB_PORT"):
        options["port"] = int(port)
    return options
