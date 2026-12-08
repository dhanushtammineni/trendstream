import json
import os
import tempfile
import time
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit


MAX_CURSOR_US = 253_402_300_799_000_000  # 9999-12-31 23:59:59 UTC


def valid_cursor(value):
    # Use the downstream datetime range, independent of the local clock.
    return type(value) is int and 0 < value <= MAX_CURSOR_US


def replay_url(url, cursor, overlap_us):
    if cursor is None:
        return url
    parts = urlsplit(url)
    query = [(key, value) for key, value in
             parse_qsl(parts.query, keep_blank_values=True) if key != "cursor"]
    query.append(("cursor", max(1, cursor - overlap_us)))
    return urlunsplit(parts._replace(query=urlencode(query)))


class Checkpoint:
    """Last durable timestamp for a single ingestion process and subscription."""

    def __init__(self, path: Path):
        self.path = path
        try:
            contents = path.read_text(encoding="utf-8")
        except FileNotFoundError:
            self.cursor = None
        else:
            try:
                self.cursor = json.loads(contents)["time_us"]
                if not valid_cursor(self.cursor):
                    raise ValueError("Invalid time_us")
            except (ValueError, TypeError, KeyError) as exc:
                raise ValueError(f"Invalid Jetstream checkpoint at {path}") from exc

    def advance(self, cursor):
        if cursor is None:
            return
        if not valid_cursor(cursor):
            raise ValueError("Invalid Jetstream cursor")
        if self.cursor is not None and cursor <= self.cursor:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w", encoding="utf-8", dir=self.path.parent,
                prefix=f"{self.path.name}.", suffix=".tmp", delete=False,
            ) as file:
                temporary = Path(file.name)
                json.dump({"time_us": cursor}, file)
                file.flush()
                os.fsync(file.fileno())

            for attempt in range(6):
                try:
                    os.replace(temporary, self.path)
                    temporary = None
                    break
                except PermissionError:
                    if attempt == 5:
                        raise
                    time.sleep(0.025 * 2**attempt)
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)
        self.cursor = cursor
