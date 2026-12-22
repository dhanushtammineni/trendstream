"""One independently checkpointed polling source per process."""
import asyncio
import json
import logging
import os
import random
import re
import signal
import sys
import time
from datetime import UTC, datetime, timedelta
from html.parser import HTMLParser
from pathlib import Path

import httpx

from telemetry import counter, gauge, serve

EVENTS = counter("connector_events", "Connector operations", "source", "outcome")
PROGRESS = gauge("connector_progress", "Poller progress", "source", "measure")
HN = "https://hacker-news.firebaseio.com/v0"
GH = "https://api.github.com/repos"
REPO = re.compile(r"[\w.-]+/[\w.-]+", re.ASCII)


class Plain(HTMLParser):
    def __init__(self):
        super().__init__()
        self.parts = []

    def handle_data(self, data):
        self.parts.append(data)

    def handle_starttag(self, tag, attrs):
        if tag in ("p", "br", "pre"):
            self.parts.append("\n")


def positive(value):
    if type(value) is not int or not 0 < value < 2**63:
        raise ValueError("invalid number")
    return value


def clean(value):
    if not isinstance(value, str) or "\0" in value:
        raise ValueError("invalid string")
    value.encode()
    return value.strip()


def normalize(source, item, repo=""):
    if not isinstance(item, dict):
        raise ValueError("invalid item")
    native = str(positive(item["id"]))
    meta = {}
    if source == "hackernews":
        kind = item["type"]
        if item.get("deleted") or item.get("dead") or kind not in ("story", "comment"):
            return None
        author = clean(item["by"])
        ts = positive(item["time"]) * 1_000_000
        url = "https://news.ycombinator.com/item?id=" + native
        parser = Plain()
        parser.feed(clean(item.get("text", "")))
        parser.close()
        body = "".join(parser.parts)
        if kind == "comment":
            meta["parent"] = positive(item["parent"])
    else:
        if source != "github" or not REPO.fullmatch(repo):
            raise ValueError("invalid source")
        kind = "comment" if "issue_url" in item else "pull" if "pull_request" in item else "issue"
        author = str(positive(item["user"]["id"]))
        ts = int(datetime.strptime(item["created_at"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC).timestamp()) * 1_000_000
        body = clean(item.get("body") or "")
        url = clean(item["html_url"])
        if not re.fullmatch(r"https://github\.com/[\w.-]+/[\w.-]+/(issues|pull)/\d+(#issuecomment-\d+)?", url):
            raise ValueError("invalid permalink")
        meta["repository"] = repo
    title = clean(item.get("title", ""))[:512]
    text = (title + "\n" + body).strip()[:4096]
    now = time.time_ns() // 1000
    if re.search(r"#\w{129}", text):
        raise ValueError("oversized hashtag")
    if not text or not author or len(author) > 128 or not 0 < ts <= now + 300_000_000:
        raise ValueError("invalid post")
    return dict(schema_version=1, source=source, event_type=kind, ingested_us=now,
                time_us=ts, source_url=url, metadata=meta, title=title or None,
                kind="commit", did=f"{source}:{author}",
                commit=dict(collection=f"ts.{kind}", operation="create", rkey=native,
                            record=dict(text=text, langs=[])))


def save(path, state):
    path.parent.mkdir(exist_ok=True, parents=True)
    tmp = path.with_suffix(".tmp")
    with tmp.open("w", encoding="utf8") as stream:
        json.dump(state, stream)
        stream.flush()
        os.fsync(stream.fileno())
    tmp.replace(path)


class Poller:
    def __init__(self, source, client, publish, root, limit=50, concurrency=4):
        self.source, self.client, self.publish = source, client, publish
        self.limit = min(500, max(1, limit))
        self.slots = asyncio.Semaphore(max(1, min(8, concurrency)))
        self.path = root / (source + ".json")
        self.state = json.loads(self.path.read_text()) if self.path.exists() else {}
        if not isinstance(self.state, dict):
            raise ValueError("invalid checkpoint")
        if source == "hackernews" and self.path.exists():
            if type(self.state.get("last")) is not int or self.state["last"] < 0:
                raise ValueError("invalid HN checkpoint")
        if source == "github":
            for value in self.state.values():
                if datetime.fromisoformat(value).tzinfo is None:
                    raise ValueError("invalid GitHub checkpoint")
        self.blocked_until = 0

    def count(self, outcome):
        EVENTS.labels(self.source, outcome).inc()

    async def get(self, url, params=None):
        async with self.slots:
            for attempt in range(4):
                await asyncio.sleep(max(0, self.blocked_until - time.time()))
                try:
                    r = await self.client.get(url, params=params)
                    if r.status_code in (403, 429) or r.headers.get("x-ratelimit-remaining") == "0":
                        self.count("limited")
                        reset = float(r.headers.get("x-ratelimit-reset", 0)) if r.headers.get("x-ratelimit-remaining") == "0" else 0
                        self.blocked_until = max(reset, time.time() + float(r.headers.get("retry-after", 60)) * 2**attempt)
                    r.raise_for_status()
                    return r.json()
                except (httpx.HTTPError, ValueError) as exc:
                    if attempt == 3 or isinstance(exc, httpx.HTTPStatusError) and exc.response.status_code == 404:
                        raise
                    self.count("retry")
                    await asyncio.sleep(2**attempt + random.random())

    async def emit(self, item, repo=""):
        self.count("fetched")
        try:
            event = normalize(self.source, item, repo)
        except (ValueError, KeyError, TypeError, OverflowError, AssertionError):
            self.count("rejected")
            await self.publish(True, {"error": "invalid " + self.source, "raw_message": json.dumps(item)[:4096]})
            return
        if event:
            self.count("normalized")
            await self.publish(False, event)
            self.count("published")
            PROGRESS.labels(self.source, "last_publish").set_to_current_time()

    def checkpoint(self, key, value):
        updated = {**self.state, key: value}
        save(self.path, updated)
        self.state = updated
        PROGRESS.labels(self.source, "checkpoint").set_to_current_time()

    async def hn(self):
        high = positive(await self.get(HN + "/maxitem.json"))
        last = self.state.get("last", max(0, high - self.limit))
        if "last" not in self.state:
            self.checkpoint("last", last)
        PROGRESS.labels(self.source, "backlog").set(max(0, high - last))
        ids = range(last + 1, min(high, last + self.limit) + 1)
        items = await asyncio.gather(*(self.get(f"{HN}/item/{n}.json") for n in ids), return_exceptions=True)
        for n, item in zip(ids, items):
            if isinstance(item, Exception) or item is None:
                if last > self.state["last"]:
                    self.checkpoint("last", last)
                raise RuntimeError("unresolved HN item")
            if isinstance(item, dict) and item.get("deleted"):
                self.count("deleted")
            elif isinstance(item, dict) and item.get("id") != n:
                raise RuntimeError("mismatched HN item")
            else:
                await self.emit(item)
            last = n
        self.checkpoint("last", last)

    async def github(self, repo, endpoint):
        if not REPO.fullmatch(repo) or any(p in (".", "..") for p in repo.split("/")):
            raise ValueError("invalid repository")
        if self.client and "Authorization" in self.client.headers:
            details = await self.get(f"{GH}/{repo}")
            if details.get("private") is not False:
                raise ValueError("repository is not public")
        key = repo + "/" + endpoint
        now = datetime.now(UTC).replace(microsecond=0)
        since = self.state.get(key, (now - timedelta(hours=1)).isoformat())
        if key not in self.state:
            self.checkpoint(key, since)
        size = min(self.limit, 100)
        # Updated-since also returns edits to arbitrarily old issues. Ignore those
        # rather than injecting historical creation times into the live stream.
        lower = datetime.fromisoformat(since)
        if lower.tzinfo is None:
            raise ValueError("invalid cursor")
        params = dict(since=since, sort="updated", direction="asc", per_page=size)
        if endpoint == "issues":
            params["state"] = "all"
        seen = set()
        for page in range(1, 1 + max(1, min(10, int(os.getenv("GITHUB_MAX_PAGES", "3"))))):
            rows = await self.get(f"{GH}/{key}", {**params, "page": page})
            if not isinstance(rows, list):
                raise ValueError("invalid page")
            for row in rows:
                if isinstance(row, dict) and type(row.get("id")) is int:
                    if row["id"] in seen:
                        continue
                    seen.add(row["id"])
                if isinstance(row, dict) and "updated_at" in row:
                    try:
                        if datetime.fromisoformat(row["created_at"]) < lower:
                            self.count("edit")
                            continue
                    except (KeyError, TypeError, ValueError):
                        pass  # route malformed payloads through normalization
                await self.emit(row, repo)
            if len(rows) < size:
                self.checkpoint(key, (now - timedelta(seconds=60)).isoformat())
                return
        # Keep the overlap and never advance through an unresolved timestamp tie.
        boundary = datetime.fromisoformat(rows[-1]["updated_at"]) - timedelta(seconds=1)
        if boundary <= datetime.fromisoformat(since):
            raise RuntimeError("pagination overflow")
        self.checkpoint(key, min(now - timedelta(seconds=60), boundary).isoformat())
        self.count("backlogged")


async def main(source):
    from .config import DLQ_TOPIC, RAW_TOPIC
    from .producer import create_producer

    if source not in ("github", "hackernews"):
        raise ValueError("unsupported connector")
    jobs = [(None, None)]
    headers = {"User-Agent": "TrendStream/1.0"}
    if source == "github":
        repos = os.getenv("GITHUB_REPOSITORIES", "").split(",")
        if len(repos) > 20 or not all(REPO.fullmatch(r.strip()) for r in repos):
            raise ValueError("configure 1-20 public repositories")
        jobs = [(r.strip(), path) for r in repos for path in ("issues", "issues/comments")]
        if token := os.getenv("GITHUB_TOKEN"):
            headers["Authorization"] = "Bearer " + token
    producer = create_producer()

    async def publish(bad, value):
        for attempt in range(3):
            try:
                await asyncio.wait_for(producer.send_and_wait(DLQ_TOPIC if bad else RAW_TOPIC, value,
                                       key="invalid-event" if bad else value["did"]), 20)
                return
            except Exception:
                if attempt == 2:
                    raise
                EVENTS.labels(source, "publish_retry").inc()
                await asyncio.sleep(2**attempt + random.random())

    serve()
    stop = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    prefix = source.upper()
    interval = max(5, int(os.getenv(prefix + "_INTERVAL", "180")))
    await producer.start()
    try:
        async with httpx.AsyncClient(headers=headers, timeout=12) as client:
            poll = Poller(source, client, publish, Path(os.getenv("CONNECTOR_DIR", "checkpoints")),
                          int(os.getenv(prefix + "_LIMIT", "50")), int(os.getenv("HN_CONCURRENCY", "4")))
            while not stop.is_set():
                for repo, endpoint in jobs:
                    if stop.is_set():
                        break
                    task = asyncio.create_task(poll.github(repo, endpoint) if repo else poll.hn())
                    waiter = asyncio.create_task(stop.wait())
                    try:
                        await asyncio.wait([task, waiter], return_when=asyncio.FIRST_COMPLETED)
                        if stop.is_set():
                            task.cancel()
                            await asyncio.gather(task, return_exceptions=True)
                            break
                        await task
                        poll.count("success")
                    except Exception as exc:
                        poll.count("failure")
                        logging.warning("source=%s outcome=failure type=%s", source, type(exc).__name__)
                    finally:
                        waiter.cancel()
                try:
                    await asyncio.wait_for(stop.wait(), interval + random.random())
                except TimeoutError:
                    pass
    finally:
        await producer.stop()


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
