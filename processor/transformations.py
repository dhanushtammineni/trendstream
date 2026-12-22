
import re

from datetime import datetime, timezone


HASHTAG_PATTERN = re.compile(r"(?<!\w)#(\w+)")


def get_window_start(time_us):
    timestamp = datetime.fromtimestamp(
        time_us / 1_000_000,
        tz=timezone.utc,
    )

    return timestamp.replace(
        second=0,
        microsecond=0,
    )


def extract_hashtags(record):
    text = record.get("text", "")

    hashtags = {
        tag.casefold()
        for tag in HASHTAG_PATTERN.findall(text)
    }

    for tag in record.get("tags") or []:
        if isinstance(tag, str) and tag:
            hashtags.add(tag.casefold())

    for facet in record.get("facets") or []:
        for feature in facet.get("features") or []:

            if feature.get("$type") == (
                "app.bsky.richtext.facet#tag"
            ):
                tag = feature.get("tag")

                if isinstance(tag, str) and tag:
                    hashtags.add(tag.casefold())

    return sorted(hashtags)


def extract_languages(record):
    languages = record.get("langs") or []

    return sorted({
        lang.lower()
        for lang in languages
        if isinstance(lang, str) and lang
    }) or ["unknown"]


def identity(event):
    commit = event["commit"]
    key = commit["rkey"]
    collection = commit["collection"]
    author = event["did"]
    if collection == "app.bsky.feed.post":
        return "bluesky", f"{author}:{collection}:{key}", f"https://bsky.app/profile/{author}/post/{key}"
    source = event["source"]
    kind = event["event_type"]
    urls = {
        "github": r"https://github\.com/[\w.-]+/[\w.-]+/(issues|pull)/\d+(#issuecomment-\d+)?",
        "hackernews": r"https://news\.ycombinator\.com/item\?id=" + re.escape(key),
    }
    if (event["schema_version"] != 1 or commit["operation"] != "create"
            or not author.startswith(source + ":") or not re.fullmatch("[1-9][0-9]{0,18}", key)
            or collection != "ts." + kind or kind not in ("story", "comment", "issue", "pull")
            or not re.fullmatch(urls[source], event["source_url"])):
        raise ValueError("invalid source event")
    return source, f"{source}:{kind}:{key}", event["source_url"]


def normalized_event(event, kafka_timestamp_ms=None):
    """Version-one read model. The original Jetstream wire shape stays intact."""
    source, uid, url = identity(event)
    commit = event["commit"]
    legacy = source == "bluesky"
    record = commit["record"]
    return {
        "schema_version": 1, "source": source, "event_id": uid,
        "native_id": uid if legacy else commit["rkey"],
        "event_type": "post" if legacy else event["event_type"],
        "did": event["did"], "source_url": url,
        "time_us": event["time_us"],
        "ingested_us": (kafka_timestamp_ms * 1000 if kafka_timestamp_ms and kafka_timestamp_ms > 0 else None)
                       if legacy else event["ingested_us"],
        "title": None if legacy else event.get("title"),
        "text": record["text"], "languages": extract_languages(record),
        "hashtags": extract_hashtags(record),
        "metadata": {} if legacy else event["metadata"],
    }


def transform_event(event):
    commit = event["commit"]
    record = commit["record"]

    _, event_id, _ = identity(event)

    return {
        "event_id": event_id,
        "did": event["did"],
        "window_start": get_window_start(
            event["time_us"]
        ),
        "hashtags": extract_hashtags(record),
        "languages": extract_languages(record),
    }
