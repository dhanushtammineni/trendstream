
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


def transform_event(event):
    commit = event["commit"]
    record = commit["record"]

    event_id = (
        f'{event["did"]}:'
        f'{commit["collection"]}:'
        f'{commit["rkey"]}'
    )

    return {
        "event_id": event_id,
        "did": event["did"],
        "window_start": get_window_start(
            event["time_us"]
        ),
        "hashtags": extract_hashtags(record),
        "languages": extract_languages(record),
    }
