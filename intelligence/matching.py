"""Source-neutral post and rule matching interfaces."""
import re
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from processor.transformations import extract_hashtags

from .config import normalize

WORD = re.compile(r"\w+")
DID = re.compile(r"did:[a-z0-9]+:[A-Za-z0-9._:%-]{1,200}", re.ASCII)
RECORD_KEY = re.compile(r"[A-Za-z0-9._~:-]{1,512}", re.ASCII)
COLLECTION = "app.bsky.feed.post"
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


@dataclass(frozen=True)
class Post:
    source: str
    event_id: str
    occurred_at: datetime
    author: str
    url: str
    text: str
    hashtags: tuple[str, ...]
    language: str | None = None


def bluesky_post(did, key, timestamp, text, hashtags, languages=None):
    language = None
    if isinstance(languages, (list, tuple)) and languages:
        language = "other"
        if len(languages) == 1 and isinstance(languages[0], str):
            if re.fullmatch(r"en(?:-[a-z0-9]{1,8})*", languages[0].lower()):
                language = "en"
    if not DID.fullmatch(did) or not RECORD_KEY.fullmatch(key) or key in {".", ".."}:
        raise ValueError("Invalid Bluesky record identity")
    if not isinstance(text, str) or "\0" in text or len(text) > 4096:
        raise ValueError("Invalid post text")
    text.encode("utf-8")
    tags = tuple(sorted({normalize(tag) for tag in hashtags
                         if isinstance(tag, str) and 0 < len(tag) <= 128 and "\0" not in tag
                         and not any(0xD800 <= ord(char) <= 0xDFFF for char in tag)}))[:64]
    return Post("bluesky", f"{did}:{COLLECTION}:{key}", timestamp, did,
                f"https://bsky.app/profile/{did}/post/{key}", text, tags, language)


def external_post(source, uid, url, author, stamp, text, tags):
    if (source not in ("github", "hackernews") or not uid.startswith(source + ":")
            or not author.startswith(source + ":") or len(text) > 4096 or "\0" in text
            or not url.startswith("https://github.com/" if source == "github" else "https://news.ycombinator.com/")):
        raise ValueError("invalid external post")
    return Post(source, uid, stamp, author, url, text, tuple(t for t in tags if len(t) <= 128)[:64])


def decode_event(event):
    commit = event["commit"]
    if commit["collection"].startswith("ts."):
        from processor.transformations import identity
        source, uid, url = identity(event)
        record = commit["record"]
        return external_post(source, uid, url, event["did"], EPOCH + timedelta(microseconds=event["time_us"]),
                             record["text"], extract_hashtags(record))
    if commit["collection"] != COLLECTION or commit["operation"] != "create":
        return None
    time_us = event["time_us"]
    if type(time_us) is not int or time_us <= 0:
        raise ValueError("Invalid timestamp")
    record = commit["record"]
    return bluesky_post(event["did"], commit["rkey"], EPOCH + timedelta(microseconds=time_us),
                        record["text"], extract_hashtags(record), record.get("langs"))


def phrase_pattern(phrase):
    return re.compile(r"(?<!\w)" + re.escape(normalize(phrase)) + r"(?!\w)")


class Matcher:
    def __init__(self, rules):
        self.index = defaultdict(list)
        for rule in rules:
            phrase = normalize(rule["phrase"])
            token = WORD.search(phrase)[0]
            self.index[token].append((
                rule["entity_key"], rule["rule_index"], phrase_pattern(phrase),
                tuple(map(phrase_pattern, rule["required"])),
                tuple(map(phrase_pattern, rule["excluded"])),
            ))

    def match(self, text):
        text = normalize(text)
        matches = {}
        for token in set(WORD.findall(text)):
            for entity, index, phrase, required, excluded in self.index.get(token, ()):
                if any(pattern.search(text) for pattern in excluded):
                    continue
                for hit in phrase.finditer(text):
                    context = text[max(0, hit.start() - 100):hit.end() + 100]
                    if required and not any(pattern.search(context) for pattern in required):
                        continue
                    candidate = (bool(required), index)
                    if entity not in matches or candidate < matches[entity]:
                        matches[entity] = candidate
                    break
        return [(entity, index, "contextual" if contextual else "literal")
                for entity, (contextual, index) in sorted(matches.items())]
