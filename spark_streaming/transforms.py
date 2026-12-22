"""Parse Bluesky creates and prepare windowed contribution rows."""
import json

from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, LongType, StringType, StructType

FEATURE = StructType().add("$type", "string").add("tag", "string")
FACET = StructType().add("features", ArrayType(FEATURE))
RECORD = (
    StructType().add("text", "string").add("tags", ArrayType(StringType()))
    .add("langs", ArrayType(StringType())).add("facets", ArrayType(FACET))
)
COMMIT = (
    StructType().add("operation", "string").add("collection", "string")
    .add("rkey", "string").add("record", RECORD)
)
EVENT = (
    StructType().add("kind", "string").add("did", "string").add("time_us", LongType())
    .add("source", "string").add("schema_version", LongType()).add("event_type", "string")
    .add("commit", COMMIT).add("_corrupt_record", "string")
)

# Python's \w is Unicode alphanumeric plus underscore. Java's (?U)\w is broader.
WORD = r"[\p{L}\p{N}_]"
HASHTAG = rf"(?<!{WORD})#({WORD}+)"
JSON_STRING_OR_NULL = r'(?:"(?:[^"\\]|\\.)*"|null)'
STRING_ARRAY = rf"^\[\s*(?:{JSON_STRING_OR_NULL}(?:\s*,\s*{JSON_STRING_OR_NULL})*)?\s*\]$"


@F.udf(StructType().add("hashtags", ArrayType(StringType())).add("languages", ArrayType(StringType())))
def normalize_exceptions(tags, languages, untyped_record):
    # Spark StringType can coerce JSON numbers and booleans into strings.
    # Parse exceptional records only, so these values are ignored as in Python.
    if untyped_record is not None:
        record = json.loads(untyped_record)
        tags += [tag for tag in record.get("tags") or [] if isinstance(tag, str)]
        tags += [
            feature["tag"]
            for facet in record.get("facets") or []
            if isinstance(facet, dict)
            for feature in facet.get("features") or []
            if isinstance(feature, dict) and feature.get("$type") == "app.bsky.richtext.facet#tag"
            and isinstance(feature.get("tag"), str)
        ]
        languages += [lang for lang in record.get("langs") or [] if isinstance(lang, str)]
    return (
        [tag.casefold() for tag in tags if tag and "\0" not in tag],
        [lang.lower() for lang in languages if lang and "\0" not in lang],
    )


def nonempty(values):
    return F.filter(F.coalesce(values, F.array().cast("array<string>")),
                    lambda value: value.isNotNull() & (value != "") & ~value.contains("\0"))


def parse_events(records, future_skew_seconds=300):
    data = records.select(
        F.from_json(F.col("value").cast("string"), EVENT, {
            "mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record",
            "allowSingleQuotes": "false", "allowNonNumericNumbers": "false",
        }).alias("event"),
        F.get_json_object(F.col("value").cast("string"), "$.commit.record").alias("raw_record"),
        F.col("timestamp").alias("kafka_time"), "partition", "offset",
    ).select("event.*", "raw_record", "kafka_time", "partition", "offset")
    # Kafka timestamps from the existing ingestor are producer timestamps. Using this
    # source field instead of the wall clock makes the validation stable on replay.
    latest = F.unix_micros("kafka_time") + future_skew_seconds * 1_000_000
    legacy = (F.col("commit.collection") == "app.bsky.feed.post") & F.col("did").startswith("did:")
    external = ((F.col("schema_version") == 1) & F.col("source").isin("github", "hackernews")
                & F.col("event_type").isin("story", "comment", "issue", "pull")
                & (F.col("commit.collection") == F.concat(F.lit("ts."), "event_type"))
                & F.col("commit.rkey").rlike("^[1-9][0-9]{0,18}$")
                & F.col("did").startswith(F.concat("source", F.lit(":"))))
    valid = data.where(
        F.col("_corrupt_record").isNull()
        & (F.col("kind") == "commit")
        & (legacy | external)
        & (F.col("commit.operation") == "create")
        & (F.length("did") > 4) & ~F.col("did").contains("\0")
        & (F.length("commit.rkey") > 0) & ~F.col("commit.rkey").contains("\0")
        & F.col("commit.record.text").isNotNull()
        & (F.col("time_us") > 0) & (F.col("time_us") <= latest)
    )
    record = F.col("commit.record")
    inline_tags = F.regexp_extract_all(record["text"], F.lit(HASHTAG), 1)
    features = F.flatten(F.transform(record["facets"], lambda facet:
        F.coalesce(facet["features"], F.array().cast(ArrayType(FEATURE)))))
    facet_tags = F.transform(F.filter(features, lambda feature:
        feature["$type"] == "app.bsky.richtext.facet#tag"), lambda feature: feature["tag"])
    raw_tags = F.get_json_object("raw_record", "$.tags")
    raw_langs = F.get_json_object("raw_record", "$.langs")
    raw_facets = F.get_json_object("raw_record", "$.facets")
    coercible = (
        F.coalesce(~raw_tags.rlike(STRING_ARRAY), F.lit(False))
        | F.coalesce(~raw_langs.rlike(STRING_ARRAY), F.lit(False))
        | F.coalesce(raw_facets.rlike(r'"tag"\s*:\s*[^"\s]'), F.lit(False))
    )
    tags = F.concat(nonempty(inline_tags), nonempty(F.when(~coercible, record["tags"])),
                    nonempty(F.when(~coercible, facet_tags)))
    langs = nonempty(F.when(~coercible, record["langs"]))

    def ascii_only(value):
        return value.rlike(r"^[\x00-\x7F]*$")

    # Native lowercase covers ASCII. Unicode case folding matches the Python baseline.
    exceptions = normalize_exceptions(
        F.array_distinct(F.filter(tags, lambda tag: ~ascii_only(tag))),
        F.array_distinct(F.filter(langs, lambda lang: ~ascii_only(lang))),
        F.when(coercible, F.col("raw_record")),
    )
    native_tags = F.transform(F.filter(tags, ascii_only), lambda tag: F.lower(tag))
    native_langs = F.transform(F.filter(langs, ascii_only), lambda lang: F.lower(lang))
    languages = F.array_distinct(F.concat(native_langs, exceptions["languages"]))
    return valid.select(
        F.when(legacy, F.concat_ws(":", "did", "commit.collection", "commit.rkey"))
        .otherwise(F.concat_ws(":", "source", "event_type", "commit.rkey")).alias("event_id"),
        "did", F.timestamp_micros("time_us").alias("event_time"),
        F.array_distinct(F.concat(native_tags, exceptions["hashtags"])).alias("hashtags"),
        F.when(F.size(languages) > 0, languages).otherwise(F.array(F.lit("unknown"))).alias("languages"),
        "partition", "offset",
    )


def window_events(events, watermark, *, include_event_time=False):
    if events.isStreaming:
        events = events.withWatermark("event_time", watermark).dropDuplicatesWithinWatermark(["event_id"])
    extra = [F.unix_micros("event_time").alias("event_time_us")] if include_event_time else []
    return events.select("event_id", F.window("event_time", "1 minute").start.alias("window_start"),
                         "did", "hashtags", "languages", "partition", "offset", *extra)
