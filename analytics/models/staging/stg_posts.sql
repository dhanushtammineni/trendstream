WITH raw_posts AS (
    SELECT *
    FROM read_parquet(
        '../data/raw/**/*.parquet',
        hive_partitioning = true
    )
),
deduplicated AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY event_id
            ORDER BY event_time, kafka_partition, kafka_offset
        ) AS row_num
    FROM raw_posts
)
SELECT
    event_id,
    did,
    event_time,
    text,
    hashtags,
    languages,
    kafka_partition,
    kafka_offset
FROM deduplicated
WHERE row_num = 1
