{% if execute and run_query("SELECT count(*) FROM glob('../data/raw/**/*.parquet')").rows[0][0] == 0 %}
SELECT NULL::VARCHAR AS event_id, NULL::VARCHAR AS source, NULL::VARCHAR AS source_url,
       NULL::VARCHAR AS event_type, NULL::VARCHAR AS metadata, NULL::VARCHAR AS did,
       NULL::TIMESTAMPTZ AS event_time, NULL::VARCHAR AS text, NULL::VARCHAR[] AS hashtags,
       NULL::VARCHAR[] AS languages, NULL::INTEGER AS kafka_partition, NULL::BIGINT AS kafka_offset
WHERE false
{% else %}
WITH raw_posts AS (
    SELECT *
    FROM read_parquet(
        '../data/raw/**/*.parquet',
        hive_partitioning = true, union_by_name = true
    )
    UNION ALL BY NAME
    SELECT NULL::VARCHAR AS source_url,NULL::VARCHAR AS event_type,NULL::VARCHAR AS metadata WHERE false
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
    CASE split_part(event_id, ':', 1) WHEN 'github' THEN 'github'
        WHEN 'hackernews' THEN 'hackernews' ELSE 'bluesky' END AS source,
    source_url, coalesce(event_type, 'post') AS event_type, metadata,
    did,
    event_time,
    text,
    hashtags,
    languages,
    kafka_partition,
    kafka_offset
FROM deduplicated
WHERE row_num = 1
{% endif %}
