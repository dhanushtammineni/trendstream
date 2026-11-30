WITH expanded AS (
    SELECT
        event_id,
        DATE_TRUNC('hour', event_time) AS hour_start,
        UNNEST(hashtags) AS hashtag
    FROM {{ ref('stg_posts') }}
)
SELECT
    hour_start,
    hashtag,
    COUNT(*) AS post_count
FROM expanded
GROUP BY 1, 2
