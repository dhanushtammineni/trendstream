WITH expanded AS (
    SELECT
        DATE_TRUNC('hour', event_time) AS hour_start,
        UNNEST(languages) AS language
    FROM {{ ref('stg_posts') }}
)
SELECT
    hour_start,
    language,
    COUNT(*) AS post_count
FROM expanded
GROUP BY 1, 2
