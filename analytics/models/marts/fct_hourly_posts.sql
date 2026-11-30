SELECT
    DATE_TRUNC('hour', event_time) AS hour_start,
    COUNT(*) AS total_posts,
    COUNT(DISTINCT did) AS unique_users
FROM {{ ref('stg_posts') }}
GROUP BY 1
