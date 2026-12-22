SELECT date_trunc('hour',event_time) AS hour_start, source, count(*) AS events
FROM {{ ref('stg_posts') }}
GROUP BY 1,2
