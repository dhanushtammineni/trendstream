-- Called inside the migration transaction after init.sql and M10.
CREATE TABLE IF NOT EXISTS ts_history (
    grain text, bucket timestamptz, source text, metric text, revision bigint, dimension text,
    n bigint NOT NULL CHECK(n>=0), positive bigint NOT NULL DEFAULT 0,
    neutral bigint NOT NULL DEFAULT 0, negative bigint NOT NULL DEFAULT 0,
    CHECK(positive+neutral+negative<=n),
    PRIMARY KEY(grain,bucket,metric,revision,source,dimension)
);
CREATE TABLE IF NOT EXISTS ts_export_queue(day_start timestamptz PRIMARY KEY);
CREATE INDEX IF NOT EXISTS bi_matches_expiry ON bi_matches(occurred_at);
CREATE INDEX IF NOT EXISTS topic_run_expiry ON semantic_topic_runs(window_start);
CREATE INDEX IF NOT EXISTS backfill_expiry ON bi_backfill_runs(range_end);

-- The residual of the M1 total after external contributions is Bluesky.
-- Legacy hourly matches can survive older M10 evidence pruning.
CREATE OR REPLACE FUNCTION ts_slice(lo timestamptz, hi timestamptz, model text)
RETURNS TABLE(bucket timestamptz,source text,metric text,revision bigint,dimension text,
              n bigint,positive bigint,neutral bigint,negative bigint)
LANGUAGE sql STABLE AS $$
WITH external AS (
    SELECT date_trunc('hour',window_start,'UTC') h,source s,sum(n)::bigint v
    FROM ts_source_minutes WHERE window_start>=lo AND window_start<hi GROUP BY 1,2
), totals AS (
    SELECT date_trunc('hour',window_start,'UTC') h,sum(post_count)::bigint v
    FROM post_counts WHERE window_start>=lo AND window_start<hi GROUP BY 1
), matched AS (
    SELECT date_trunc('hour',m.occurred_at,'UTC') h,m.source s,m.revision_id r,m.entity_key k,
           CASE WHEN count(*) OVER (PARTITION BY m.revision_id,m.source,m.event_id)=1
                THEN t.label END label
    FROM bi_matches m LEFT JOIN bi_sentiment t ON (m.source,m.event_id,model)=(t.source,t.event_id,t.profile)
    WHERE m.occurred_at>=lo AND m.occurred_at<hi
), counts AS (
    SELECT h,s,r,k,count(*) v,count(*) FILTER(WHERE label='positive') p,
           count(*) FILTER(WHERE label='neutral') u,count(*) FILTER(WHERE label='negative') d
    FROM matched GROUP BY 1,2,3,4
)
SELECT h,s,'events',0::bigint,'',v,0::bigint,0::bigint,0::bigint FROM external
UNION ALL
SELECT t.h,'bluesky','events',0,'',t.v-coalesce(sum(e.v),0)::bigint,0,0,0
FROM totals t LEFT JOIN external e USING(h) GROUP BY t.h,t.v
UNION ALL
SELECT h,s,'mentions',r,k,v,p,u,d FROM counts
UNION ALL
SELECT a.hour_start,'unattributed','mentions',a.revision_id,a.entity_key,
       a.mentions-coalesce(sum(c.v),0)::bigint,0,0,0
FROM bi_mentions_hourly a LEFT JOIN counts c
ON (a.hour_start,a.revision_id,a.entity_key)=(c.h,c.r,c.k)
WHERE a.hour_start>=lo AND a.hour_start<hi GROUP BY a.hour_start,a.revision_id,a.entity_key,a.mentions
$$;
