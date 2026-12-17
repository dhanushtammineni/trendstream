BEGIN;
SELECT pg_advisory_xact_lock(2140083002);
ALTER TABLE bi_posts ADD COLUMN IF NOT EXISTS language text;
CREATE TABLE IF NOT EXISTS bi_sentiment (
    source text NOT NULL, event_id text NOT NULL, profile text NOT NULL,
    fingerprint text,
    status text NOT NULL CHECK (status IN ('classified','empty','unknown_language','unsupported','failed')),
    label text NOT NULL CHECK (label IN ('positive','negative','neutral','unavailable')),
    scores double precision[],
    processed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source,event_id,profile),
    FOREIGN KEY (source,event_id) REFERENCES bi_posts ON DELETE CASCADE,
    CHECK ((status='classified') = (label <> 'unavailable')),
    CHECK ((status='classified') = (scores IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS bi_sentiment_cache ON bi_sentiment(profile,fingerprint) WHERE status='classified';
CREATE TABLE IF NOT EXISTS bi_anomalies (
    revision_id bigint NOT NULL, entity_key text NOT NULL, profile text NOT NULL,
    kind text NOT NULL, hour_start timestamptz NOT NULL,
    baseline double precision NOT NULL, observed double precision NOT NULL,
    severity double precision NOT NULL, detected_at timestamptz NOT NULL DEFAULT now(),
    evidence text[] NOT NULL,
    PRIMARY KEY (revision_id,profile,hour_start,entity_key,kind),
    FOREIGN KEY (revision_id,entity_key) REFERENCES bi_entities
);
CREATE INDEX IF NOT EXISTS bi_anomaly_age ON bi_anomalies(hour_start);
COMMIT;
