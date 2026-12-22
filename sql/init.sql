
CREATE TABLE IF NOT EXISTS processed_events (
    event_id TEXT PRIMARY KEY,
    processed_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS hashtag_counts (
    window_start TIMESTAMPTZ NOT NULL,
    hashtag TEXT NOT NULL,
    post_count BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (window_start, hashtag)
);

CREATE TABLE IF NOT EXISTS language_counts (
    window_start TIMESTAMPTZ NOT NULL,
    language TEXT NOT NULL,
    post_count BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (window_start, language)
);

CREATE TABLE IF NOT EXISTS post_counts (
    window_start TIMESTAMPTZ PRIMARY KEY,
    post_count BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS active_users (
    window_start TIMESTAMPTZ NOT NULL,
    did TEXT NOT NULL,
    PRIMARY KEY (window_start, did)
);

CREATE INDEX IF NOT EXISTS idx_hashtag_name
ON hashtag_counts (hashtag);

CREATE INDEX IF NOT EXISTS idx_language_name
ON language_counts (language);

-- M11. One monotonically advancing UTC fence shared by both analytics engines.
CREATE TABLE IF NOT EXISTS ts_lifecycle (
    singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
    sealed_before timestamptz NOT NULL DEFAULT '-infinity',
    rejected bigint NOT NULL DEFAULT 0
);
INSERT INTO ts_lifecycle DEFAULT VALUES ON CONFLICT DO NOTHING;
ALTER TABLE processed_events ADD COLUMN IF NOT EXISTS event_minute timestamptz;
CREATE INDEX IF NOT EXISTS processed_age ON processed_events(processed_at) WHERE event_minute IS NOT NULL;
CREATE TABLE IF NOT EXISTS ts_source_minutes (
    window_start timestamptz, source text, n bigint NOT NULL,
    PRIMARY KEY(window_start,source)
);
CREATE TABLE IF NOT EXISTS ts_source_categories (
    window_start timestamptz, source text, category text, value text, n bigint NOT NULL,
    PRIMARY KEY(window_start,source,category,value)
);
CREATE OR REPLACE FUNCTION ts_accept() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.event_minute < (SELECT sealed_before FROM ts_lifecycle FOR SHARE) THEN
        UPDATE ts_lifecycle SET rejected=rejected+1;
        RETURN NULL;
    END IF;
    IF NEW.event_minute IS NULL THEN RAISE EXCEPTION 'event_minute required for M11 writers'; END IF;
    RETURN NEW;
END $$;
CREATE OR REPLACE TRIGGER ts_accept BEFORE INSERT ON processed_events
FOR EACH ROW EXECUTE FUNCTION ts_accept();

CREATE OR REPLACE FUNCTION ts_count_sources() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO ts_source_minutes
    SELECT event_minute,split_part(event_id,':',1),count(*) FROM inserted
    WHERE event_id LIKE 'github:%' OR event_id LIKE 'hackernews:%' GROUP BY 1,2
    ON CONFLICT (window_start,source) DO UPDATE SET n=ts_source_minutes.n+excluded.n;
    RETURN NULL;
END $$;
CREATE OR REPLACE TRIGGER ts_count_sources AFTER INSERT ON processed_events
REFERENCING NEW TABLE AS inserted FOR EACH STATEMENT EXECUTE FUNCTION ts_count_sources();
