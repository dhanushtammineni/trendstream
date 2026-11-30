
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
