BEGIN;
SELECT pg_advisory_xact_lock(2140083002);

CREATE TABLE IF NOT EXISTS bi_state (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    facts_from timestamptz NOT NULL DEFAULT '2000-01-01 00:00:00+00',
    hours_from timestamptz NOT NULL DEFAULT '2000-01-01 00:00:00+00'
);
INSERT INTO bi_state DEFAULT VALUES ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS bi_projects (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    workspace_key text NOT NULL DEFAULT 'local',
    name text NOT NULL,
    UNIQUE (workspace_key, name),
    CHECK (length(name) BETWEEN 1 AND 120)
);

CREATE TABLE IF NOT EXISTS bi_watchlists (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    project_id bigint NOT NULL REFERENCES bi_projects,
    name text NOT NULL,
    data_version bigint NOT NULL DEFAULT 0,
    UNIQUE (project_id, name)
);

CREATE TABLE IF NOT EXISTS bi_revisions (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    watchlist_id bigint NOT NULL REFERENCES bi_watchlists,
    effective_at timestamptz NOT NULL,
    UNIQUE (watchlist_id, effective_at)
);

CREATE TABLE IF NOT EXISTS bi_entities (
    revision_id bigint NOT NULL REFERENCES bi_revisions,
    entity_key text NOT NULL,
    name text NOT NULL,
    kind text NOT NULL CHECK (kind IN ('brand', 'product')),
    role text NOT NULL CHECK (role IN ('focal', 'competitor')),
    parent_key text,
    PRIMARY KEY (revision_id, entity_key),
    FOREIGN KEY (revision_id, parent_key) REFERENCES bi_entities (revision_id, entity_key)
);

CREATE TABLE IF NOT EXISTS bi_rules (
    revision_id bigint NOT NULL,
    entity_key text NOT NULL,
    rule_index integer NOT NULL,
    phrase text NOT NULL,
    method text NOT NULL CHECK (method IN ('keyword', 'alias')),
    required text[] NOT NULL,
    excluded text[] NOT NULL,
    PRIMARY KEY (revision_id, entity_key, rule_index),
    FOREIGN KEY (revision_id, entity_key) REFERENCES bi_entities
);

CREATE TABLE IF NOT EXISTS bi_posts (
    source text NOT NULL,
    event_id text NOT NULL,
    occurred_at timestamptz NOT NULL,
    author text NOT NULL,
    source_url text NOT NULL,
    body text NOT NULL,
    hashtags text[] NOT NULL,
    PRIMARY KEY (source, event_id)
);
CREATE INDEX IF NOT EXISTS bi_posts_time ON bi_posts (occurred_at);

CREATE TABLE IF NOT EXISTS bi_matches (
    revision_id bigint NOT NULL,
    entity_key text NOT NULL,
    source text NOT NULL,
    event_id text NOT NULL,
    rule_index integer NOT NULL,
    confidence text NOT NULL CHECK (confidence IN ('contextual', 'literal')),
    occurred_at timestamptz NOT NULL,
    PRIMARY KEY (revision_id, entity_key, source, event_id),
    FOREIGN KEY (revision_id, entity_key, rule_index) REFERENCES bi_rules,
    FOREIGN KEY (source, event_id) REFERENCES bi_posts ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS bi_matches_time ON bi_matches (revision_id, occurred_at, entity_key);
CREATE INDEX IF NOT EXISTS bi_matches_post ON bi_matches (source, event_id);

CREATE TABLE IF NOT EXISTS bi_mentions_hourly (
    revision_id bigint NOT NULL,
    entity_key text NOT NULL,
    hour_start timestamptz NOT NULL,
    mentions bigint NOT NULL CHECK (mentions > 0),
    PRIMARY KEY (revision_id, hour_start, entity_key),
    FOREIGN KEY (revision_id, entity_key) REFERENCES bi_entities
);
CREATE INDEX IF NOT EXISTS bi_hours_retention ON bi_mentions_hourly (hour_start);

CREATE TABLE IF NOT EXISTS bi_backfill_runs (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    revision_id bigint NOT NULL REFERENCES bi_revisions,
    source text NOT NULL,
    range_start timestamptz NOT NULL,
    range_end timestamptz NOT NULL,
    scanned bigint NOT NULL,
    completed_at timestamptz NOT NULL DEFAULT now(),
    CHECK (range_start < range_end),
    UNIQUE (revision_id,source,range_start,range_end)
);
CREATE INDEX IF NOT EXISTS bi_backfill_revision ON bi_backfill_runs (revision_id, range_start, range_end);

CREATE TABLE IF NOT EXISTS bi_seeds (
    seed_key text PRIMARY KEY,
    watchlist_id bigint NOT NULL REFERENCES bi_watchlists
);

CREATE TABLE IF NOT EXISTS bi_live_progress (
    topic text NOT NULL,
    partition_id integer NOT NULL,
    next_offset bigint NOT NULL,
    observed_from timestamptz,
    observed_through timestamptz,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (topic, partition_id)
);
COMMIT;
