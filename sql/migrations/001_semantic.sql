BEGIN;
SELECT pg_advisory_xact_lock(2140083001);
CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE IF NOT EXISTS semantic_embeddings (
    model_key text NOT NULL,
    event_id text NOT NULL,
    post_text text NOT NULL CHECK (post_text <> ''),
    occurred_at timestamptz NOT NULL,
    embedded_at timestamptz NOT NULL DEFAULT now(),
    model_name text NOT NULL,
    model_revision text NOT NULL,
    model_config jsonb NOT NULL,
    embedding vector(384) NOT NULL,
    PRIMARY KEY (model_key, event_id)
);

ALTER TABLE semantic_embeddings ADD COLUMN IF NOT EXISTS source_url text;
CREATE INDEX IF NOT EXISTS semantic_embeddings_model_time
ON semantic_embeddings (model_key, occurred_at DESC);

CREATE INDEX IF NOT EXISTS semantic_embeddings_time
ON semantic_embeddings (occurred_at);

CREATE INDEX IF NOT EXISTS semantic_embeddings_cosine
ON semantic_embeddings USING hnsw (embedding vector_cosine_ops)
WITH (m = 16, ef_construction = 64);

CREATE TABLE IF NOT EXISTS semantic_topic_runs (
    run_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    model_key text NOT NULL,
    window_start timestamptz NOT NULL,
    window_end timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    status text NOT NULL CHECK (status IN ('empty', 'insufficient_samples', 'complete')),
    sample_count integer NOT NULL CHECK (sample_count >= 0),
    noise_count integer NOT NULL CHECK (noise_count BETWEEN 0 AND sample_count),
    parameters jsonb NOT NULL,
    UNIQUE (run_id, model_key)
);

CREATE INDEX IF NOT EXISTS semantic_topic_runs_latest
ON semantic_topic_runs (model_key, run_id DESC);

CREATE TABLE IF NOT EXISTS semantic_topics (
    run_id bigint NOT NULL REFERENCES semantic_topic_runs ON DELETE CASCADE,
    cluster_index integer NOT NULL,
    label text NOT NULL,
    member_count integer NOT NULL CHECK (member_count > 0),
    PRIMARY KEY (run_id, cluster_index)
);

CREATE TABLE IF NOT EXISTS semantic_topic_members (
    run_id bigint NOT NULL,
    cluster_index integer NOT NULL,
    model_key text NOT NULL,
    event_id text NOT NULL,
    membership_strength real NOT NULL CHECK (membership_strength BETWEEN 0 AND 1),
    representative_rank integer CHECK (representative_rank BETWEEN 1 AND 3),
    PRIMARY KEY (run_id, event_id),
    FOREIGN KEY (run_id, model_key) REFERENCES semantic_topic_runs (run_id, model_key) ON DELETE CASCADE,
    FOREIGN KEY (run_id, cluster_index) REFERENCES semantic_topics ON DELETE CASCADE,
    FOREIGN KEY (model_key, event_id) REFERENCES semantic_embeddings ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS semantic_topic_members_embedding
ON semantic_topic_members (model_key, event_id);

CREATE INDEX IF NOT EXISTS semantic_topic_members_cluster
ON semantic_topic_members (run_id, cluster_index, representative_rank);
COMMIT;
