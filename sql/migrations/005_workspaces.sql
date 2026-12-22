-- Run after 002 and 004. Pre-existing workspace keys are quarantined without members.
BEGIN;
SELECT pg_advisory_xact_lock(2140083002);
CREATE TABLE IF NOT EXISTS ts_users (
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 login text NOT NULL UNIQUE, password_hash text NOT NULL,
 admin boolean NOT NULL DEFAULT false, created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS ts_workspaces (
 id text PRIMARY KEY, name text NOT NULL, legacy boolean NOT NULL DEFAULT false,
 created_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO ts_workspaces(id,name,legacy)
 SELECT workspace_key,'Unassigned legacy data',true FROM bi_projects
 UNION SELECT 'local','Unassigned legacy data',true ON CONFLICT DO NOTHING;
DO $$ BEGIN
 IF NOT EXISTS (SELECT FROM pg_constraint WHERE conrelid='bi_projects'::regclass AND conname='bi_project_space') THEN
  ALTER TABLE bi_projects ADD CONSTRAINT bi_project_space FOREIGN KEY(workspace_key) REFERENCES ts_workspaces;
 END IF;
END $$;
CREATE TABLE IF NOT EXISTS ts_members (
 space text REFERENCES ts_workspaces, uid bigint REFERENCES ts_users,
 role text NOT NULL CHECK(role IN ('owner','editor','viewer')),
 PRIMARY KEY(space,uid)
);
CREATE INDEX IF NOT EXISTS ts_member_user ON ts_members(uid,space);
CREATE TABLE IF NOT EXISTS ts_sessions (
 digest bytea PRIMARY KEY, uid bigint NOT NULL REFERENCES ts_users,
 space text NOT NULL REFERENCES ts_workspaces, expires timestamptz NOT NULL,
 revoked timestamptz, created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ts_sessions_user ON ts_sessions(uid) WHERE revoked IS NULL;
CREATE INDEX IF NOT EXISTS ts_sessions_expiry ON ts_sessions(expires);
CREATE TABLE IF NOT EXISTS ts_login_limits (
 bucket bytea PRIMARY KEY, since timestamptz NOT NULL, hits integer NOT NULL
);
CREATE INDEX IF NOT EXISTS ts_limits_age ON ts_login_limits(since);
CREATE TABLE IF NOT EXISTS ts_preferences (
 uid bigint PRIMARY KEY REFERENCES ts_users, defaults text REFERENCES ts_workspaces,
 settings jsonb NOT NULL DEFAULT '{}'
);
CREATE TABLE IF NOT EXISTS ts_audit (
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, at timestamptz NOT NULL DEFAULT now(),
 actor bigint REFERENCES ts_users, space text REFERENCES ts_workspaces, action text NOT NULL, resource bigint
);
CREATE INDEX IF NOT EXISTS ts_audit_space ON ts_audit(space,at DESC);
CREATE TABLE IF NOT EXISTS ts_rules (
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, space text NOT NULL REFERENCES ts_workspaces,
 creator bigint NOT NULL REFERENCES ts_users, revision bigint NOT NULL REFERENCES bi_revisions,
 kind text NOT NULL CHECK(kind IN ('alert','schedule')), config jsonb NOT NULL,
 version integer NOT NULL DEFAULT 1, enabled boolean NOT NULL, due timestamptz NOT NULL,
 last_status text, last_at timestamptz, cooldown_until timestamptz, UNIQUE(space,id)
);
CREATE INDEX IF NOT EXISTS ts_rules_due ON ts_rules(due) WHERE enabled;
CREATE TABLE IF NOT EXISTS ts_occurrences (
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, space text NOT NULL,
 rule_id bigint NOT NULL, version integer NOT NULL, window_end timestamptz NOT NULL,
 data jsonb NOT NULL, FOREIGN KEY(space,rule_id) REFERENCES ts_rules(space,id),
 UNIQUE(rule_id,version,window_end), UNIQUE(space,id)
);
CREATE TABLE IF NOT EXISTS ts_reports (
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, space text NOT NULL REFERENCES ts_workspaces,
 creator bigint NOT NULL REFERENCES ts_users, revision bigint NOT NULL REFERENCES bi_revisions,
 created_at timestamptz NOT NULL DEFAULT now(), query jsonb NOT NULL, report jsonb NOT NULL,
 status text NOT NULL, generation text NOT NULL, UNIQUE(space,id)
);
CREATE INDEX IF NOT EXISTS ts_reports_space ON ts_reports(space,id DESC);
CREATE TABLE IF NOT EXISTS ts_jobs (
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, space text NOT NULL, rule_id bigint NOT NULL,
 version integer NOT NULL, scheduled_for timestamptz NOT NULL, manual boolean NOT NULL DEFAULT false,
 requested_by bigint NOT NULL REFERENCES ts_users, state text NOT NULL DEFAULT 'queued',
 attempts integer NOT NULL DEFAULT 0, available timestamptz NOT NULL DEFAULT now(),
 lease_until timestamptz, lease uuid, finished timestamptz,
 report_id bigint, FOREIGN KEY(space,rule_id) REFERENCES ts_rules(space,id),
 FOREIGN KEY(space,report_id) REFERENCES ts_reports(space,id) ON DELETE SET NULL (report_id),
 UNIQUE(rule_id,version,scheduled_for)
);
CREATE UNIQUE INDEX IF NOT EXISTS ts_one_active ON ts_jobs(rule_id) WHERE state IN ('queued','running');
CREATE INDEX IF NOT EXISTS ts_job_ready ON ts_jobs(available) WHERE state IN ('queued','running');
CREATE TABLE IF NOT EXISTS ts_notifications (
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, space text NOT NULL, uid bigint NOT NULL,
 created_at timestamptz NOT NULL DEFAULT now(), read_at timestamptz,
 occurrence bigint, report_id bigint,
 FOREIGN KEY(space,uid) REFERENCES ts_members ON DELETE CASCADE,
 FOREIGN KEY(space,occurrence) REFERENCES ts_occurrences(space,id),
 FOREIGN KEY(space,report_id) REFERENCES ts_reports(space,id) ON DELETE CASCADE,
 CHECK (num_nonnulls(occurrence,report_id)=1),
 UNIQUE(uid,occurrence), UNIQUE(uid,report_id)
);
CREATE INDEX IF NOT EXISTS ts_inbox ON ts_notifications(space,uid,id DESC);
COMMIT;
