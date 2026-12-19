-- SPDX-License-Identifier: Apache-2.0

CREATE TABLE environment_work (
    id text PRIMARY KEY,
    workspace_id text NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    environment_id text NOT NULL REFERENCES environments(id) ON DELETE CASCADE,
    data_type text NOT NULL DEFAULT 'session',
    data_id text NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    state text NOT NULL DEFAULT 'queued',
    metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
    claim_generation bigint NOT NULL DEFAULT 0,
    claim_worker_id text,
    claimed_at timestamptz,
    acknowledged_at timestamptz,
    started_at timestamptz,
    latest_heartbeat_at timestamptz,
    stop_requested_at timestamptz,
    stopped_at timestamptz,
    heartbeat_ttl_seconds integer NOT NULL DEFAULT 90,
    revision bigint NOT NULL DEFAULT 1,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CHECK (state IN ('queued', 'starting', 'active', 'stopping', 'stopped')),
    CHECK (heartbeat_ttl_seconds > 0)
);
CREATE INDEX environment_work_queue_idx
    ON environment_work (workspace_id, environment_id, state, created_at, id);
CREATE UNIQUE INDEX environment_work_active_session_unique
    ON environment_work (workspace_id, data_id)
    WHERE data_type = 'session' AND state IN ('queued', 'starting', 'active');

CREATE TABLE session_tokens (
    id text PRIMARY KEY,
    workspace_id text NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    session_id text NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    work_id text NOT NULL REFERENCES environment_work(id) ON DELETE CASCADE,
    claim_generation bigint NOT NULL,
    token_hash bytea NOT NULL UNIQUE,
    revoked_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX session_tokens_work_idx ON session_tokens (work_id, revoked_at);
CREATE INDEX session_tokens_session_idx ON session_tokens (session_id, revoked_at);

CREATE TABLE environment_keys (
    id text PRIMARY KEY,
    workspace_id text NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    environment_id text NOT NULL REFERENCES environments(id) ON DELETE CASCADE,
    key_prefix text NOT NULL,
    key_hash bytea NOT NULL UNIQUE,
    created_at timestamptz NOT NULL DEFAULT now(),
    revoked_at timestamptz
);
CREATE INDEX environment_keys_environment_idx ON environment_keys (environment_id, revoked_at);
CREATE INDEX environment_keys_workspace_idx ON environment_keys (workspace_id);

CREATE TABLE environment_work_workers (
    workspace_id text NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    environment_id text NOT NULL REFERENCES environments(id) ON DELETE CASCADE,
    worker_id text NOT NULL,
    last_polled_at timestamptz NOT NULL,
    PRIMARY KEY (workspace_id, environment_id, worker_id)
);
CREATE INDEX environment_work_workers_env_idx
    ON environment_work_workers (workspace_id, environment_id, last_polled_at);
