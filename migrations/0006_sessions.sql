-- SPDX-License-Identifier: Apache-2.0

CREATE TABLE sessions (
    id text PRIMARY KEY,
    workspace_id text NOT NULL,
    environment_id text NOT NULL,
    agent_id text NOT NULL,
    agent_version integer NOT NULL,
    agent_snapshot jsonb NOT NULL,
    title text,
    metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
    status text NOT NULL DEFAULT 'idle',
    stop_reason jsonb,
    vault_ids text[] NOT NULL DEFAULT '{}',
    outcome_evaluations jsonb NOT NULL DEFAULT '[]'::jsonb,
    usage jsonb NOT NULL DEFAULT '{"input_tokens":0,"output_tokens":0,"cache_read_input_tokens":0,"cache_creation":{"ephemeral_5m_input_tokens":0,"ephemeral_1h_input_tokens":0}}'::jsonb,
    revision bigint NOT NULL DEFAULT 1,
    archived_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX sessions_workspace_idx ON sessions (workspace_id, created_at DESC, id DESC);
CREATE INDEX sessions_agent_idx ON sessions (workspace_id, agent_id, agent_version);

CREATE TABLE session_threads (
    id text PRIMARY KEY,
    workspace_id text NOT NULL,
    session_id text NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    parent_thread_id text REFERENCES session_threads(id) ON DELETE CASCADE,
    status text NOT NULL DEFAULT 'idle',
    agent_snapshot jsonb NOT NULL,
    usage jsonb,
    stats jsonb,
    archived_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX session_threads_session_idx ON session_threads (session_id, created_at, id);

CREATE TABLE session_events (
    workspace_id text NOT NULL,
    session_id text NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    seq bigint NOT NULL,
    id text NOT NULL,
    thread_id text,
    type text NOT NULL,
    data jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (session_id, seq),
    UNIQUE (session_id, id)
);
CREATE INDEX session_events_thread_idx ON session_events (session_id, thread_id, seq);
CREATE INDEX session_events_type_idx ON session_events (session_id, type, seq);

CREATE TABLE session_resources (
    id text PRIMARY KEY,
    workspace_id text NOT NULL,
    session_id text NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    type text NOT NULL,
    file_id text,
    memory_store_id text,
    mount_path text NOT NULL,
    access text,
    name text,
    description text,
    instructions text,
    url text,
    checkout jsonb,
    token_nonce bytea,
    token_ciphertext bytea,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX session_resources_session_idx ON session_resources (session_id, created_at, id);
