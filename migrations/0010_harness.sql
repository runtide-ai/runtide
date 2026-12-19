-- SPDX-License-Identifier: Apache-2.0

ALTER TABLE agent_versions
    ADD COLUMN harness_id text NOT NULL DEFAULT 'native',
    ADD COLUMN harness_version integer NOT NULL DEFAULT 1;

ALTER TABLE sessions
    ADD COLUMN harness_id text NOT NULL DEFAULT 'native',
    ADD COLUMN harness_version integer NOT NULL DEFAULT 1;

ALTER TABLE session_threads
    ADD COLUMN harness_id text NOT NULL DEFAULT 'native',
    ADD COLUMN harness_version integer NOT NULL DEFAULT 1;

CREATE TABLE harness_runs (
    id text PRIMARY KEY,
    workspace_id text NOT NULL,
    session_id text NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    thread_id text NOT NULL,
    turn_start_seq bigint NOT NULL DEFAULT 0,
    state text NOT NULL DEFAULT 'queued',
    runnable boolean NOT NULL DEFAULT false,
    wake_reason text,
    cursor_seq bigint NOT NULL DEFAULT 0,
    lease_owner text,
    lease_epoch bigint NOT NULL DEFAULT 0,
    lease_expires_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    CHECK (state IN (
        'queued', 'running', 'waiting_confirmation', 'waiting_custom_tool',
        'waiting_worker', 'stopping', 'completed', 'cancelled', 'failed'
    ))
);
CREATE UNIQUE INDEX harness_runs_active_unique
    ON harness_runs (workspace_id, session_id, thread_id)
    WHERE state NOT IN ('completed', 'cancelled', 'failed');
CREATE INDEX harness_runs_runnable_idx
    ON harness_runs (runnable, lease_expires_at, created_at)
    WHERE state NOT IN ('completed', 'cancelled', 'failed');

CREATE TABLE harness_model_attempts (
    id text PRIMARY KEY,
    workspace_id text NOT NULL,
    session_id text NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    thread_id text NOT NULL,
    run_id text NOT NULL REFERENCES harness_runs(id) ON DELETE CASCADE,
    start_event_id text NOT NULL,
    provider_id text NOT NULL,
    wire_model text NOT NULL,
    request_manifest jsonb NOT NULL DEFAULT '{}'::jsonb,
    state text NOT NULL,
    provider_state jsonb NOT NULL DEFAULT '{}'::jsonb,
    usage jsonb NOT NULL DEFAULT '{}'::jsonb,
    error jsonb,
    started_at timestamptz NOT NULL DEFAULT now(),
    ended_at timestamptz,
    CHECK (state IN ('started', 'completed', 'failed', 'aborted'))
);
CREATE INDEX harness_model_attempts_run_idx
    ON harness_model_attempts (run_id, state);
CREATE INDEX harness_model_attempts_session_idx
    ON harness_model_attempts (workspace_id, session_id, started_at DESC);

CREATE TABLE harness_tool_calls (
    tool_use_id text PRIMARY KEY,
    workspace_id text NOT NULL,
    session_id text NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    thread_id text NOT NULL,
    run_id text NOT NULL REFERENCES harness_runs(id) ON DELETE CASCADE,
    family text NOT NULL,
    name text NOT NULL,
    state text NOT NULL,
    work_id text,
    claim_generation bigint,
    result_event_id text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CHECK (family IN ('builtin', 'custom', 'mcp')),
    CHECK (state IN (
        'pending_confirmation', 'dispatched', 'waiting_custom_result',
        'completed', 'cancelled', 'unknown'
    ))
);
CREATE INDEX harness_tool_calls_run_idx
    ON harness_tool_calls (run_id, state);
CREATE INDEX harness_tool_calls_session_idx
    ON harness_tool_calls (workspace_id, session_id, state);
