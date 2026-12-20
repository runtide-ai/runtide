-- SPDX-License-Identifier: Apache-2.0

-- Multiagent coordinator threads, primary/child event visibility, per-thread
-- waiting_thread runs, and subagent tool-call links (ADR 0045).

ALTER TABLE session_threads
    ADD COLUMN spawn_tool_use_id text,
    ADD COLUMN spawn_seq bigint,
    ADD COLUMN stop_reason jsonb,
    ADD COLUMN active_since timestamptz,
    ADD COLUMN active_seconds double precision NOT NULL DEFAULT 0;

ALTER TABLE session_threads
    ADD CONSTRAINT session_threads_status_check
    CHECK (status IN ('running', 'idle', 'rescheduling', 'terminated'));

ALTER TABLE session_threads
    ADD CONSTRAINT session_threads_hierarchy_check
    CHECK (
        (parent_thread_id IS NULL AND spawn_seq IS NULL AND spawn_tool_use_id IS NULL)
        OR (parent_thread_id IS NOT NULL AND spawn_seq IS NOT NULL AND spawn_seq > 0)
    );

ALTER TABLE session_threads
    ADD CONSTRAINT session_threads_workspace_session_id_key
    UNIQUE (workspace_id, session_id, id);

CREATE UNIQUE INDEX session_threads_primary_unique
    ON session_threads (workspace_id, session_id)
    WHERE parent_thread_id IS NULL;

CREATE UNIQUE INDEX session_threads_spawn_seq_unique
    ON session_threads (workspace_id, session_id, spawn_seq)
    WHERE spawn_seq IS NOT NULL;

CREATE UNIQUE INDEX session_threads_spawn_tool_use_unique
    ON session_threads (workspace_id, session_id, spawn_tool_use_id)
    WHERE spawn_tool_use_id IS NOT NULL;

CREATE INDEX session_threads_list_order_idx
    ON session_threads (workspace_id, session_id, parent_thread_id, spawn_seq, created_at, id);

ALTER TABLE session_events
    ADD COLUMN primary_visible boolean NOT NULL DEFAULT true;

CREATE INDEX session_events_primary_visible_idx
    ON session_events (workspace_id, session_id, seq)
    WHERE primary_visible;

ALTER TABLE harness_runs
    DROP CONSTRAINT IF EXISTS harness_runs_state_check;

ALTER TABLE harness_runs
    ADD CONSTRAINT harness_runs_state_check
    CHECK (state IN (
        'queued', 'running', 'waiting_confirmation', 'waiting_custom_tool',
        'waiting_worker', 'waiting_thread', 'stopping', 'completed', 'cancelled', 'failed'
    ));

ALTER TABLE harness_tool_calls
    DROP CONSTRAINT IF EXISTS harness_tool_calls_family_check;

ALTER TABLE harness_tool_calls
    ADD CONSTRAINT harness_tool_calls_family_check
    CHECK (family IN ('builtin', 'custom', 'mcp', 'web', 'subagent'));

ALTER TABLE harness_tool_calls
    DROP CONSTRAINT IF EXISTS harness_tool_calls_state_check;

ALTER TABLE harness_tool_calls
    ADD CONSTRAINT harness_tool_calls_state_check
    CHECK (state IN (
        'pending_confirmation', 'dispatched', 'waiting_custom_result',
        'waiting_thread', 'completed', 'cancelled', 'unknown'
    ));

ALTER TABLE harness_tool_calls
    ADD COLUMN child_thread_id text;

ALTER TABLE harness_tool_calls
    ADD CONSTRAINT harness_tool_calls_child_thread_fk
    FOREIGN KEY (workspace_id, session_id, child_thread_id)
    REFERENCES session_threads (workspace_id, session_id, id);

CREATE UNIQUE INDEX harness_tool_calls_waiting_child_unique
    ON harness_tool_calls (workspace_id, session_id, child_thread_id)
    WHERE child_thread_id IS NOT NULL AND state = 'waiting_thread';
