-- SPDX-License-Identifier: Apache-2.0

-- Per session/thread deferred MCP exposure baseline and activation state
-- (ADR 0053 Phase 3). Rows cascade with session thread deletion and are
-- workspace-owned with forced row-level security.

CREATE TABLE harness_mcp_tool_state (
    workspace_id text NOT NULL REFERENCES workspaces (id) ON DELETE CASCADE,
    session_id text NOT NULL,
    thread_id text NOT NULL,
    mode text NOT NULL,
    server_modes jsonb NOT NULL DEFAULT '{}'::jsonb,
    deferred_summary text NOT NULL DEFAULT '',
    active_tools jsonb NOT NULL DEFAULT '[]'::jsonb,
    baseline_fingerprint text NOT NULL,
    revision bigint NOT NULL DEFAULT 1,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace_id, session_id, thread_id),
    FOREIGN KEY (workspace_id, session_id, thread_id)
        REFERENCES session_threads (workspace_id, session_id, id)
        ON DELETE CASCADE,
    CHECK (revision > 0),
    CHECK (jsonb_typeof(server_modes) = 'object'),
    CHECK (jsonb_typeof(active_tools) = 'array')
);

ALTER TABLE harness_mcp_tool_state ENABLE ROW LEVEL SECURITY;
ALTER TABLE harness_mcp_tool_state FORCE ROW LEVEL SECURITY;
CREATE POLICY harness_mcp_tool_state_workspace_isolation
    ON harness_mcp_tool_state
    USING (workspace_id = current_setting('app.workspace_id', true))
    WITH CHECK (workspace_id = current_setting('app.workspace_id', true));

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'runtide_app') THEN
        GRANT SELECT, INSERT, UPDATE, DELETE
            ON TABLE harness_mcp_tool_state
            TO runtide_app;
    END IF;
END
$$;
