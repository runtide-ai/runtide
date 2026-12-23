-- SPDX-License-Identifier: Apache-2.0

-- Workspace-scoped override for the optional Runtide thinking-content
-- extension (ADR 0059). The absence of a row means the workspace follows the
-- deployment default from `MA_THINKING_CONTENT_ENABLED`.

CREATE TABLE workspace_thinking_content (
    workspace_id text PRIMARY KEY REFERENCES workspaces (id) ON DELETE CASCADE,
    enabled boolean NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);

ALTER TABLE workspace_thinking_content ENABLE ROW LEVEL SECURITY;
ALTER TABLE workspace_thinking_content FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_thinking_content_workspace_isolation
    ON workspace_thinking_content
    USING (workspace_id = current_setting('app.workspace_id', true))
    WITH CHECK (workspace_id = current_setting('app.workspace_id', true));

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'runtide_app') THEN
        GRANT SELECT, INSERT, UPDATE, DELETE
            ON TABLE workspace_thinking_content
            TO runtide_app;
    END IF;
END
$$;
