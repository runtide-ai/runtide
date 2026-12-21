-- SPDX-License-Identifier: Apache-2.0

-- Deletion sentinel side table for `session.deleted` (ADR 0048).
--
-- Session deletion stays a hard delete; this table has no session foreign key
-- so the sentinel survives the session cascade and lets live session/thread
-- event streams observe the deletion, emit one canonical `session.deleted`
-- frame, and close. Rows are workspace-scoped, purged in bounded batches by
-- retention sweeps, and removed during tombstone replay.

CREATE TABLE session_deleted_events (
    workspace_id text NOT NULL REFERENCES workspaces (id) ON DELETE CASCADE,
    session_id text NOT NULL,
    seq bigint NOT NULL,
    id text NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace_id, session_id, seq),
    UNIQUE (workspace_id, session_id, id),
    CHECK (seq > 0)
);

CREATE INDEX session_deleted_events_workspace_processed_idx
    ON session_deleted_events (workspace_id, processed_at);

ALTER TABLE session_deleted_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE session_deleted_events FORCE ROW LEVEL SECURITY;
CREATE POLICY session_deleted_events_workspace_isolation
    ON session_deleted_events
    USING (workspace_id = current_setting('app.workspace_id', true))
    WITH CHECK (workspace_id = current_setting('app.workspace_id', true));

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'runtide_app') THEN
        GRANT SELECT, INSERT, UPDATE, DELETE
            ON TABLE session_deleted_events
            TO runtide_app;
    END IF;
END
$$;
