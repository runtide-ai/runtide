-- SPDX-License-Identifier: Apache-2.0

-- Session event catch-up queries filter by workspace under RLS, then session
-- and seq. The primary key starts at session_id; this index covers the
-- workspace-scoped replay path without a separate filter pass.
CREATE INDEX IF NOT EXISTS session_events_workspace_session_seq_idx
    ON session_events (workspace_id, session_id, seq);

-- Thread replay uses the same workspace/session boundary with a thread filter.
CREATE INDEX IF NOT EXISTS session_events_workspace_session_thread_seq_idx
    ON session_events (workspace_id, session_id, thread_id, seq);
