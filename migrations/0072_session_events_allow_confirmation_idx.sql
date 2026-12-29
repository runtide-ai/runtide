-- no-transaction
-- SPDX-License-Identifier: Apache-2.0

-- Supports the settle-path allow-confirmation lookup by workspace, session,
-- and tool use id. Partial on allow confirmation events so the index only
-- carries confirmation rows. Built CONCURRENTLY for the hot event table; a
-- failed build leaves an INVALID index, repaired by dropping
-- session_events_allow_confirmation_idx and replaying this file.
CREATE INDEX CONCURRENTLY session_events_allow_confirmation_idx
    ON session_events (workspace_id, session_id, (data->>'tool_use_id'))
    WHERE type = 'user.tool_confirmation' AND data->>'result' = 'allow';
