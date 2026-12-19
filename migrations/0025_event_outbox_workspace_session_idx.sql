-- no-transaction
-- SPDX-License-Identifier: Apache-2.0

-- Accelerates session deletion and retention tombstone cleanup of outbox rows.
CREATE INDEX CONCURRENTLY event_outbox_workspace_session_idx
    ON event_outbox (workspace_id, session_id);
