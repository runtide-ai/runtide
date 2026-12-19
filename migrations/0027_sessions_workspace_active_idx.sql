-- no-transaction
-- SPDX-License-Identifier: Apache-2.0

-- Covers the active-session quota count predicate.
CREATE INDEX CONCURRENTLY sessions_workspace_active_idx
    ON sessions (workspace_id)
    WHERE archived_at IS NULL AND status <> 'terminated';
