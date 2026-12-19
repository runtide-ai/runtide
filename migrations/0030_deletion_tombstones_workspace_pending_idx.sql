-- no-transaction
-- SPDX-License-Identifier: Apache-2.0

-- Replaces the global deletion_tombstones_pending_idx with a workspace-scoped
-- partial index matching process_deletion_tombstones.
CREATE INDEX CONCURRENTLY deletion_tombstones_workspace_pending_idx
    ON deletion_tombstones (workspace_id, requested_at, id)
    WHERE status IN ('pending', 'failed');
