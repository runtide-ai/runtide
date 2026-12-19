-- no-transaction
-- SPDX-License-Identifier: Apache-2.0

-- Matches the retention sweep filter and ordering by coalesced terminal time.
CREATE INDEX CONCURRENTLY sessions_retention_sweep_idx
    ON sessions (workspace_id, (COALESCE(archived_at, updated_at)), id)
    WHERE archived_at IS NOT NULL OR status = 'terminated';
