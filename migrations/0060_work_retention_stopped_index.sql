-- no-transaction
-- SPDX-License-Identifier: Apache-2.0

-- Supports bounded retention cleanup of terminal stopped work and drives
-- per-work session token cleanup through session_tokens_work_idx.
CREATE INDEX CONCURRENTLY environment_work_stopped_retention_idx
    ON environment_work (workspace_id, (COALESCE(stopped_at, updated_at)), id)
    WHERE state = 'stopped';
