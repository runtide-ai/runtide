-- no-transaction
-- SPDX-License-Identifier: Apache-2.0

-- Supports stale deployment-run sweeps filtered to unstarted, error-free runs.
CREATE INDEX CONCURRENTLY deployment_runs_workspace_expired_idx
    ON deployment_runs (workspace_id, created_at)
    WHERE session_id IS NULL AND error IS NULL;
