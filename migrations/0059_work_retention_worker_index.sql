-- no-transaction
-- SPDX-License-Identifier: Apache-2.0

-- Supports bounded retention cleanup of idle worker records oldest-first
-- without a sequential scan or sort.
CREATE INDEX CONCURRENTLY environment_work_workers_retention_idx
    ON environment_work_workers (workspace_id, last_polled_at, environment_id, worker_id);
