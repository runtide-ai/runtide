-- no-transaction
-- SPDX-License-Identifier: Apache-2.0

-- Supports environment session-references checks and session deletion guards.
CREATE INDEX CONCURRENTLY sessions_workspace_environment_idx
    ON sessions (workspace_id, environment_id);
