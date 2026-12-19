-- no-transaction
-- SPDX-License-Identifier: Apache-2.0

-- Redundant/dead index on workspace_rate_windows: covered by no query or cleanup task (dead index).
DROP INDEX CONCURRENTLY IF EXISTS workspace_rate_windows_start_idx;
