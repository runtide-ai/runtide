-- no-transaction
-- SPDX-License-Identifier: Apache-2.0

-- Redundant/dead index on deletion_tombstones: covered by deletion_tombstones_workspace_pending_idx.
DROP INDEX CONCURRENTLY IF EXISTS deletion_tombstones_pending_idx;
