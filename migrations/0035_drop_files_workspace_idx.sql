-- no-transaction
-- SPDX-License-Identifier: Apache-2.0

-- Redundant/dead index on files: covered by files_workspace_id_id_key.
DROP INDEX CONCURRENTLY IF EXISTS files_workspace_idx;
