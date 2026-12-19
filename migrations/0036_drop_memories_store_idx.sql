-- no-transaction
-- SPDX-License-Identifier: Apache-2.0

-- Redundant/dead index on memories: covered by memories_memory_store_id_path_key.
DROP INDEX CONCURRENTLY IF EXISTS memories_store_idx;
