-- no-transaction
-- SPDX-License-Identifier: Apache-2.0

-- Supports paginated memory-version listing by descending id within a store.
CREATE INDEX CONCURRENTLY memory_versions_workspace_store_id_idx
    ON memory_versions (workspace_id, memory_store_id, id DESC);
