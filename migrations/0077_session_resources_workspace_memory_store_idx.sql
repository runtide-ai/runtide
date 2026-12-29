-- no-transaction
-- SPDX-License-Identifier: Apache-2.0

-- Backs the `session_resources_workspace_memory_store_fk` `ON DELETE SET NULL`
-- lookup (`workspace_id = $1 AND memory_store_id = $2`) so deleting a memory
-- store does not sequentially scan session_resources across all workspaces.
CREATE INDEX CONCURRENTLY session_resources_workspace_memory_store_idx
    ON session_resources (workspace_id, memory_store_id);
