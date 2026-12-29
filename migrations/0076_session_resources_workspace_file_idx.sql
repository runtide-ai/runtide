-- no-transaction
-- SPDX-License-Identifier: Apache-2.0

-- Backs the `session_resources_workspace_file_fk` `ON DELETE SET NULL`
-- lookup (`workspace_id = $1 AND file_id = $2`) so deleting a file does not
-- sequentially scan session_resources across all workspaces.
CREATE INDEX CONCURRENTLY session_resources_workspace_file_idx
    ON session_resources (workspace_id, file_id);
