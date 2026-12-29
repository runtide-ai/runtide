-- no-transaction
-- SPDX-License-Identifier: Apache-2.0

-- Backs the `session_threads_workspace_parent_fk` self-reference cascade
-- lookup (`workspace_id = $1 AND parent_thread_id = $2`) so deleting a parent
-- thread or session does not scan the workspace's thread rows per thread.
CREATE INDEX CONCURRENTLY session_threads_workspace_parent_idx
    ON session_threads (workspace_id, parent_thread_id);
