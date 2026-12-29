-- no-transaction
-- SPDX-License-Identifier: Apache-2.0

-- Backs the `environment_work_workspace_session_fk` cascade lookup
-- (`workspace_id = $1 AND data_id = $2`) with a full index because existing
-- workspace/data_id indexes are partial on work state, which the foreign key
-- lookup predicate does not imply.
CREATE INDEX CONCURRENTLY environment_work_workspace_data_idx
    ON environment_work (workspace_id, data_id);
