-- no-transaction
-- SPDX-License-Identifier: Apache-2.0

-- Backs the composite `harness_runs_workspace_session_fk` cascade lookup
-- (`workspace_id = $1 AND session_id = $2`) so deleting a session does not
-- scan every harness run in the workspace. Non-partial because the foreign
-- key lookup qualifies no state predicate.
CREATE INDEX CONCURRENTLY harness_runs_workspace_session_idx
    ON harness_runs (workspace_id, session_id);
