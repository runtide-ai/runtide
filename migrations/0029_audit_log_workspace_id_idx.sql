-- no-transaction
-- SPDX-License-Identifier: Apache-2.0

-- Matches list_audit_log's workspace filter and ORDER BY id DESC.
CREATE INDEX CONCURRENTLY audit_log_workspace_id_idx
    ON audit_log (workspace_id, id DESC);
