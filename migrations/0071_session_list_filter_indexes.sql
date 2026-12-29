-- SPDX-License-Identifier: Apache-2.0

-- Composite indexes matching the authorized session list filters and id
-- cursor order. Each filter column is paired with workspace_id and id so a
-- selective list page walks matching sessions in cursor order instead of
-- filtering every session in the workspace.
CREATE INDEX IF NOT EXISTS sessions_workspace_agent_id_id_idx
    ON sessions (workspace_id, agent_id, id);

CREATE INDEX IF NOT EXISTS sessions_workspace_agent_version_id_idx
    ON sessions (workspace_id, agent_version, id);

CREATE INDEX IF NOT EXISTS sessions_workspace_deployment_id_id_idx
    ON sessions (workspace_id, deployment_id, id)
    WHERE deployment_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS sessions_workspace_status_id_idx
    ON sessions (workspace_id, status, id);
