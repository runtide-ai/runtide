-- no-transaction
-- SPDX-License-Identifier: Apache-2.0

-- Supports paginated skill-version listing by id within a skill.
CREATE INDEX CONCURRENTLY skill_versions_workspace_skill_id_idx
    ON skill_versions (workspace_id, skill_id, id);
