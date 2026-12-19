-- SPDX-License-Identifier: Apache-2.0

-- Batch 1 of 4: removes legacy single-column foreign keys that are strictly
-- covered by the composite (workspace_id, parent_id) foreign keys from 0011
-- with identical ON DELETE semantics. Each migration bounds the ACCESS
-- EXCLUSIVE lock window to a small table group; apply in a low-traffic window.
ALTER TABLE agent_versions
    DROP CONSTRAINT IF EXISTS agent_versions_agent_id_fkey;
ALTER TABLE credentials
    DROP CONSTRAINT IF EXISTS credentials_vault_id_fkey;
ALTER TABLE environment_keys
    DROP CONSTRAINT IF EXISTS environment_keys_environment_id_fkey;
ALTER TABLE environment_work
    DROP CONSTRAINT IF EXISTS environment_work_environment_id_fkey;
ALTER TABLE environment_work
    DROP CONSTRAINT IF EXISTS environment_work_data_id_fkey;
ALTER TABLE environment_work_workers
    DROP CONSTRAINT IF EXISTS environment_work_workers_environment_id_fkey;
