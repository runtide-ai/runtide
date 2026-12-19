-- SPDX-License-Identifier: Apache-2.0

-- Workspace referential integrity.
--
-- Foreign keys added here are marked NOT VALID so deployments that already
-- contain legacy rows (for example rows left behind by parent deletions before
-- this migration) can still migrate. PostgreSQL enforces a NOT VALID foreign
-- key for every new insert and update; only the historical rows are skipped.
--
-- Parent tables get a UNIQUE (workspace_id, id) key so child tables can use
-- composite (workspace_id, parent_id) foreign keys that reject cross-workspace
-- references.

-- Parent keys for composite tenant foreign keys.
ALTER TABLE agents
    ADD CONSTRAINT agents_workspace_id_id_key UNIQUE (workspace_id, id);
ALTER TABLE environments
    ADD CONSTRAINT environments_workspace_id_id_key UNIQUE (workspace_id, id);
ALTER TABLE files
    ADD CONSTRAINT files_workspace_id_id_key UNIQUE (workspace_id, id);
ALTER TABLE memory_stores
    ADD CONSTRAINT memory_stores_workspace_id_id_key UNIQUE (workspace_id, id);
ALTER TABLE skills
    ADD CONSTRAINT skills_workspace_id_id_key UNIQUE (workspace_id, id);
ALTER TABLE vaults
    ADD CONSTRAINT vaults_workspace_id_id_key UNIQUE (workspace_id, id);
ALTER TABLE sessions
    ADD CONSTRAINT sessions_workspace_id_id_key UNIQUE (workspace_id, id);
ALTER TABLE session_threads
    ADD CONSTRAINT session_threads_workspace_id_id_key UNIQUE (workspace_id, id);
ALTER TABLE harness_runs
    ADD CONSTRAINT harness_runs_workspace_id_id_key UNIQUE (workspace_id, id);
ALTER TABLE environment_work
    ADD CONSTRAINT environment_work_workspace_id_id_key UNIQUE (workspace_id, id);

-- workspace_id -> workspaces(id) ON DELETE CASCADE for workspace-owned tables
-- that did not already have it. api_keys, workspace_data_keys,
-- environment_work, session_tokens, environment_keys, and
-- environment_work_workers already carry this foreign key.
ALTER TABLE idempotency_keys
    ADD CONSTRAINT idempotency_keys_workspace_fk
    FOREIGN KEY (workspace_id) REFERENCES workspaces (id)
    ON DELETE CASCADE NOT VALID;
ALTER TABLE audit_log
    ADD CONSTRAINT audit_log_workspace_fk
    FOREIGN KEY (workspace_id) REFERENCES workspaces (id)
    ON DELETE CASCADE NOT VALID;
ALTER TABLE agents
    ADD CONSTRAINT agents_workspace_fk
    FOREIGN KEY (workspace_id) REFERENCES workspaces (id)
    ON DELETE CASCADE NOT VALID;
ALTER TABLE agent_versions
    ADD CONSTRAINT agent_versions_workspace_fk
    FOREIGN KEY (workspace_id) REFERENCES workspaces (id)
    ON DELETE CASCADE NOT VALID;
ALTER TABLE environments
    ADD CONSTRAINT environments_workspace_fk
    FOREIGN KEY (workspace_id) REFERENCES workspaces (id)
    ON DELETE CASCADE NOT VALID;
ALTER TABLE files
    ADD CONSTRAINT files_workspace_fk
    FOREIGN KEY (workspace_id) REFERENCES workspaces (id)
    ON DELETE CASCADE NOT VALID;
ALTER TABLE memory_stores
    ADD CONSTRAINT memory_stores_workspace_fk
    FOREIGN KEY (workspace_id) REFERENCES workspaces (id)
    ON DELETE CASCADE NOT VALID;
ALTER TABLE memories
    ADD CONSTRAINT memories_workspace_fk
    FOREIGN KEY (workspace_id) REFERENCES workspaces (id)
    ON DELETE CASCADE NOT VALID;
ALTER TABLE memory_versions
    ADD CONSTRAINT memory_versions_workspace_fk
    FOREIGN KEY (workspace_id) REFERENCES workspaces (id)
    ON DELETE CASCADE NOT VALID;
ALTER TABLE skills
    ADD CONSTRAINT skills_workspace_fk
    FOREIGN KEY (workspace_id) REFERENCES workspaces (id)
    ON DELETE CASCADE NOT VALID;
ALTER TABLE skill_versions
    ADD CONSTRAINT skill_versions_workspace_fk
    FOREIGN KEY (workspace_id) REFERENCES workspaces (id)
    ON DELETE CASCADE NOT VALID;
ALTER TABLE vaults
    ADD CONSTRAINT vaults_workspace_fk
    FOREIGN KEY (workspace_id) REFERENCES workspaces (id)
    ON DELETE CASCADE NOT VALID;
ALTER TABLE credentials
    ADD CONSTRAINT credentials_workspace_fk
    FOREIGN KEY (workspace_id) REFERENCES workspaces (id)
    ON DELETE CASCADE NOT VALID;
ALTER TABLE sessions
    ADD CONSTRAINT sessions_workspace_fk
    FOREIGN KEY (workspace_id) REFERENCES workspaces (id)
    ON DELETE CASCADE NOT VALID;
ALTER TABLE session_threads
    ADD CONSTRAINT session_threads_workspace_fk
    FOREIGN KEY (workspace_id) REFERENCES workspaces (id)
    ON DELETE CASCADE NOT VALID;
ALTER TABLE session_events
    ADD CONSTRAINT session_events_workspace_fk
    FOREIGN KEY (workspace_id) REFERENCES workspaces (id)
    ON DELETE CASCADE NOT VALID;
ALTER TABLE session_resources
    ADD CONSTRAINT session_resources_workspace_fk
    FOREIGN KEY (workspace_id) REFERENCES workspaces (id)
    ON DELETE CASCADE NOT VALID;
ALTER TABLE harness_runs
    ADD CONSTRAINT harness_runs_workspace_fk
    FOREIGN KEY (workspace_id) REFERENCES workspaces (id)
    ON DELETE CASCADE NOT VALID;
ALTER TABLE harness_model_attempts
    ADD CONSTRAINT harness_model_attempts_workspace_fk
    FOREIGN KEY (workspace_id) REFERENCES workspaces (id)
    ON DELETE CASCADE NOT VALID;
ALTER TABLE harness_tool_calls
    ADD CONSTRAINT harness_tool_calls_workspace_fk
    FOREIGN KEY (workspace_id) REFERENCES workspaces (id)
    ON DELETE CASCADE NOT VALID;

-- Composite parent-child foreign keys prevent cross-workspace references.

ALTER TABLE agent_versions
    ADD CONSTRAINT agent_versions_workspace_agent_fk
    FOREIGN KEY (workspace_id, agent_id) REFERENCES agents (workspace_id, id)
    ON DELETE CASCADE NOT VALID;

ALTER TABLE memories
    ADD CONSTRAINT memories_workspace_store_fk
    FOREIGN KEY (workspace_id, memory_store_id)
    REFERENCES memory_stores (workspace_id, id)
    ON DELETE CASCADE NOT VALID;

ALTER TABLE memory_versions
    ADD CONSTRAINT memory_versions_workspace_store_fk
    FOREIGN KEY (workspace_id, memory_store_id)
    REFERENCES memory_stores (workspace_id, id)
    ON DELETE CASCADE NOT VALID;

ALTER TABLE skill_versions
    ADD CONSTRAINT skill_versions_workspace_skill_fk
    FOREIGN KEY (workspace_id, skill_id) REFERENCES skills (workspace_id, id)
    ON DELETE CASCADE NOT VALID;

ALTER TABLE credentials
    ADD CONSTRAINT credentials_workspace_vault_fk
    FOREIGN KEY (workspace_id, vault_id) REFERENCES vaults (workspace_id, id)
    ON DELETE CASCADE NOT VALID;

-- Sessions reference an environment and an agent from the same workspace.
-- Deletion of a referenced agent or environment is rejected rather than
-- cascading session history.
ALTER TABLE sessions
    ADD CONSTRAINT sessions_workspace_environment_fk
    FOREIGN KEY (workspace_id, environment_id)
    REFERENCES environments (workspace_id, id)
    NOT VALID;
ALTER TABLE sessions
    ADD CONSTRAINT sessions_workspace_agent_fk
    FOREIGN KEY (workspace_id, agent_id) REFERENCES agents (workspace_id, id)
    NOT VALID;

ALTER TABLE session_threads
    ADD CONSTRAINT session_threads_workspace_session_fk
    FOREIGN KEY (workspace_id, session_id) REFERENCES sessions (workspace_id, id)
    ON DELETE CASCADE NOT VALID;
ALTER TABLE session_threads
    ADD CONSTRAINT session_threads_workspace_parent_fk
    FOREIGN KEY (workspace_id, parent_thread_id)
    REFERENCES session_threads (workspace_id, id)
    ON DELETE CASCADE NOT VALID;

ALTER TABLE session_events
    ADD CONSTRAINT session_events_workspace_session_fk
    FOREIGN KEY (workspace_id, session_id) REFERENCES sessions (workspace_id, id)
    ON DELETE CASCADE NOT VALID;

ALTER TABLE session_resources
    ADD CONSTRAINT session_resources_workspace_session_fk
    FOREIGN KEY (workspace_id, session_id) REFERENCES sessions (workspace_id, id)
    ON DELETE CASCADE NOT VALID;
-- Deleting a mounted file or memory store clears only the resource's parent
-- reference; the resource row remains so hydration reports the missing mount.
ALTER TABLE session_resources
    ADD CONSTRAINT session_resources_workspace_file_fk
    FOREIGN KEY (workspace_id, file_id) REFERENCES files (workspace_id, id)
    ON DELETE SET NULL (file_id) NOT VALID;
ALTER TABLE session_resources
    ADD CONSTRAINT session_resources_workspace_memory_store_fk
    FOREIGN KEY (workspace_id, memory_store_id)
    REFERENCES memory_stores (workspace_id, id)
    ON DELETE SET NULL (memory_store_id) NOT VALID;

ALTER TABLE harness_runs
    ADD CONSTRAINT harness_runs_workspace_session_fk
    FOREIGN KEY (workspace_id, session_id) REFERENCES sessions (workspace_id, id)
    ON DELETE CASCADE NOT VALID;

ALTER TABLE harness_model_attempts
    ADD CONSTRAINT harness_model_attempts_workspace_session_fk
    FOREIGN KEY (workspace_id, session_id) REFERENCES sessions (workspace_id, id)
    ON DELETE CASCADE NOT VALID;
ALTER TABLE harness_model_attempts
    ADD CONSTRAINT harness_model_attempts_workspace_run_fk
    FOREIGN KEY (workspace_id, run_id) REFERENCES harness_runs (workspace_id, id)
    ON DELETE CASCADE NOT VALID;

ALTER TABLE harness_tool_calls
    ADD CONSTRAINT harness_tool_calls_workspace_session_fk
    FOREIGN KEY (workspace_id, session_id) REFERENCES sessions (workspace_id, id)
    ON DELETE CASCADE NOT VALID;
ALTER TABLE harness_tool_calls
    ADD CONSTRAINT harness_tool_calls_workspace_run_fk
    FOREIGN KEY (workspace_id, run_id) REFERENCES harness_runs (workspace_id, id)
    ON DELETE CASCADE NOT VALID;

ALTER TABLE environment_work
    ADD CONSTRAINT environment_work_workspace_environment_fk
    FOREIGN KEY (workspace_id, environment_id)
    REFERENCES environments (workspace_id, id)
    ON DELETE CASCADE NOT VALID;
ALTER TABLE environment_work
    ADD CONSTRAINT environment_work_workspace_session_fk
    FOREIGN KEY (workspace_id, data_id) REFERENCES sessions (workspace_id, id)
    ON DELETE CASCADE NOT VALID;

ALTER TABLE session_tokens
    ADD CONSTRAINT session_tokens_workspace_session_fk
    FOREIGN KEY (workspace_id, session_id) REFERENCES sessions (workspace_id, id)
    ON DELETE CASCADE NOT VALID;
ALTER TABLE session_tokens
    ADD CONSTRAINT session_tokens_workspace_work_fk
    FOREIGN KEY (workspace_id, work_id) REFERENCES environment_work (workspace_id, id)
    ON DELETE CASCADE NOT VALID;
ALTER TABLE environment_keys
    ADD CONSTRAINT environment_keys_workspace_environment_fk
    FOREIGN KEY (workspace_id, environment_id) REFERENCES environments (workspace_id, id)
    ON DELETE CASCADE NOT VALID;
ALTER TABLE environment_work_workers
    ADD CONSTRAINT environment_work_workers_workspace_environment_fk
    FOREIGN KEY (workspace_id, environment_id) REFERENCES environments (workspace_id, id)
    ON DELETE CASCADE NOT VALID;

-- The API, store, and worker configuration reject zero heartbeat TTLs; normalize
-- legacy zeros before restoring the strict positive bound superseded by 0009.
UPDATE environment_work SET heartbeat_ttl_seconds = 90 WHERE heartbeat_ttl_seconds <= 0;
ALTER TABLE environment_work
    DROP CONSTRAINT IF EXISTS environment_work_heartbeat_ttl_seconds_check;
ALTER TABLE environment_work
    ADD CONSTRAINT environment_work_heartbeat_ttl_seconds_check
    CHECK (heartbeat_ttl_seconds > 0);
