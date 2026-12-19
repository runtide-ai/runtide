-- SPDX-License-Identifier: Apache-2.0

-- Deployments and deployment runs.
--
-- Deployments bind an agent version, environment, vaults, resources, initial
-- events, and an optional cron schedule. Deployment runs are append-only
-- records of a single execution that succeeded (session_id) or failed (error);
-- pending rows are admitted atomically before session creation and finalized
-- in place. Resource GitHub tokens live in a separate encrypted table and are
-- never returned through the deployment wire API.

CREATE TABLE deployments (
    id text PRIMARY KEY,
    workspace_id text NOT NULL REFERENCES workspaces (id) ON DELETE CASCADE,
    name text NOT NULL,
    description text,
    agent_id text NOT NULL,
    agent_version integer NOT NULL CHECK (agent_version >= 1),
    environment_id text NOT NULL,
    vault_ids text[] NOT NULL DEFAULT '{}',
    initial_events jsonb NOT NULL,
    resources jsonb NOT NULL DEFAULT '[]'::jsonb,
    metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
    schedule_expression text,
    schedule_timezone text,
    schedule_last_run_at timestamptz,
    schedule_anchor_at timestamptz,
    status text NOT NULL DEFAULT 'active',
    paused_reason jsonb,
    revision bigint NOT NULL DEFAULT 1 CHECK (revision >= 1),
    archived_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT deployments_workspace_id_id_key UNIQUE (workspace_id, id),
    CONSTRAINT deployments_status_check CHECK (status IN ('active', 'paused')),
    CONSTRAINT deployments_schedule_pair_check
        CHECK ((schedule_expression IS NULL) = (schedule_timezone IS NULL)),
    CONSTRAINT deployments_paused_reason_check
        CHECK ((status = 'paused') = (paused_reason IS NOT NULL)),
    CONSTRAINT deployments_archived_state_check
        CHECK (archived_at IS NULL OR (status = 'active' AND paused_reason IS NULL))
);
CREATE INDEX deployments_workspace_list_idx
    ON deployments (workspace_id, created_at DESC, id DESC);
CREATE INDEX deployments_workspace_agent_idx
    ON deployments (workspace_id, agent_id, created_at DESC, id DESC);
CREATE INDEX deployments_workspace_active_schedule_idx
    ON deployments (workspace_id)
    WHERE status = 'active' AND archived_at IS NULL AND schedule_expression IS NOT NULL;

CREATE TABLE deployment_resource_secrets (
    workspace_id text NOT NULL REFERENCES workspaces (id) ON DELETE CASCADE,
    deployment_id text NOT NULL,
    resource_index integer NOT NULL CHECK (resource_index >= 0),
    token_nonce bytea NOT NULL,
    token_ciphertext bytea NOT NULL,
    token_encryption_version smallint NOT NULL DEFAULT 1,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace_id, deployment_id, resource_index),
    CONSTRAINT deployment_resource_secrets_deployment_fk
        FOREIGN KEY (workspace_id, deployment_id)
        REFERENCES deployments (workspace_id, id)
        ON DELETE CASCADE
);

CREATE TABLE deployment_runs (
    id text PRIMARY KEY,
    workspace_id text NOT NULL REFERENCES workspaces (id) ON DELETE CASCADE,
    deployment_id text NOT NULL,
    agent_id text NOT NULL,
    agent_version integer NOT NULL CHECK (agent_version >= 1),
    trigger_type text NOT NULL,
    scheduled_at timestamptz,
    session_id text,
    error jsonb,
    revision bigint NOT NULL DEFAULT 1 CHECK (revision >= 1),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT deployment_runs_workspace_id_id_key UNIQUE (workspace_id, id),
    CONSTRAINT deployment_runs_deployment_fk
        FOREIGN KEY (workspace_id, deployment_id)
        REFERENCES deployments (workspace_id, id)
        ON DELETE CASCADE,
    CONSTRAINT deployment_runs_trigger_type_check
        CHECK (trigger_type IN ('manual', 'schedule')),
    CONSTRAINT deployment_runs_terminal_check
        CHECK (session_id IS NULL OR error IS NULL),
    CONSTRAINT deployment_runs_scheduled_at_check
        CHECK (
            (trigger_type = 'manual' AND scheduled_at IS NULL)
            OR (trigger_type = 'schedule' AND scheduled_at IS NOT NULL)
        )
);
CREATE INDEX deployment_runs_workspace_list_idx
    ON deployment_runs (workspace_id, created_at DESC, id DESC);
CREATE INDEX deployment_runs_workspace_deployment_idx
    ON deployment_runs (workspace_id, deployment_id, created_at DESC, id DESC);
CREATE INDEX deployment_runs_workspace_session_idx
    ON deployment_runs (workspace_id, session_id)
    WHERE session_id IS NOT NULL;
CREATE UNIQUE INDEX deployment_runs_schedule_dedupe_idx
    ON deployment_runs (workspace_id, deployment_id, scheduled_at)
    WHERE trigger_type = 'schedule' AND scheduled_at IS NOT NULL;

ALTER TABLE sessions ADD COLUMN deployment_id text;
ALTER TABLE sessions
    ADD CONSTRAINT sessions_workspace_deployment_fk
    FOREIGN KEY (workspace_id, deployment_id)
    REFERENCES deployments (workspace_id, id)
    ON DELETE SET NULL (deployment_id);
CREATE INDEX sessions_workspace_deployment_idx
    ON sessions (workspace_id, deployment_id, created_at DESC, id DESC)
    WHERE deployment_id IS NOT NULL;

ALTER TABLE deployments ENABLE ROW LEVEL SECURITY;
ALTER TABLE deployments FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS deployments_workspace_isolation ON deployments;
CREATE POLICY deployments_workspace_isolation ON deployments
    USING (workspace_id = current_setting('app.workspace_id', true))
    WITH CHECK (workspace_id = current_setting('app.workspace_id', true));

ALTER TABLE deployment_resource_secrets ENABLE ROW LEVEL SECURITY;
ALTER TABLE deployment_resource_secrets FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS deployment_resource_secrets_workspace_isolation
    ON deployment_resource_secrets;
CREATE POLICY deployment_resource_secrets_workspace_isolation
    ON deployment_resource_secrets
    USING (workspace_id = current_setting('app.workspace_id', true))
    WITH CHECK (workspace_id = current_setting('app.workspace_id', true));

ALTER TABLE deployment_runs ENABLE ROW LEVEL SECURITY;
ALTER TABLE deployment_runs FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS deployment_runs_workspace_isolation ON deployment_runs;
CREATE POLICY deployment_runs_workspace_isolation ON deployment_runs
    USING (workspace_id = current_setting('app.workspace_id', true))
    WITH CHECK (workspace_id = current_setting('app.workspace_id', true));
