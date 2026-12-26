-- SPDX-License-Identifier: Apache-2.0

-- Runtime authorization core storage (ADR 0064, ADR 0065, ADR 0066).
--
-- Expand-only: adds nullable ownership/creator attribution columns to privacy
-- and configuration resources, the workspace-owned `resource_grants` table,
-- the deployment-global isolation profile marker, and nullable structured
-- authorization columns on `audit_log`. Existing rows keep NULL attribution
-- and are never backfilled.

-- 1. Privacy resource attribution (owner pair + creator).
ALTER TABLE sessions
    ADD COLUMN owner_subject_type text,
    ADD COLUMN owner_subject_id text,
    ADD COLUMN created_by_principal_id text,
    ADD CONSTRAINT sessions_owner_pair_chk
        CHECK ((owner_subject_type IS NULL) = (owner_subject_id IS NULL)),
    ADD CONSTRAINT sessions_owner_type_chk
        CHECK (owner_subject_type IS NULL OR owner_subject_type IN ('principal'));
CREATE INDEX sessions_owner_list_idx ON sessions
    (workspace_id, owner_subject_type, owner_subject_id, created_at DESC, id DESC)
    WHERE owner_subject_type IS NOT NULL;

ALTER TABLE files
    ADD COLUMN owner_subject_type text,
    ADD COLUMN owner_subject_id text,
    ADD COLUMN created_by_principal_id text,
    ADD CONSTRAINT files_owner_pair_chk
        CHECK ((owner_subject_type IS NULL) = (owner_subject_id IS NULL)),
    ADD CONSTRAINT files_owner_type_chk
        CHECK (owner_subject_type IS NULL OR owner_subject_type IN ('principal'));
CREATE INDEX files_owner_list_idx ON files
    (workspace_id, owner_subject_type, owner_subject_id, created_at DESC, id DESC)
    WHERE owner_subject_type IS NOT NULL;

ALTER TABLE memory_stores
    ADD COLUMN owner_subject_type text,
    ADD COLUMN owner_subject_id text,
    ADD COLUMN created_by_principal_id text,
    ADD CONSTRAINT memory_stores_owner_pair_chk
        CHECK ((owner_subject_type IS NULL) = (owner_subject_id IS NULL)),
    ADD CONSTRAINT memory_stores_owner_type_chk
        CHECK (owner_subject_type IS NULL OR owner_subject_type IN ('principal'));
CREATE INDEX memory_stores_owner_list_idx ON memory_stores
    (workspace_id, owner_subject_type, owner_subject_id, created_at DESC, id DESC)
    WHERE owner_subject_type IS NOT NULL;

ALTER TABLE dreams
    ADD COLUMN owner_subject_type text,
    ADD COLUMN owner_subject_id text,
    ADD COLUMN created_by_principal_id text,
    ADD CONSTRAINT dreams_owner_pair_chk
        CHECK ((owner_subject_type IS NULL) = (owner_subject_id IS NULL)),
    ADD CONSTRAINT dreams_owner_type_chk
        CHECK (owner_subject_type IS NULL OR owner_subject_type IN ('principal'));
CREATE INDEX dreams_owner_list_idx ON dreams
    (workspace_id, owner_subject_type, owner_subject_id, created_at DESC, id DESC)
    WHERE owner_subject_type IS NOT NULL;

ALTER TABLE deployments
    ADD COLUMN owner_subject_type text,
    ADD COLUMN owner_subject_id text,
    ADD COLUMN created_by_principal_id text,
    ADD CONSTRAINT deployments_owner_pair_chk
        CHECK ((owner_subject_type IS NULL) = (owner_subject_id IS NULL)),
    ADD CONSTRAINT deployments_owner_type_chk
        CHECK (owner_subject_type IS NULL OR owner_subject_type IN ('principal'));
CREATE INDEX deployments_owner_list_idx ON deployments
    (workspace_id, owner_subject_type, owner_subject_id, created_at DESC, id DESC)
    WHERE owner_subject_type IS NOT NULL;

-- 2. Attribution-only configuration resources.
ALTER TABLE agents
    ADD COLUMN created_by_principal_id text;
ALTER TABLE environments
    ADD COLUMN created_by_principal_id text;
ALTER TABLE skills
    ADD COLUMN created_by_principal_id text;
ALTER TABLE vaults
    ADD COLUMN created_by_principal_id text;
ALTER TABLE tunnels
    ADD COLUMN created_by_principal_id text;
ALTER TABLE user_profiles
    ADD COLUMN created_by_principal_id text;

-- 3. Workspace-owned resource grants under forced workspace RLS.
CREATE TABLE resource_grants (
    id                      text PRIMARY KEY,
    workspace_id            text NOT NULL REFERENCES workspaces (id) ON DELETE CASCADE,
    resource_type           text NOT NULL CHECK (resource_type IN
                              ('session','file','memory_store','dream','deployment')),
    resource_id             text NOT NULL,
    grantee_type            text NOT NULL CHECK (grantee_type IN
                              ('principal','workspace_members')),
    grantee_id              text NOT NULL,
    role_ref                text NOT NULL,
    created_by_principal_id text NOT NULL,
    created_at              timestamptz NOT NULL DEFAULT now(),
    expires_at              timestamptz,
    revoked_at              timestamptz,
    revoked_by_principal_id text,
    CONSTRAINT resource_grants_ws_members_role_chk
        CHECK (grantee_type <> 'workspace_members'
               OR role_ref IN ('builtin:viewer','builtin:operator'))
);

CREATE UNIQUE INDEX resource_grants_active_uniq ON resource_grants
    (workspace_id, resource_type, resource_id, grantee_type, grantee_id)
    WHERE revoked_at IS NULL;

CREATE INDEX resource_grants_lookup_idx ON resource_grants
    (workspace_id, resource_type, resource_id, grantee_type, grantee_id)
    WHERE revoked_at IS NULL;

CREATE INDEX resource_grants_grantee_idx ON resource_grants
    (workspace_id, grantee_type, grantee_id)
    WHERE revoked_at IS NULL;

ALTER TABLE resource_grants ENABLE ROW LEVEL SECURITY;
ALTER TABLE resource_grants FORCE ROW LEVEL SECURITY;
CREATE POLICY resource_grants_workspace_isolation
    ON resource_grants
    USING (workspace_id = current_setting('app.workspace_id', true))
    WITH CHECK (workspace_id = current_setting('app.workspace_id', true));

-- 4. Deployment-global isolation profile marker (no workspace scope, no RLS).
CREATE TABLE deployment_isolation_profile (
    id               smallint PRIMARY KEY CHECK (id = 1),
    profile          text NOT NULL CHECK (profile IN
                       ('workspace_shared','owner_scoped','owner_scoped_strict')),
    previous_profile text CHECK (previous_profile IS NULL OR previous_profile IN
                       ('workspace_shared','owner_scoped','owner_scoped_strict')),
    recorded_at      timestamptz NOT NULL DEFAULT now(),
    relaxed_at       timestamptz
);

-- 5. Structured authorization columns on the existing workspace-scoped audit log.
ALTER TABLE audit_log
    ADD COLUMN principal_id       text,
    ADD COLUMN user_id            text,
    ADD COLUMN subject_type       text,
    ADD COLUMN subject_id         text,
    ADD COLUMN execution_identity text,
    ADD COLUMN reason             text,
    ADD COLUMN isolation_action   text;

-- 6. Table privileges: PUBLIC has none; runtime roles get only the DML they need.
-- Runtime roles never receive table ownership or DDL privileges, and the marker
-- table never grants DELETE.
REVOKE ALL ON TABLE resource_grants FROM PUBLIC;
REVOKE ALL ON TABLE deployment_isolation_profile FROM PUBLIC;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'runtide_app') THEN
        REVOKE ALL ON TABLE resource_grants FROM runtide_app;
        GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE resource_grants TO runtide_app;
        REVOKE ALL ON TABLE deployment_isolation_profile FROM runtide_app;
        GRANT SELECT, INSERT, UPDATE ON TABLE deployment_isolation_profile TO runtide_app;
    END IF;

    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'runtide_bg') THEN
        REVOKE ALL ON TABLE resource_grants FROM runtide_bg;
        GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE resource_grants TO runtide_bg;
        REVOKE ALL ON TABLE deployment_isolation_profile FROM runtide_bg;
        GRANT SELECT, INSERT, UPDATE ON TABLE deployment_isolation_profile TO runtide_bg;
    END IF;
END
$$;
