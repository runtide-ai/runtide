-- SPDX-License-Identifier: Apache-2.0

-- Tenancy foundation: organizations, principals and RBAC, workspace
-- placement/retention fields, versioned key and field encryption metadata,
-- session event metadata, transactional event outbox, and deletion
-- tombstones.
--
-- This migration is expand-safe: new columns carry defaults, existing
-- workspaces and API keys are backfilled, and RLS enforcement is left to a
-- later migration.

CREATE TABLE organizations (
    id text PRIMARY KEY,
    name text NOT NULL UNIQUE,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

INSERT INTO organizations (id, name)
VALUES ('org_default', 'Default Organization')
ON CONFLICT (id) DO NOTHING;

ALTER TABLE workspaces
    ADD COLUMN organization_id text NOT NULL DEFAULT 'org_default'
        REFERENCES organizations (id),
    ADD COLUMN home_region text NOT NULL DEFAULT 'local',
    ADD COLUMN storage_region text NOT NULL DEFAULT 'local',
    ADD COLUMN storage_mode text NOT NULL DEFAULT 'shared',
    ADD COLUMN retention_overrides jsonb NOT NULL DEFAULT '{}'::jsonb;

CREATE TABLE principals (
    id text PRIMARY KEY,
    organization_id text NOT NULL DEFAULT 'org_default' REFERENCES organizations (id),
    workspace_id text REFERENCES workspaces (id) ON DELETE CASCADE,
    kind text NOT NULL CHECK (kind IN ('user', 'service_account', 'system')),
    display_name text NOT NULL,
    identity_provider text,
    external_subject text,
    disabled_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX principals_workspace_idx ON principals (workspace_id);
CREATE UNIQUE INDEX principals_idp_subject_uidx
    ON principals (identity_provider, external_subject)
    WHERE identity_provider IS NOT NULL AND external_subject IS NOT NULL;

CREATE TABLE principal_roles (
    principal_id text NOT NULL REFERENCES principals (id) ON DELETE CASCADE,
    workspace_id text NOT NULL REFERENCES workspaces (id) ON DELETE CASCADE,
    role text NOT NULL CHECK (role IN ('owner', 'admin', 'developer', 'viewer')),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (principal_id, workspace_id, role)
);
CREATE INDEX principal_roles_workspace_idx ON principal_roles (workspace_id, role);

INSERT INTO principals (id, organization_id, workspace_id, kind, display_name)
SELECT 'prin_' || md5('workspace:' || w.id),
       w.organization_id,
       w.id,
       'service_account',
       'Workspace service principal'
FROM workspaces w
ON CONFLICT (id) DO NOTHING;

UPDATE api_keys
SET principal_id = 'prin_' || md5('workspace:' || workspace_id)
WHERE principal_id IS NULL;

INSERT INTO principal_roles (principal_id, workspace_id, role)
SELECT 'prin_' || md5('workspace:' || w.id), w.id, 'owner'
FROM workspaces w
ON CONFLICT (principal_id, workspace_id, role) DO NOTHING;

ALTER TABLE workspace_data_keys
    ADD COLUMN encryption_version smallint NOT NULL DEFAULT 1,
    ADD COLUMN kek_id text NOT NULL DEFAULT 'local',
    ADD COLUMN kek_version text NOT NULL DEFAULT 'v1',
    ADD COLUMN dek_version integer NOT NULL DEFAULT 1,
    ADD COLUMN status text NOT NULL DEFAULT 'active',
    ADD COLUMN updated_at timestamptz NOT NULL DEFAULT now();

ALTER TABLE credentials
    ADD COLUMN secret_encryption_version smallint NOT NULL DEFAULT 1;

ALTER TABLE session_resources
    ADD COLUMN token_encryption_version smallint NOT NULL DEFAULT 1;

ALTER TABLE session_events
    ADD COLUMN schema_version smallint NOT NULL DEFAULT 1,
    ADD COLUMN provider_event_id text;

CREATE TABLE event_outbox (
    id bigserial PRIMARY KEY,
    workspace_id text NOT NULL REFERENCES workspaces (id) ON DELETE CASCADE,
    session_id text NOT NULL,
    event_id text NOT NULL,
    event_seq bigint NOT NULL,
    event_type text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    available_at timestamptz NOT NULL DEFAULT now(),
    attempts integer NOT NULL DEFAULT 0,
    claimed_by text,
    claimed_at timestamptz,
    processed_at timestamptz,
    last_error text
);
CREATE INDEX event_outbox_pending_idx
    ON event_outbox (available_at, id)
    WHERE processed_at IS NULL;
CREATE INDEX event_outbox_workspace_idx
    ON event_outbox (workspace_id, created_at DESC, id DESC);

CREATE TABLE deletion_tombstones (
    id bigserial PRIMARY KEY,
    workspace_id text NOT NULL REFERENCES workspaces (id) ON DELETE CASCADE,
    resource_type text NOT NULL,
    resource_id text NOT NULL,
    status text NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'in_progress', 'completed', 'failed')),
    attempts integer NOT NULL DEFAULT 0,
    requested_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    last_error text,
    UNIQUE (resource_type, resource_id)
);
CREATE INDEX deletion_tombstones_pending_idx
    ON deletion_tombstones (status, requested_at, id);
