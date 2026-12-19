-- SPDX-License-Identifier: Apache-2.0

-- Multi-version workspace DEK history and per-row DEK version tracking
-- (ADR 0033). Preserves workspace_data_keys as the active workspace key
-- pointer while keeping prior DEK versions available for decrypt_only reads
-- until explicitly retired after bounded batch re-encryption completes.

CREATE TABLE workspace_data_key_versions (
    workspace_id text NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    dek_version integer NOT NULL CHECK (dek_version >= 1),
    wrapped_dek bytea NOT NULL,
    encryption_version smallint NOT NULL DEFAULT 1,
    kek_id text NOT NULL DEFAULT 'local',
    kek_version text NOT NULL DEFAULT 'v1',
    status text NOT NULL DEFAULT 'active'
        CHECK (status IN ('active', 'decrypt_only', 'retired')),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    retired_at timestamptz,
    PRIMARY KEY (workspace_id, dek_version)
);

CREATE INDEX workspace_data_key_versions_status_idx
    ON workspace_data_key_versions (workspace_id, status, dek_version DESC);

INSERT INTO workspace_data_key_versions (
    workspace_id,
    dek_version,
    wrapped_dek,
    encryption_version,
    kek_id,
    kek_version,
    status,
    created_at,
    updated_at
)
SELECT
    workspace_id,
    dek_version,
    wrapped_dek,
    encryption_version,
    kek_id,
    kek_version,
    CASE
        WHEN status IN ('active', 'decrypt_only', 'retired') THEN status
        ELSE 'active'
    END,
    created_at,
    updated_at
FROM workspace_data_keys
ON CONFLICT (workspace_id, dek_version) DO NOTHING;

ALTER TABLE workspace_data_key_versions ENABLE ROW LEVEL SECURITY;
ALTER TABLE workspace_data_key_versions FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS workspace_data_key_versions_workspace_isolation
    ON workspace_data_key_versions;
CREATE POLICY workspace_data_key_versions_workspace_isolation
    ON workspace_data_key_versions
    USING (workspace_id = current_setting('app.workspace_id', true))
    WITH CHECK (workspace_id = current_setting('app.workspace_id', true));

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'runtide_app') THEN
        GRANT SELECT, INSERT, UPDATE, DELETE
            ON TABLE workspace_data_key_versions
            TO runtide_app;
    END IF;
END
$$;

-- Record which DEK version sealed each encrypted row. Default 1 covers empty
-- or freshly created rows; existing rows are backfilled from their workspace's
-- active dek_version so pre-0022 rotated workspaces remain decryptable.
ALTER TABLE credentials
    ADD COLUMN secret_dek_version integer NOT NULL DEFAULT 1 CHECK (secret_dek_version >= 1);

ALTER TABLE session_resources
    ADD COLUMN token_dek_version integer NOT NULL DEFAULT 1 CHECK (token_dek_version >= 1);

ALTER TABLE deployment_resource_secrets
    ADD COLUMN token_dek_version integer NOT NULL DEFAULT 1 CHECK (token_dek_version >= 1);

ALTER TABLE tunnels
    ADD COLUMN token_dek_version integer NOT NULL DEFAULT 1 CHECK (token_dek_version >= 1);

UPDATE credentials c
SET secret_dek_version = w.dek_version
FROM workspace_data_keys w
WHERE w.workspace_id = c.workspace_id
  AND w.dek_version <> 1;

UPDATE session_resources sr
SET token_dek_version = w.dek_version
FROM workspace_data_keys w
WHERE w.workspace_id = sr.workspace_id
  AND sr.token_nonce IS NOT NULL
  AND sr.token_ciphertext IS NOT NULL
  AND w.dek_version <> 1;

UPDATE deployment_resource_secrets ds
SET token_dek_version = w.dek_version
FROM workspace_data_keys w
WHERE w.workspace_id = ds.workspace_id
  AND w.dek_version <> 1;

UPDATE tunnels t
SET token_dek_version = w.dek_version
FROM workspace_data_keys w
WHERE w.workspace_id = t.workspace_id
  AND w.dek_version <> 1;

CREATE INDEX credentials_workspace_dek_version_idx
    ON credentials (workspace_id, secret_dek_version, id);

CREATE INDEX session_resources_workspace_dek_version_idx
    ON session_resources (workspace_id, token_dek_version, id)
    WHERE token_nonce IS NOT NULL AND token_ciphertext IS NOT NULL;

CREATE INDEX deployment_resource_secrets_workspace_dek_version_idx
    ON deployment_resource_secrets (workspace_id, token_dek_version, deployment_id, resource_index);

CREATE INDEX tunnels_workspace_dek_version_idx
    ON tunnels (workspace_id, token_dek_version, id);
