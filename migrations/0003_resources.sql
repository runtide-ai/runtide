-- SPDX-License-Identifier: Apache-2.0

CREATE TABLE workspaces (
    id text PRIMARY KEY,
    name text NOT NULL UNIQUE,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE api_keys (
    id text PRIMARY KEY,
    workspace_id text NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    principal_id text,
    key_prefix text NOT NULL,
    key_hash bytea NOT NULL UNIQUE,
    scopes text[] NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    revoked_at timestamptz
);
CREATE INDEX api_keys_workspace_idx ON api_keys (workspace_id, revoked_at);

CREATE TABLE audit_log (
    id bigserial PRIMARY KEY,
    workspace_id text NOT NULL,
    actor text NOT NULL,
    action text NOT NULL,
    resource_type text,
    resource_id text,
    outcome text NOT NULL,
    request_id text,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX audit_log_workspace_idx ON audit_log (workspace_id, created_at DESC);

CREATE TABLE agents (
    id text PRIMARY KEY,
    workspace_id text NOT NULL,
    name text NOT NULL,
    latest_version integer NOT NULL,
    archived_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX agents_workspace_idx ON agents (workspace_id, created_at, id);

CREATE TABLE agent_versions (
    agent_id text NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    version integer NOT NULL,
    workspace_id text NOT NULL,
    config jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (agent_id, version)
);

CREATE TABLE environments (
    id text PRIMARY KEY,
    workspace_id text NOT NULL,
    name text NOT NULL,
    description text NOT NULL DEFAULT '',
    config jsonb NOT NULL,
    metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
    scope text NOT NULL DEFAULT 'organization',
    archived_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX environments_workspace_idx ON environments (workspace_id, created_at, id);

CREATE TABLE files (
    id text PRIMARY KEY,
    workspace_id text NOT NULL,
    filename text NOT NULL,
    mime_type text NOT NULL,
    size_bytes bigint NOT NULL,
    sha256 text NOT NULL,
    blob_key text NOT NULL,
    downloadable boolean NOT NULL DEFAULT true,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX files_workspace_idx ON files (workspace_id, id);

CREATE TABLE memory_stores (
    id text PRIMARY KEY,
    workspace_id text NOT NULL,
    name text NOT NULL,
    description text NOT NULL DEFAULT '',
    metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
    archived_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX memory_stores_workspace_idx ON memory_stores (workspace_id, created_at, id);

CREATE TABLE memories (
    id text PRIMARY KEY,
    workspace_id text NOT NULL,
    memory_store_id text NOT NULL REFERENCES memory_stores(id) ON DELETE CASCADE,
    path text NOT NULL,
    content text NOT NULL,
    content_sha256 text NOT NULL,
    content_size_bytes integer NOT NULL,
    version integer NOT NULL DEFAULT 1,
    memory_version_id text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (memory_store_id, path)
);
CREATE INDEX memories_store_idx ON memories (memory_store_id, path);

CREATE TABLE memory_versions (
    id text PRIMARY KEY,
    workspace_id text NOT NULL,
    memory_store_id text NOT NULL,
    memory_id text NOT NULL,
    version integer NOT NULL,
    path text NOT NULL,
    operation text NOT NULL,
    content text,
    content_size_bytes integer,
    content_sha256 text,
    created_at timestamptz NOT NULL DEFAULT now(),
    redacted_at timestamptz
);
CREATE INDEX memory_versions_store_idx ON memory_versions (memory_store_id, created_at DESC, id DESC);
CREATE INDEX memory_versions_memory_idx ON memory_versions (memory_id, version DESC);

CREATE TABLE skills (
    id text PRIMARY KEY,
    workspace_id text NOT NULL,
    display_title text,
    source text NOT NULL,
    latest_version text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX skills_workspace_idx ON skills (workspace_id, created_at, id);

CREATE TABLE skill_versions (
    id text PRIMARY KEY,
    workspace_id text NOT NULL,
    skill_id text NOT NULL REFERENCES skills(id) ON DELETE CASCADE,
    version text NOT NULL,
    name text NOT NULL,
    description text NOT NULL DEFAULT '',
    directory text NOT NULL,
    bundle_key text NOT NULL,
    size_bytes bigint NOT NULL,
    content_sha256 text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (skill_id, version)
);

CREATE TABLE vaults (
    id text PRIMARY KEY,
    workspace_id text NOT NULL,
    display_name text NOT NULL,
    metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
    archived_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX vaults_workspace_idx ON vaults (workspace_id, created_at, id);

CREATE TABLE credentials (
    id text PRIMARY KEY,
    workspace_id text NOT NULL,
    vault_id text NOT NULL REFERENCES vaults(id) ON DELETE CASCADE,
    display_name text,
    metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
    auth_type text NOT NULL,
    auth_public jsonb NOT NULL,
    secret_nonce bytea NOT NULL,
    secret_ciphertext bytea NOT NULL,
    archived_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX credentials_vault_idx ON credentials (vault_id, created_at, id);

CREATE TABLE workspace_data_keys (
    workspace_id text PRIMARY KEY REFERENCES workspaces(id) ON DELETE CASCADE,
    wrapped_dek bytea NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
