-- SPDX-License-Identifier: Apache-2.0

-- Extended resources: dreams, tunnels and tunnel certificates, user
-- profiles and enrollment URLs, plus audit-log detail storage used to record
-- tunnel token rotation reasons.
--
-- Every workspace-owned table carries workspace_id and forced row-level
-- security. Tunnel connector tokens are encrypted with the workspace DEK and
-- never stored in plaintext.

ALTER TABLE audit_log ADD COLUMN details jsonb;

CREATE TABLE user_profiles (
    id text PRIMARY KEY,
    workspace_id text NOT NULL REFERENCES workspaces (id) ON DELETE CASCADE,
    external_id text,
    name text,
    relationship text NOT NULL DEFAULT 'external',
    trust_grants jsonb NOT NULL DEFAULT '{}'::jsonb,
    metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT user_profiles_workspace_id_id_key UNIQUE (workspace_id, id),
    CONSTRAINT user_profiles_relationship_check
        CHECK (relationship IN ('external', 'resold', 'internal')),
    CONSTRAINT user_profiles_resold_name_check
        CHECK (relationship <> 'resold' OR name IS NOT NULL)
);
CREATE INDEX user_profiles_workspace_created_desc_idx
    ON user_profiles (workspace_id, created_at DESC, id DESC);
CREATE INDEX user_profiles_workspace_created_asc_idx
    ON user_profiles (workspace_id, created_at ASC, id ASC);

CREATE TABLE user_profile_enrollment_urls (
    id text PRIMARY KEY,
    workspace_id text NOT NULL REFERENCES workspaces (id) ON DELETE CASCADE,
    user_profile_id text NOT NULL,
    token_hash bytea NOT NULL UNIQUE,
    expires_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT user_profile_enrollment_urls_workspace_id_id_key UNIQUE (workspace_id, id),
    CONSTRAINT user_profile_enrollment_urls_profile_fk
        FOREIGN KEY (workspace_id, user_profile_id)
        REFERENCES user_profiles (workspace_id, id)
        ON DELETE CASCADE
);
CREATE INDEX user_profile_enrollment_urls_profile_idx
    ON user_profile_enrollment_urls (workspace_id, user_profile_id, created_at DESC);

CREATE TABLE tunnels (
    id text PRIMARY KEY,
    workspace_id text NOT NULL REFERENCES workspaces (id) ON DELETE CASCADE,
    domain text NOT NULL UNIQUE,
    display_name text,
    token_id text NOT NULL,
    token_nonce bytea NOT NULL,
    token_ciphertext bytea NOT NULL,
    token_encryption_version smallint NOT NULL DEFAULT 1,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    archived_at timestamptz,
    CONSTRAINT tunnels_workspace_id_id_key UNIQUE (workspace_id, id),
    CONSTRAINT tunnels_workspace_domain_key UNIQUE (workspace_id, domain),
    CONSTRAINT tunnels_domain_nonempty_check CHECK (domain <> ''),
    CONSTRAINT tunnels_display_name_check
        CHECK (display_name IS NULL OR char_length(display_name) BETWEEN 1 AND 255)
);
CREATE INDEX tunnels_workspace_created_desc_idx
    ON tunnels (workspace_id, created_at DESC, id DESC);

CREATE TABLE tunnel_certificates (
    id text PRIMARY KEY,
    workspace_id text NOT NULL REFERENCES workspaces (id) ON DELETE CASCADE,
    tunnel_id text NOT NULL,
    fingerprint text NOT NULL,
    certificate_pem text NOT NULL,
    expires_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    archived_at timestamptz,
    CONSTRAINT tunnel_certificates_workspace_id_id_key UNIQUE (workspace_id, id),
    CONSTRAINT tunnel_certificates_tunnel_fk
        FOREIGN KEY (workspace_id, tunnel_id)
        REFERENCES tunnels (workspace_id, id)
        ON DELETE CASCADE,
    CONSTRAINT tunnel_certificates_fingerprint_check
        CHECK (fingerprint ~ '^[0-9a-f]{64}$')
);
CREATE INDEX tunnel_certificates_tunnel_list_idx
    ON tunnel_certificates (workspace_id, tunnel_id, created_at DESC, id DESC);

CREATE TABLE dreams (
    id text PRIMARY KEY,
    workspace_id text NOT NULL REFERENCES workspaces (id) ON DELETE CASCADE,
    inputs jsonb NOT NULL,
    outputs jsonb NOT NULL DEFAULT '[]'::jsonb,
    status text NOT NULL DEFAULT 'pending',
    created_at timestamptz NOT NULL DEFAULT now(),
    ended_at timestamptz,
    archived_at timestamptz,
    error jsonb,
    model jsonb NOT NULL,
    instructions text,
    session_id text,
    usage jsonb NOT NULL DEFAULT
        '{"input_tokens":0,"output_tokens":0,"cache_read_input_tokens":0,"cache_creation_input_tokens":0}'::jsonb,
    CONSTRAINT dreams_workspace_id_id_key UNIQUE (workspace_id, id),
    CONSTRAINT dreams_status_check
        CHECK (status IN ('pending', 'running', 'completed', 'failed', 'canceled')),
    CONSTRAINT dreams_archived_status_check
        CHECK (archived_at IS NULL OR status IN ('completed', 'failed', 'canceled'))
);
CREATE INDEX dreams_workspace_created_desc_idx
    ON dreams (workspace_id, created_at DESC, id DESC);
CREATE INDEX dreams_workspace_status_idx
    ON dreams (workspace_id, status, created_at DESC, id DESC);

ALTER TABLE user_profiles ENABLE ROW LEVEL SECURITY;
ALTER TABLE user_profiles FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS user_profiles_workspace_isolation ON user_profiles;
CREATE POLICY user_profiles_workspace_isolation ON user_profiles
    USING (workspace_id = current_setting('app.workspace_id', true))
    WITH CHECK (workspace_id = current_setting('app.workspace_id', true));

ALTER TABLE user_profile_enrollment_urls ENABLE ROW LEVEL SECURITY;
ALTER TABLE user_profile_enrollment_urls FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS user_profile_enrollment_urls_workspace_isolation
    ON user_profile_enrollment_urls;
CREATE POLICY user_profile_enrollment_urls_workspace_isolation
    ON user_profile_enrollment_urls
    USING (workspace_id = current_setting('app.workspace_id', true))
    WITH CHECK (workspace_id = current_setting('app.workspace_id', true));

ALTER TABLE tunnels ENABLE ROW LEVEL SECURITY;
ALTER TABLE tunnels FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tunnels_workspace_isolation ON tunnels;
CREATE POLICY tunnels_workspace_isolation ON tunnels
    USING (workspace_id = current_setting('app.workspace_id', true))
    WITH CHECK (workspace_id = current_setting('app.workspace_id', true));

ALTER TABLE tunnel_certificates ENABLE ROW LEVEL SECURITY;
ALTER TABLE tunnel_certificates FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tunnel_certificates_workspace_isolation ON tunnel_certificates;
CREATE POLICY tunnel_certificates_workspace_isolation ON tunnel_certificates
    USING (workspace_id = current_setting('app.workspace_id', true))
    WITH CHECK (workspace_id = current_setting('app.workspace_id', true));

ALTER TABLE dreams ENABLE ROW LEVEL SECURITY;
ALTER TABLE dreams FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS dreams_workspace_isolation ON dreams;
CREATE POLICY dreams_workspace_isolation ON dreams
    USING (workspace_id = current_setting('app.workspace_id', true))
    WITH CHECK (workspace_id = current_setting('app.workspace_id', true));
