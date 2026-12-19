-- SPDX-License-Identifier: Apache-2.0

-- Tenant isolation: enable and force PostgreSQL row-level security on
-- every workspace-owned table, add pre-context credential lookup functions
-- (owned by the migration role, not the application role), and add missing
-- identity/audit indexes and constraints.
--
-- Application database roles must not own these tables and must not be
-- superusers or BYPASSRLS. Each request/transaction sets
-- `app.workspace_id`; policies compare `workspace_id` to
-- `current_setting('app.workspace_id', true)`. Unset or empty context matches
-- no rows and rejects writes.
--
-- The security-definer functions below perform the only cross-workspace
-- lookups the server needs before a workspace context is known (credential
-- authentication and OIDC subject provisioning). They are owned by the role
-- that runs migrations; production migrations must run as a privileged
-- schema-owner/BYPASSRLS role while the server connects as a non-privileged
-- application role.

DO $$
DECLARE
    owned_table text;
    policy_name text;
BEGIN
    FOREACH owned_table IN ARRAY ARRAY[
        'idempotency_keys',
        'api_keys',
        'audit_log',
        'agents',
        'agent_versions',
        'environments',
        'files',
        'memory_stores',
        'memories',
        'memory_versions',
        'skills',
        'skill_versions',
        'vaults',
        'credentials',
        'workspace_data_keys',
        'sessions',
        'session_threads',
        'session_events',
        'session_resources',
        'environment_work',
        'session_tokens',
        'environment_keys',
        'environment_work_workers',
        'harness_runs',
        'harness_model_attempts',
        'harness_tool_calls',
        'event_outbox',
        'deletion_tombstones',
        'principals',
        'principal_roles'
    ] LOOP
        EXECUTE format('ALTER TABLE %I ENABLE ROW LEVEL SECURITY', owned_table);
        EXECUTE format('ALTER TABLE %I FORCE ROW LEVEL SECURITY', owned_table);
        policy_name := owned_table || '_workspace_isolation';
        EXECUTE format('DROP POLICY IF EXISTS %I ON %I', policy_name, owned_table);
        EXECUTE format(
            'CREATE POLICY %I ON %I USING (workspace_id = current_setting(''app.workspace_id'', true)) WITH CHECK (workspace_id = current_setting(''app.workspace_id'', true))',
            policy_name,
            owned_table
        );
    END LOOP;
END
$$;

-- Identity indexes and constraints omitted from the expand migration.
ALTER TABLE api_keys
    ADD CONSTRAINT api_keys_principal_id_fk
    FOREIGN KEY (principal_id) REFERENCES principals (id)
    ON DELETE CASCADE NOT VALID;
CREATE INDEX api_keys_principal_idx ON api_keys (principal_id);
CREATE INDEX api_keys_workspace_principal_idx ON api_keys (workspace_id, principal_id);
CREATE INDEX principals_organization_idx ON principals (organization_id);
CREATE INDEX principal_roles_principal_workspace_idx
    ON principal_roles (principal_id, workspace_id);
CREATE INDEX audit_log_workspace_action_idx
    ON audit_log (workspace_id, action, created_at DESC, id DESC);

-- Deterministic role ordering for SQL lookups.
CREATE OR REPLACE FUNCTION runtide_role_rank(role_name text)
RETURNS integer
LANGUAGE sql
IMMUTABLE
AS $$
    SELECT CASE role_name
        WHEN 'owner' THEN 4
        WHEN 'admin' THEN 3
        WHEN 'developer' THEN 2
        WHEN 'viewer' THEN 1
        ELSE 0
    END
$$;

-- Pre-context API key lookup. Returns only non-secret routing metadata and
-- the owning principal's highest workspace role. Disabled principals and
-- revoked keys are excluded.
CREATE OR REPLACE FUNCTION runtide_authenticate_api_key(p_key_hash bytea)
RETURNS TABLE (
    id text,
    workspace_id text,
    scopes text[],
    principal_id text,
    role text
)
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT k.id,
           k.workspace_id,
           k.scopes,
           k.principal_id,
           (
               SELECT r.role
               FROM principal_roles r
               WHERE r.principal_id = k.principal_id
                 AND r.workspace_id = k.workspace_id
               ORDER BY runtide_role_rank(r.role) DESC
               LIMIT 1
           ) AS role
    FROM api_keys k
    JOIN principals p ON p.id = k.principal_id
    WHERE k.key_hash = p_key_hash
      AND k.revoked_at IS NULL
      AND p.disabled_at IS NULL
      AND (p.workspace_id IS NULL OR p.workspace_id = k.workspace_id)
$$;

-- Pre-context environment service key lookup.
CREATE OR REPLACE FUNCTION runtide_authenticate_environment_key(p_key_hash bytea)
RETURNS TABLE (
    id text,
    workspace_id text,
    environment_id text
)
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT ek.id, ek.workspace_id, ek.environment_id
    FROM environment_keys ek
    WHERE ek.key_hash = p_key_hash
      AND ek.revoked_at IS NULL
$$;

-- Pre-context session token lookup joined with its workspace-bound work item.
CREATE OR REPLACE FUNCTION runtide_authenticate_session_token(p_token_hash bytea)
RETURNS TABLE (
    token_id text,
    workspace_id text,
    session_id text,
    work_id text,
    claim_generation bigint,
    revoked_at timestamptz,
    work_environment_id text,
    work_state text,
    work_claim_generation bigint,
    claimed_at timestamptz,
    acknowledged_at timestamptz,
    latest_heartbeat_at timestamptz,
    heartbeat_ttl_seconds integer,
    stopped_at timestamptz
)
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT st.id AS token_id,
           st.workspace_id,
           st.session_id,
           st.work_id,
           st.claim_generation,
           st.revoked_at,
           w.environment_id AS work_environment_id,
           w.state AS work_state,
           w.claim_generation AS work_claim_generation,
           w.claimed_at,
           w.acknowledged_at,
           w.latest_heartbeat_at,
           w.heartbeat_ttl_seconds,
           w.stopped_at
    FROM session_tokens st
    JOIN environment_work w
      ON w.id = st.work_id
     AND w.workspace_id = st.workspace_id
    WHERE st.token_hash = p_token_hash
$$;

-- Provision or resolve an OIDC subject as a workspace user principal.
-- New principals always start as read-only viewers regardless of token
-- claims; existing principals keep their internally managed roles so token
-- claims cannot grant or bypass workspace roles.
CREATE OR REPLACE FUNCTION runtide_oidc_principal(
    p_new_principal_id text,
    p_workspace_id text,
    p_identity_provider text,
    p_external_subject text,
    p_display_name text
)
RETURNS TABLE (
    principal_id text,
    display_name text,
    role text
)
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
DECLARE
    v_principal_id text;
    v_workspace_id text;
    v_display_name text;
    v_disabled_at timestamptz;
    v_role text;
    v_inserted integer := 0;
    v_org_id text;
    v_effective_name text;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM workspaces WHERE id = p_workspace_id) THEN
        RETURN;
    END IF;
    v_effective_name := COALESCE(NULLIF(btrim(p_display_name), ''), p_external_subject);

    SELECT p.id, p.workspace_id, p.display_name, p.disabled_at
    INTO v_principal_id, v_workspace_id, v_display_name, v_disabled_at
    FROM principals p
    WHERE p.identity_provider = p_identity_provider
      AND p.external_subject = p_external_subject;

    IF v_principal_id IS NULL THEN
        SELECT w.organization_id INTO v_org_id FROM workspaces w WHERE w.id = p_workspace_id;
        INSERT INTO principals (
            id, organization_id, workspace_id, kind, display_name,
            identity_provider, external_subject
        )
        VALUES (
            p_new_principal_id, COALESCE(v_org_id, 'org_default'), p_workspace_id,
            'user', v_effective_name, p_identity_provider, p_external_subject
        )
        ON CONFLICT DO NOTHING;
        GET DIAGNOSTICS v_inserted = ROW_COUNT;

        SELECT p.id, p.workspace_id, p.display_name, p.disabled_at
        INTO v_principal_id, v_workspace_id, v_display_name, v_disabled_at
        FROM principals p
        WHERE p.identity_provider = p_identity_provider
          AND p.external_subject = p_external_subject;

        IF v_inserted = 1 AND v_principal_id IS NOT NULL
           AND v_workspace_id = p_workspace_id THEN
            INSERT INTO principal_roles (principal_id, workspace_id, role)
            VALUES (v_principal_id, p_workspace_id, 'viewer')
            ON CONFLICT ON CONSTRAINT principal_roles_pkey DO NOTHING;
        END IF;
    END IF;

    IF v_principal_id IS NULL
       OR v_disabled_at IS NOT NULL
       OR (v_workspace_id IS NOT NULL AND v_workspace_id <> p_workspace_id) THEN
        RETURN;
    END IF;

    SELECT r.role
    INTO v_role
    FROM principal_roles r
    WHERE r.principal_id = v_principal_id
      AND r.workspace_id = p_workspace_id
    ORDER BY runtide_role_rank(r.role) DESC
    LIMIT 1;

    IF v_role IS NULL THEN
        RETURN;
    END IF;

    principal_id := v_principal_id;
    display_name := v_display_name;
    role := v_role;
    RETURN NEXT;
END
$$;

-- PostgreSQL grants EXECUTE on new functions to PUBLIC by default. These
-- security-definer helpers perform pre-context cross-workspace lookups, so
-- revoke PUBLIC and grant only to the migration owner and, when present, the
-- documented application role (`runtide_app`). Operators using a different
-- application role must grant EXECUTE explicitly after migration.
DO $$
DECLARE
    function_signature text;
BEGIN
    FOREACH function_signature IN ARRAY ARRAY[
        'runtide_authenticate_api_key(bytea)',
        'runtide_authenticate_environment_key(bytea)',
        'runtide_authenticate_session_token(bytea)',
        'runtide_oidc_principal(text,text,text,text,text)'
    ] LOOP
        EXECUTE format('REVOKE ALL ON FUNCTION %s FROM PUBLIC', function_signature);
        EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO %I', function_signature, current_user);
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'runtide_app') THEN
            EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO %I', function_signature, 'runtide_app');
        END IF;
    END LOOP;
END
$$;
