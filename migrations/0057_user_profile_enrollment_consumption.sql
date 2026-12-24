-- SPDX-License-Identifier: Apache-2.0

-- User-profile enrollment URL consumption.
--
-- Adds single-use consumption state and narrow security-definer functions for
-- the unauthenticated public enrollment routes. Tokens are stored only as
-- SHA-256 hashes; the functions accept only a 32-byte hash, resolve the owning
-- Workspace internally, require an existing profile in an unarchived
-- Workspace, and never accept a caller-supplied Workspace id.
--
-- Migration role requirement: the functions read forced-RLS workspace tables
-- and insert audit rows while no `app.workspace_id` GUC is set, so the
-- migration role that owns them must be a superuser or have BYPASSRLS (the
-- existing migration 0014 / ADR 0016 schema-owner/BYPASSRLS topology). The server application
-- role keeps no direct privileged read path and receives EXECUTE only on these
-- functions.

ALTER TABLE user_profile_enrollment_urls
    ADD COLUMN consumed_at timestamptz;

DO $$
DECLARE
    role_is_super boolean;
    role_bypass_rls boolean;
BEGIN
    SELECT r.rolsuper, r.rolbypassrls
      INTO role_is_super, role_bypass_rls
      FROM pg_roles r
     WHERE r.rolname = current_user;
    IF NOT (COALESCE(role_is_super, false) OR COALESCE(role_bypass_rls, false)) THEN
        RAISE EXCEPTION 'migration 0057 requires a superuser or BYPASSRLS migration role for public enrollment lookup functions; run migrations as the privileged schema-owner/BYPASSRLS role (see docs/upgrade.md and migration 0014 topology)';
    END IF;
END
$$;

-- Resolves a pending, unexpired enrollment token hash to minimal public
-- profile context. Consumed, expired, unknown, missing-profile, and
-- archived-Workspace tokens return no row.
CREATE OR REPLACE FUNCTION runtide_user_profile_enrollment_lookup(p_token_hash bytea)
RETURNS TABLE (
    user_profile_id text,
    external_id text,
    name text,
    relationship text,
    metadata jsonb,
    expires_at timestamptz
)
LANGUAGE plpgsql
STABLE
SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
BEGIN
    IF p_token_hash IS NULL OR octet_length(p_token_hash) <> 32 THEN
        RAISE EXCEPTION 'enrollment token hash must be 32 bytes' USING ERRCODE = '22023';
    END IF;

    RETURN QUERY
    SELECT e.user_profile_id,
           p.external_id,
           p.name,
           p.relationship,
           p.metadata,
           e.expires_at
      FROM user_profile_enrollment_urls e
      JOIN user_profiles p
        ON p.workspace_id = e.workspace_id
       AND p.id = e.user_profile_id
      JOIN workspaces w
        ON w.id = e.workspace_id
     WHERE e.token_hash = p_token_hash
       AND e.consumed_at IS NULL
       AND e.expires_at > now()
       AND w.archived_at IS NULL
     LIMIT 1;
END
$$;

-- Atomically consumes a pending, unexpired enrollment token and records the
-- completion audit row in the same statement/transaction. Returns no row when
-- the token is unknown, malformed, expired, already consumed, missing its
-- profile, or owned by an archived Workspace.
CREATE OR REPLACE FUNCTION runtide_user_profile_enrollment_complete(
    p_token_hash bytea,
    p_request_id text
)
RETURNS TABLE (
    user_profile_id text,
    completed_at timestamptz
)
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
DECLARE
    v_workspace_id text;
    v_user_profile_id text;
    v_completed_at timestamptz;
BEGIN
    IF p_token_hash IS NULL OR octet_length(p_token_hash) <> 32 THEN
        RAISE EXCEPTION 'enrollment token hash must be 32 bytes' USING ERRCODE = '22023';
    END IF;
    IF p_request_id IS NULL OR octet_length(p_request_id) = 0 OR octet_length(p_request_id) > 128 THEN
        RAISE EXCEPTION 'enrollment request id must be 1-128 bytes' USING ERRCODE = '22023';
    END IF;

    UPDATE user_profile_enrollment_urls e
       SET consumed_at = now()
     WHERE e.token_hash = p_token_hash
       AND e.consumed_at IS NULL
       AND e.expires_at > now()
       AND EXISTS (
           SELECT 1
             FROM user_profiles p
             JOIN workspaces w
               ON w.id = p.workspace_id
            WHERE p.workspace_id = e.workspace_id
              AND p.id = e.user_profile_id
              AND w.archived_at IS NULL
       )
    RETURNING e.workspace_id, e.user_profile_id, e.consumed_at
      INTO v_workspace_id, v_user_profile_id, v_completed_at;

    IF v_workspace_id IS NULL THEN
        RETURN;
    END IF;

    INSERT INTO audit_log (
        workspace_id, actor, action, resource_type, resource_id, outcome, request_id, details
    )
    VALUES (
        v_workspace_id,
        'public_enrollment',
        'user_profile.enrollment.complete',
        'user_profile',
        v_user_profile_id,
        'success',
        p_request_id,
        NULL
    );

    RETURN QUERY SELECT v_user_profile_id, v_completed_at;
END
$$;

DO $$
DECLARE
    function_signature text;
    all_functions text[] := ARRAY[
        'runtide_user_profile_enrollment_lookup(bytea)',
        'runtide_user_profile_enrollment_complete(bytea,text)'
    ];
BEGIN
    FOREACH function_signature IN ARRAY all_functions LOOP
        EXECUTE format('REVOKE ALL ON FUNCTION %s FROM PUBLIC', function_signature);
        EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO %I', function_signature, current_user);
    END LOOP;

    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'runtide_app') THEN
        FOREACH function_signature IN ARRAY all_functions LOOP
            EXECUTE format('REVOKE ALL ON FUNCTION %s FROM %I', function_signature, 'runtide_app');
            EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO %I', function_signature, 'runtide_app');
        END LOOP;
    END IF;

    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'runtide_bg') THEN
        FOREACH function_signature IN ARRAY all_functions LOOP
            EXECUTE format('REVOKE ALL ON FUNCTION %s FROM %I', function_signature, 'runtide_bg');
        END LOOP;
    END IF;
END
$$;
