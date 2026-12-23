-- SPDX-License-Identifier: Apache-2.0

-- Identity/workspace M2 narrow security-definer functions.
--
-- Cross-Workspace user-level operations (listing a global user's active
-- memberships and locating an invitation by token hash before a Workspace
-- context exists) execute through dedicated security-definer functions with a
-- fixed search path. They accept only verified/narrow inputs (the authenticated
-- global user id or a SHA-256 invitation token hash) and never accept a
-- caller-supplied Workspace id or return invitation plaintext/global tables.
--
-- Migration role requirement: these functions read forced-RLS workspace tables
-- while no `app.workspace_id` GUC is set, so the migration role that owns them
-- must be a superuser or have BYPASSRLS (the existing ADR 0014 / migration 0054
-- schema-owner/BYPASSRLS topology). The server application role keeps no direct
-- DML on `users`/`user_identities` and receives EXECUTE only on these functions.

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
        RAISE EXCEPTION 'migration 0055 requires a superuser or BYPASSRLS migration role for global identity workspace functions; run migrations as the privileged schema-owner/BYPASSRLS role (see docs/upgrade.md and migration 0014 topology)';
    END IF;
END
$$;

-- Lists a global user's active human memberships (including archived
-- Workspaces) with the effective role from principal_roles. Removed or disabled
-- memberships are excluded. The caller supplies the authenticated global user
-- id only; no Workspace argument or GUC is accepted.
CREATE OR REPLACE FUNCTION runtide_workspace_membership_list(p_user_id text)
RETURNS TABLE (
    workspace_id text,
    workspace_name text,
    archived_at timestamptz,
    role text,
    created_at timestamptz,
    joined_at timestamptz
)
LANGUAGE plpgsql
STABLE
SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
DECLARE
    v_user_id text;
BEGIN
    v_user_id := btrim(p_user_id, ' ');
    IF v_user_id IS NULL OR v_user_id = '' THEN
        RAISE EXCEPTION 'authenticated user id is required' USING ERRCODE = '22023';
    END IF;

    RETURN QUERY
    SELECT w.id,
           w.name,
           w.archived_at,
           (
               SELECT pr.role
                 FROM principal_roles pr
                WHERE pr.workspace_id = m.workspace_id
                  AND pr.principal_id = m.principal_id
                ORDER BY runtide_role_rank(pr.role) DESC, pr.role ASC
                LIMIT 1
           ) AS role,
           m.created_at,
           m.joined_at
      FROM workspace_memberships m
      JOIN principals p
        ON p.workspace_id = m.workspace_id
       AND p.id = m.principal_id
      JOIN workspaces w
        ON w.id = m.workspace_id
     WHERE m.user_id = v_user_id
       AND m.removed_at IS NULL
       AND p.kind = 'user'
       AND p.disabled_at IS NULL
     ORDER BY m.joined_at ASC, w.id ASC;
END
$$;

-- Locates a Workspace invitation by SHA-256 token hash before a Workspace RLS
-- context is known. Returns only the safe metadata needed to resolve the
-- Workspace and compute lookup state; plaintext tokens and token hashes are
-- never returned.
CREATE OR REPLACE FUNCTION runtide_invitation_lookup(p_token_hash bytea)
RETURNS TABLE (
    invitation_id text,
    workspace_id text,
    workspace_name text,
    workspace_archived_at timestamptz,
    role text,
    expires_at timestamptz,
    revoked_at timestamptz,
    accepted_at timestamptz,
    created_by_user_id text,
    created_by_principal_id text,
    created_by_display_name text,
    created_at timestamptz
)
LANGUAGE plpgsql
STABLE
SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
BEGIN
    IF p_token_hash IS NULL OR octet_length(p_token_hash) <> 32 THEN
        RAISE EXCEPTION 'invitation token hash must be 32 bytes' USING ERRCODE = '22023';
    END IF;

    RETURN QUERY
    SELECT i.id,
           i.workspace_id,
           w.name,
           w.archived_at,
           i.role,
           i.expires_at,
           i.revoked_at,
           i.accepted_at,
           i.created_by_user_id,
           i.created_by_principal_id,
           i.created_by_display_name,
           i.created_at
      FROM workspace_invitations i
      JOIN workspaces w
        ON w.id = i.workspace_id
     WHERE i.token_hash = p_token_hash
     LIMIT 1;
END
$$;

DO $$
DECLARE
    function_signature text;
    all_functions text[] := ARRAY[
        'runtide_workspace_membership_list(text)',
        'runtide_invitation_lookup(bytea)'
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
