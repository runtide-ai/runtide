-- SPDX-License-Identifier: Apache-2.0

-- API-key authentication facts for same-request authorization (ADR 0071).
--
-- Extends the pre-context security-definer API-key lookup to return the
-- owning Workspace archive state, bound principal kind, human membership
-- facts, and whether the principal belongs to the key's Workspace. Request
-- entry authorization reuses these authentication facts instead of issuing a
-- second workspace-scoped query. Disabled principals, revoked keys, and keys
-- outside the principal's Workspace remain excluded exactly as in migration
-- 0014.
--
-- PostgreSQL cannot change a function's return type in place, so this
-- append-only migration drops and recreates the function with the same
-- parameter type and first five output columns for the previous binary and
-- appends the new columns. The SECURITY DEFINER owner, STABLE volatility,
-- fixed search_path, and EXECUTE grants mirror migration 0014.

DROP FUNCTION IF EXISTS runtide_authenticate_api_key(bytea);

CREATE FUNCTION runtide_authenticate_api_key(p_key_hash bytea)
RETURNS TABLE (
    id text,
    workspace_id text,
    scopes text[],
    principal_id text,
    role text,
    workspace_archived boolean,
    principal_kind text,
    principal_user_id text,
    membership_removed_at timestamptz,
    principal_workspace_matched boolean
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
           ) AS role,
           EXISTS (
               SELECT 1
               FROM workspaces w
               WHERE w.id = k.workspace_id
                 AND w.archived_at IS NOT NULL
           ) AS workspace_archived,
           p.kind AS principal_kind,
           m.user_id AS principal_user_id,
           m.removed_at AS membership_removed_at,
           COALESCE(p.workspace_id = k.workspace_id, false) AS principal_workspace_matched
    FROM api_keys k
    JOIN principals p ON p.id = k.principal_id
    LEFT JOIN workspace_memberships m
      ON m.workspace_id = p.workspace_id
     AND m.principal_id = p.id
    WHERE k.key_hash = p_key_hash
      AND k.revoked_at IS NULL
      AND p.disabled_at IS NULL
      AND (p.workspace_id IS NULL OR p.workspace_id = k.workspace_id)
$$;

-- Function grants: PUBLIC has none; the migration owner and, when present,
-- runtide_app receive EXECUTE, mirroring migration 0014.
DO $$
DECLARE
    function_signature text := 'runtide_authenticate_api_key(bytea)';
BEGIN
    EXECUTE format('REVOKE ALL ON FUNCTION %s FROM PUBLIC', function_signature);
    EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO %I', function_signature, current_user);
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'runtide_app') THEN
        EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO %I', function_signature, 'runtide_app');
    END IF;
END
$$;
