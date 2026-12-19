-- SPDX-License-Identifier: Apache-2.0

-- Scope OIDC subject mappings to their workspace. The original global unique
-- index on (identity_provider, external_subject) allowed an admin in another
-- workspace to pre-create a principal mapping for a victim's IdP subject, which
-- then blocked the victim's login. Scope uniqueness per workspace and resolve
-- mappings only inside the requested workspace. Existing mappings are
-- preserved: rows that were globally unique remain unique within their
-- workspace, so the replacement index builds without data changes.

DROP INDEX IF EXISTS principals_idp_subject_uidx;

CREATE UNIQUE INDEX principals_workspace_idp_subject_uidx
    ON principals (workspace_id, identity_provider, external_subject)
    WHERE identity_provider IS NOT NULL
      AND external_subject IS NOT NULL;

-- Provision or resolve an OIDC subject as a workspace-scoped user principal.
-- New principals always start as read-only viewers regardless of token
-- claims; existing principals keep their internally managed roles so token
-- claims cannot grant or bypass workspace roles. Lookup is scoped to the
-- requested workspace so a mapping in another workspace never blocks login.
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
    WHERE p.workspace_id = p_workspace_id
      AND p.identity_provider = p_identity_provider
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
        WHERE p.workspace_id = p_workspace_id
          AND p.identity_provider = p_identity_provider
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

-- Preserve the security-definer ACL: never public, only the migration owner
-- and the documented application role when present.
DO $$
DECLARE
    function_signature text := 'runtide_oidc_principal(text,text,text,text,text)';
BEGIN
    EXECUTE format('REVOKE ALL ON FUNCTION %s FROM PUBLIC', function_signature);
    EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO %I', function_signature, current_user);
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'runtide_app') THEN
        EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO %I', function_signature, 'runtide_app');
    END IF;
END
$$;
