-- SPDX-License-Identifier: Apache-2.0

-- Workspace-scoped runtime overrides for deployment-tunable settings. A row's
-- `settings` object stores only explicitly overridden snake_case keys; absent
-- keys follow the deployment defaults loaded from configuration.
--
-- Expand-contract (ADR 0005): this release creates the replacement table and
-- copies legacy `workspace_thinking_content` rows into it, but retains the
-- superseded table for one release for rolling-upgrade safety. A later release
-- drops `workspace_thinking_content`.
--
-- Migration role requirement: the backfill reads a forced-RLS legacy table and
-- writes the replacement. `MA_DATABASE_MIGRATE_URL` must connect as a role
-- that can see every legacy row: the table owner (or a member of the owner
-- role), a superuser, or a role with BYPASSRLS. Other roles fail the migration
-- with an exception instead of silently copying zero rows. When the migration
-- role owns the legacy table without BYPASSRLS, FORCE ROW LEVEL SECURITY is
-- temporarily disabled for the copy and restored before the same transaction
-- commits; any failure rolls the whole migration back.

CREATE TABLE workspace_runtime_settings (
    workspace_id text PRIMARY KEY REFERENCES workspaces (id) ON DELETE CASCADE,
    settings jsonb NOT NULL DEFAULT '{}'::jsonb,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT workspace_runtime_settings_settings_is_object
        CHECK (jsonb_typeof(settings) = 'object')
);

DO $$
DECLARE
    legacy_oid oid := to_regclass('workspace_thinking_content')::oid;
    legacy_owner oid;
    role_is_super boolean;
    role_bypass_rls boolean;
    role_owns_legacy boolean;
    can_bypass_rls boolean;
    mismatched bigint;
BEGIN
    IF legacy_oid IS NULL THEN
        RAISE EXCEPTION 'workspace_thinking_content is missing; migration 0052 must be applied before 0053';
    END IF;

    SELECT c.relowner
      INTO legacy_owner
      FROM pg_class c
     WHERE c.oid = legacy_oid;
    SELECT r.rolsuper, r.rolbypassrls
      INTO role_is_super, role_bypass_rls
      FROM pg_roles r
     WHERE r.rolname = current_user;
    role_owns_legacy := pg_has_role(current_user, legacy_owner, 'MEMBER');
    can_bypass_rls := role_is_super OR role_bypass_rls;

    IF NOT can_bypass_rls AND NOT role_owns_legacy THEN
        RAISE EXCEPTION 'migration role % cannot read workspace_thinking_content under FORCE ROW LEVEL SECURITY; run migrations with the table owner, a member of the owner role, or a BYPASSRLS/superuser role', current_user;
    END IF;

    IF NOT can_bypass_rls THEN
        EXECUTE 'ALTER TABLE workspace_thinking_content NO FORCE ROW LEVEL SECURITY';
    END IF;

    INSERT INTO workspace_runtime_settings (workspace_id, settings, updated_at)
    SELECT workspace_id,
           jsonb_build_object('thinking_content_enabled', enabled),
           updated_at
    FROM workspace_thinking_content
    ON CONFLICT (workspace_id) DO NOTHING;

    -- Verify every legacy workspace has a copied value matching its original
    -- enablement; a missing row or value drift fails the migration.
    SELECT count(*)
      INTO mismatched
      FROM workspace_thinking_content legacy
      LEFT JOIN workspace_runtime_settings current_settings
        ON current_settings.workspace_id = legacy.workspace_id
     WHERE current_settings.workspace_id IS NULL
        OR current_settings.settings->>'thinking_content_enabled'
            IS DISTINCT FROM legacy.enabled::text;

    IF mismatched > 0 THEN
        RAISE EXCEPTION 'workspace runtime settings backfill verification failed for % legacy workspace(s)', mismatched;
    END IF;

    IF NOT can_bypass_rls THEN
        EXECUTE 'ALTER TABLE workspace_thinking_content FORCE ROW LEVEL SECURITY';
    END IF;
END
$$;

ALTER TABLE workspace_runtime_settings ENABLE ROW LEVEL SECURITY;
ALTER TABLE workspace_runtime_settings FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_runtime_settings_workspace_isolation
    ON workspace_runtime_settings
    USING (workspace_id = current_setting('app.workspace_id', true))
    WITH CHECK (workspace_id = current_setting('app.workspace_id', true));

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'runtide_app') THEN
        GRANT SELECT, INSERT, UPDATE, DELETE
            ON TABLE workspace_runtime_settings
            TO runtide_app;
    END IF;
END
$$;
