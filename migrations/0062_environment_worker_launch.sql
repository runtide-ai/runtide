-- SPDX-License-Identifier: Apache-2.0

-- Environment worker auto-launch storage (ADR 0067, docs/design/environment-worker-launch.md).
--
-- Expand-only: adds three new workspace-owned tables, nullable columns on
-- environment_keys/environment_work_workers/workspace_limits, the launch-bound
-- environment key authentication column, forced workspace RLS plus the narrow
-- launcher-plane policies, runtime-role grants for the new tables, and the
-- `runtide_bg` sweep/retention grant on `environment_keys`. The two
-- `environment_keys` indexes are built CONCURRENTLY in migrations 0063 and 0064.

-- 1. Desired state: one row per addressed Environment; absence means stopped
--    with revision 0 and the deployment default profile.
CREATE TABLE environment_worker_desired_state (
    environment_id  text PRIMARY KEY,
    workspace_id    text NOT NULL,
    desired_state   text NOT NULL DEFAULT 'stopped'
        CHECK (desired_state IN ('running','stopped')),
    profile         text NOT NULL
        CHECK (profile <> '' AND length(profile) <= 64 AND profile = btrim(profile)),
    revision        bigint NOT NULL DEFAULT 0 CHECK (revision >= 0),
    state_gate      text NOT NULL DEFAULT 'active'
        CHECK (state_gate IN ('active','environment_archived','workspace_archived')),
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    created_by_principal_id text,
    updated_by_principal_id text,
    CONSTRAINT environment_worker_desired_state_workspace_fkey
        FOREIGN KEY (workspace_id) REFERENCES workspaces (id) ON DELETE CASCADE,
    CONSTRAINT environment_worker_desired_state_workspace_environment_fkey
        FOREIGN KEY (workspace_id, environment_id)
            REFERENCES environments (workspace_id, id) ON DELETE CASCADE
);
CREATE INDEX environment_worker_desired_state_workspace_idx
    ON environment_worker_desired_state (workspace_id);

-- 2. Concrete launch attempts. One current row per Environment is structural.
CREATE TABLE environment_worker_launches (
    id                   text PRIMARY KEY,
    workspace_id         text NOT NULL REFERENCES workspaces (id) ON DELETE CASCADE,
    environment_id       text NOT NULL,
    revision             bigint NOT NULL CHECK (revision >= 0),
    profile              text NOT NULL,
    state                text NOT NULL DEFAULT 'requested'
        CHECK (state IN ('requested','provisioning','online','failed','stopped')),
    is_current           boolean NOT NULL DEFAULT true,
    worker_id            text,
    provider_ref         text,
    lease_owner          text,
    lease_token_hash     bytea,
    lease_generation     bigint NOT NULL DEFAULT 0 CHECK (lease_generation >= 0),
    lease_expires_at     timestamptz,
    attempt_count        integer NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    consecutive_failures integer NOT NULL DEFAULT 0 CHECK (consecutive_failures >= 0),
    next_attempt_at      timestamptz,
    last_error_code      text,
    last_error_message   text,
    first_online_at      timestamptz,
    last_online_at       timestamptz,
    blocked_by_launch_id text REFERENCES environment_worker_launches (id) ON DELETE SET NULL,
    cleanup_required     boolean NOT NULL DEFAULT false,
    terminal_reason      text CHECK (terminal_reason IS NULL OR terminal_reason IN
        ('superseded','desired_stopped','environment_archived','workspace_archived',
         'failure_threshold','launcher_reported')),
    requested_at         timestamptz NOT NULL DEFAULT now(),
    claimed_at           timestamptz,
    finished_at          timestamptz,
    created_at           timestamptz NOT NULL DEFAULT now(),
    updated_at           timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT environment_worker_launches_workspace_environment_fkey
        FOREIGN KEY (workspace_id, environment_id)
            REFERENCES environments (workspace_id, id) ON DELETE CASCADE,
    CHECK ((lease_token_hash IS NULL) = (lease_expires_at IS NULL)),
    CHECK (state <> 'failed' OR cleanup_required
           OR (lease_token_hash IS NULL AND lease_expires_at IS NULL)),
    CHECK (terminal_reason IS NULL OR state IN ('failed','stopped')),
    CHECK (is_current OR state IN ('failed','stopped')),
    CHECK (state <> 'online' OR first_online_at IS NOT NULL),
    CHECK (NOT cleanup_required OR state IN ('failed','stopped'))
);

CREATE UNIQUE INDEX environment_worker_launches_current_uniq
    ON environment_worker_launches (workspace_id, environment_id) WHERE is_current;
CREATE UNIQUE INDEX environment_worker_launches_active_uniq
    ON environment_worker_launches (workspace_id, environment_id)
    WHERE is_current AND state IN ('requested','provisioning','online');
CREATE INDEX environment_worker_launches_claim_idx
    ON environment_worker_launches (state, lease_expires_at, requested_at, id) WHERE is_current;
CREATE INDEX environment_worker_launches_cleanup_idx
    ON environment_worker_launches (finished_at, id) WHERE cleanup_required;
CREATE INDEX environment_worker_launches_history_idx
    ON environment_worker_launches (workspace_id, environment_id, requested_at, id);

-- 3. Churn rate-limit lane counter (separate from workspace_rate_windows so
--    the existing limiter's conflict target is untouched).
CREATE TABLE workspace_rate_lane_windows (
    workspace_id    text NOT NULL REFERENCES workspaces (id) ON DELETE CASCADE,
    lane            text NOT NULL CHECK (lane IN ('worker_launch')),
    window_start    timestamptz NOT NULL,
    request_count   integer NOT NULL DEFAULT 0 CHECK (request_count >= 0),
    PRIMARY KEY (workspace_id, lane, window_start)
);

-- 4. Launch-bound worker credential metadata and worker self-reported labels.
ALTER TABLE environment_keys
    ADD COLUMN launch_request_id text
        REFERENCES environment_worker_launches (id) ON DELETE CASCADE;

ALTER TABLE environment_work_workers
    ADD COLUMN launch_request_id text,
    ADD COLUMN worker_type text,
    ADD COLUMN sandbox_provider text,
    ADD COLUMN runtime_version text;

-- 5. Per-Workspace active auto-launched worker cap override.
ALTER TABLE workspace_limits
    ADD COLUMN max_active_workers integer
        CHECK (max_active_workers IS NULL OR max_active_workers >= 0);

-- 6. Launch-bound environment key metadata in the pre-context auth lookup.
--    DROP+CREATE keeps the parameter type and first three output columns
--    unchanged for the previous binary.
DROP FUNCTION IF EXISTS runtide_authenticate_environment_key(bytea);

CREATE FUNCTION runtide_authenticate_environment_key(p_key_hash bytea)
RETURNS TABLE (
    id text,
    workspace_id text,
    environment_id text,
    launch_request_id text
)
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT ek.id, ek.workspace_id, ek.environment_id, ek.launch_request_id
    FROM environment_keys ek
    WHERE ek.key_hash = p_key_hash
      AND ek.revoked_at IS NULL
$$;

-- 7. Read-only cluster-wide queue depth for the global `requested` backlog
--    bound. Forced workspace RLS hides other Workspaces' launch rows from the
--    application role, so the aggregate is exposed through a security-definer
--    helper that returns only a count and no row data.
CREATE FUNCTION runtide_worker_launch_queue_depth()
RETURNS bigint
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT count(*)::bigint
    FROM environment_worker_launches
    WHERE is_current AND state = 'requested'
$$;

-- Function grants: PUBLIC has none; the migration owner and (when present)
-- runtide_app receive EXECUTE, mirroring migration 0014.
DO $$
BEGIN
    EXECUTE 'REVOKE ALL ON FUNCTION runtide_authenticate_environment_key(bytea) FROM PUBLIC';
    EXECUTE format(
        'GRANT EXECUTE ON FUNCTION runtide_authenticate_environment_key(bytea) TO %I',
        current_user
    );
    EXECUTE 'REVOKE ALL ON FUNCTION runtide_worker_launch_queue_depth() FROM PUBLIC';
    EXECUTE format(
        'GRANT EXECUTE ON FUNCTION runtide_worker_launch_queue_depth() TO %I',
        current_user
    );
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'runtide_app') THEN
        EXECUTE 'GRANT EXECUTE ON FUNCTION runtide_authenticate_environment_key(bytea) TO runtide_app';
        EXECUTE 'GRANT EXECUTE ON FUNCTION runtide_worker_launch_queue_depth() TO runtide_app';
    END IF;
END
$$;

-- 8. Forced RLS: standard workspace policies on every new table.
ALTER TABLE environment_worker_desired_state ENABLE ROW LEVEL SECURITY;
ALTER TABLE environment_worker_desired_state FORCE ROW LEVEL SECURITY;
CREATE POLICY environment_worker_desired_state_workspace_isolation
    ON environment_worker_desired_state
    USING (workspace_id = current_setting('app.workspace_id', true))
    WITH CHECK (workspace_id = current_setting('app.workspace_id', true));

ALTER TABLE environment_worker_launches ENABLE ROW LEVEL SECURITY;
ALTER TABLE environment_worker_launches FORCE ROW LEVEL SECURITY;
CREATE POLICY environment_worker_launches_workspace_isolation
    ON environment_worker_launches
    USING (workspace_id = current_setting('app.workspace_id', true))
    WITH CHECK (workspace_id = current_setting('app.workspace_id', true));

ALTER TABLE workspace_rate_lane_windows ENABLE ROW LEVEL SECURITY;
ALTER TABLE workspace_rate_lane_windows FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_rate_lane_windows_workspace_isolation
    ON workspace_rate_lane_windows
    USING (workspace_id = current_setting('app.workspace_id', true))
    WITH CHECK (workspace_id = current_setting('app.workspace_id', true));

-- 9. Launcher-plane policies gated on the transaction-local `app.launcher_id`
--    GUC. Permissive policies OR with the workspace policy, so ordinary
--    Workspace traffic sees no change.
CREATE POLICY environment_worker_launches_launcher_plane
    ON environment_worker_launches FOR ALL
    USING (coalesce(current_setting('app.launcher_id', true), '') <> '')
    WITH CHECK (coalesce(current_setting('app.launcher_id', true), '') <> '');

CREATE POLICY environment_worker_desired_state_launcher_plane
    ON environment_worker_desired_state FOR SELECT
    USING (coalesce(current_setting('app.launcher_id', true), '') <> '');

CREATE POLICY environment_keys_launcher_plane
    ON environment_keys FOR ALL
    USING (coalesce(current_setting('app.launcher_id', true), '') <> ''
           AND launch_request_id IS NOT NULL)
    WITH CHECK (coalesce(current_setting('app.launcher_id', true), '') <> ''
                AND launch_request_id IS NOT NULL);

CREATE POLICY environment_work_workers_launcher_plane
    ON environment_work_workers FOR SELECT
    USING (coalesce(current_setting('app.launcher_id', true), '') <> '');

CREATE POLICY audit_log_launcher_insert
    ON audit_log AS PERMISSIVE FOR INSERT
    WITH CHECK (coalesce(current_setting('app.launcher_id', true), '') <> '');

-- 10. Table privileges for the three new tables only.
REVOKE ALL ON TABLE environment_worker_desired_state
    FROM PUBLIC;
REVOKE ALL ON TABLE environment_worker_launches
    FROM PUBLIC;
REVOKE ALL ON TABLE workspace_rate_lane_windows
    FROM PUBLIC;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'runtide_app') THEN
        REVOKE ALL ON TABLE environment_worker_desired_state FROM runtide_app;
        REVOKE ALL ON TABLE environment_worker_launches FROM runtide_app;
        REVOKE ALL ON TABLE workspace_rate_lane_windows FROM runtide_app;
        GRANT SELECT, INSERT, UPDATE, DELETE
            ON TABLE environment_worker_desired_state TO runtide_app;
        GRANT SELECT, INSERT, UPDATE, DELETE
            ON TABLE environment_worker_launches TO runtide_app;
        GRANT SELECT, INSERT, UPDATE, DELETE
            ON TABLE workspace_rate_lane_windows TO runtide_app;
    END IF;

    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'runtide_bg') THEN
        REVOKE ALL ON TABLE environment_worker_desired_state FROM runtide_bg;
        REVOKE ALL ON TABLE environment_worker_launches FROM runtide_bg;
        REVOKE ALL ON TABLE workspace_rate_lane_windows FROM runtide_bg;
        GRANT SELECT, UPDATE, DELETE ON TABLE environment_keys TO runtide_bg;
        GRANT SELECT, UPDATE ON TABLE environment_worker_launches TO runtide_bg;
        GRANT DELETE ON TABLE workspace_rate_lane_windows TO runtide_bg;
    END IF;
END
$$;
