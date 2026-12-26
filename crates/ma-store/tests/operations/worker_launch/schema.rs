// SPDX-License-Identifier: Apache-2.0

use ma_store::identity::hash_secret;

use super::*;

#[allow(clippy::too_many_arguments)]
async fn insert_raw_launch(
    store: &Store,
    workspace_id: &str,
    environment_id: &str,
    id: &str,
    state: &str,
    is_current: bool,
    first_online: bool,
    attempt_count: i32,
    consecutive_failures: i32,
    cleanup_required: bool,
    terminal_reason: Option<&str>,
    with_lease: bool,
) -> Result<(), sqlx::Error> {
    let mut tx = store.pool().begin().await?;
    let result = sqlx::query(
        "INSERT INTO environment_worker_launches \
             (id, workspace_id, environment_id, revision, profile, state, is_current, \
              first_online_at, attempt_count, consecutive_failures, cleanup_required, \
              terminal_reason, lease_token_hash, lease_expires_at) \
         VALUES ($1, $2, $3, 1, 'default', $4::text, $5::boolean, \
                 CASE WHEN $6::boolean THEN now() ELSE NULL END, \
                 $7::integer, $8::integer, $9::boolean, $10::text, \
                 CASE WHEN $11::boolean THEN $12::bytea ELSE NULL END, \
                 CASE WHEN $11::boolean THEN now() + interval '60 seconds' ELSE NULL END)",
    )
    .bind(id)
    .bind(workspace_id)
    .bind(environment_id)
    .bind(state)
    .bind(is_current)
    .bind(first_online)
    .bind(attempt_count)
    .bind(consecutive_failures)
    .bind(cleanup_required)
    .bind(terminal_reason)
    .bind(with_lease)
    .bind(hash_secret(id))
    .execute(&mut *tx)
    .await;
    if result.is_ok() {
        tx.commit().await?;
    } else {
        let _ = tx.rollback().await;
    }
    result.map(|_| ())
}

#[tokio::test]
async fn fresh_schema_columns_constraints_indexes_and_auth_function_swap() {
    with_store("runtide_wl_schema", |store| async move {
        // New tables and nullable columns exist.
        for table in [
            "environment_worker_desired_state",
            "environment_worker_launches",
            "workspace_rate_lane_windows",
        ] {
            let exists: Option<String> = sqlx::query_scalar(
                "SELECT c.relname FROM pg_class c \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = current_schema() AND c.relname = $1 \
                   AND c.relkind = 'r'",
            )
            .bind(table)
            .fetch_optional(store.pool())
            .await
            .expect("table lookup");
            assert!(exists.as_deref() == Some(table), "missing table {table}");
        }
        for (table, column) in [
            ("environment_keys", "launch_request_id"),
            ("environment_work_workers", "launch_request_id"),
            ("environment_work_workers", "worker_type"),
            ("environment_work_workers", "sandbox_provider"),
            ("environment_work_workers", "runtime_version"),
            ("workspace_limits", "max_active_workers"),
        ] {
            let nullable: Option<String> = sqlx::query_scalar(
                "SELECT is_nullable FROM information_schema.columns \
                 WHERE table_schema = current_schema() \
                   AND table_name = $1 AND column_name = $2",
            )
            .bind(table)
            .bind(column)
            .fetch_optional(store.pool())
            .await
            .expect("column lookup");
            assert_eq!(
                nullable.as_deref(),
                Some("YES"),
                "{table}.{column} must be nullable"
            );
        }

        // CHECK constraints reject every violating launch shape and accept the
        // cleanup-pending failed row with a lease.
        let (ws, env) = new_workspace_environment(&store, "ws_wl_schema").await;
        let cases = [
            (
                "current-and-stopped",
                unique("launch_bad_cur"),
                "requested",
                false,
                false,
                0,
                0,
                false,
                None,
                false,
            ),
            (
                "cleanup-on-non-terminal",
                unique("launch_bad_cleanup"),
                "provisioning",
                true,
                false,
                0,
                0,
                true,
                None,
                false,
            ),
            (
                "online-without-first-online-at",
                unique("launch_bad_online"),
                "online",
                true,
                false,
                0,
                0,
                false,
                None,
                false,
            ),
            (
                "negative-counters",
                unique("launch_bad_counter"),
                "requested",
                true,
                false,
                -1,
                0,
                false,
                None,
                false,
            ),
            (
                "failed-with-lease-and-no-cleanup",
                unique("launch_bad_failed_lease"),
                "failed",
                true,
                false,
                0,
                0,
                false,
                Some("failure_threshold"),
                true,
            ),
        ];
        for (label, id, state, current, first_online, attempts, failures, cleanup, reason, lease) in
            cases
        {
            let result = insert_raw_launch(
                &store,
                &ws,
                &env,
                &id,
                state,
                current,
                first_online,
                attempts,
                failures,
                cleanup,
                reason,
                lease,
            )
            .await;
            assert!(
                result.is_err(),
                "{label} must be rejected by CHECK constraints"
            );
            let error = result.expect_err(label);
            assert_eq!(
                pg_code(&error).as_deref(),
                Some("23514"),
                "{label}: {error:?}"
            );
        }
        let relaxing = unique("launch_failed_cleanup_lease");
        insert_raw_launch(
            &store,
            &ws,
            &env,
            &relaxing,
            "failed",
            false,
            false,
            0,
            1,
            true,
            Some("failure_threshold"),
            true,
        )
        .await
        .expect("failed with cleanup_required and a lease must be accepted");

        // Desired-state, lane, and workspace-limit checks.
        let desired_bad_state = sqlx::query(
            "INSERT INTO environment_worker_desired_state \
                 (environment_id, workspace_id, desired_state, profile) \
             VALUES ($1, $2, 'paused', 'default')",
        )
        .bind(&env)
        .bind(&ws)
        .execute(store.pool())
        .await;
        assert_eq!(
            pg_code(&desired_bad_state.expect_err("bad desired state")).as_deref(),
            Some("23514")
        );
        let desired_bad_profile = sqlx::query(
            "INSERT INTO environment_worker_desired_state \
                 (environment_id, workspace_id, desired_state, profile) \
             VALUES ($1, $2, 'running', ' padded ')",
        )
        .bind(&env)
        .bind(&ws)
        .execute(store.pool())
        .await;
        assert_eq!(
            pg_code(&desired_bad_profile.expect_err("bad profile")).as_deref(),
            Some("23514")
        );
        let lane_bad = sqlx::query(
            "INSERT INTO workspace_rate_lane_windows \
                 (workspace_id, lane, window_start, request_count) \
             VALUES ($1, 'other', now(), 1)",
        )
        .bind(&ws)
        .execute(store.pool())
        .await;
        assert_eq!(
            pg_code(&lane_bad.expect_err("bad lane")).as_deref(),
            Some("23514")
        );
        let cap_bad = sqlx::query(
            "INSERT INTO workspace_limits (workspace_id, max_active_workers) \
             VALUES ($1, -1)",
        )
        .bind(&ws)
        .execute(store.pool())
        .await;
        assert_eq!(
            pg_code(&cap_bad.expect_err("negative cap")).as_deref(),
            Some("23514")
        );

        // Partial unique indexes: current launch uniqueness and active launch key.
        let first_current = unique("launch_cur_a");
        insert_raw_launch(
            &store,
            &ws,
            &env,
            &first_current,
            "requested",
            true,
            false,
            0,
            0,
            false,
            None,
            false,
        )
        .await
        .expect("first current");
        let duplicate_current = insert_raw_launch(
            &store,
            &ws,
            &env,
            &unique("launch_cur_b"),
            "requested",
            true,
            false,
            0,
            0,
            false,
            None,
            false,
        )
        .await;
        assert_eq!(
            pg_code(&duplicate_current.expect_err("duplicate current")).as_deref(),
            Some("23505")
        );

        let key_launch = unique("launch_key_target");
        insert_raw_launch(
            &store,
            &ws,
            &env,
            &key_launch,
            "failed",
            false,
            false,
            0,
            0,
            false,
            Some("launcher_reported"),
            false,
        )
        .await
        .expect("terminal anchor");
        let key_one = unique("envkey_one");
        sqlx::query(
            "INSERT INTO environment_keys \
                 (id, workspace_id, environment_id, key_prefix, key_hash, launch_request_id) \
             VALUES ($1, $2, $3, 'ma_env_one', $4, $5)",
        )
        .bind(&key_one)
        .bind(&ws)
        .bind(&env)
        .bind(hash_secret("ma_env_one"))
        .bind(&key_launch)
        .execute(store.pool())
        .await
        .expect("first launch key");
        let duplicate_key = sqlx::query(
            "INSERT INTO environment_keys \
                 (id, workspace_id, environment_id, key_prefix, key_hash, launch_request_id) \
             VALUES ($1, $2, $3, 'ma_env_two', $4, $5)",
        )
        .bind(unique("envkey_two"))
        .bind(&ws)
        .bind(&env)
        .bind(hash_secret("ma_env_two"))
        .bind(&key_launch)
        .execute(store.pool())
        .await;
        assert_eq!(
            pg_code(&duplicate_key.expect_err("duplicate active key")).as_deref(),
            Some("23505")
        );

        // Both concurrent indexes exist valid; no index in the schema is INVALID.
        for index in [
            "environment_keys_active_launch_uniq",
            "environment_keys_launch_idx",
        ] {
            let valid: Option<bool> = sqlx::query_scalar(
                "SELECT i.indisvalid FROM pg_index i \
                 JOIN pg_class c ON c.oid = i.indexrelid \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = current_schema() AND c.relname = $1",
            )
            .bind(index)
            .fetch_optional(store.pool())
            .await
            .expect("index lookup");
            assert_eq!(valid, Some(true), "index {index} must exist and be valid");
        }
        let launch_indexes: Vec<String> = sqlx::query_scalar(
            "SELECT c.relname FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = current_schema() AND c.relkind = 'i' \
               AND c.relname = ANY($1) \
             ORDER BY c.relname",
        )
        .bind(vec![
            "environment_worker_launches_current_uniq",
            "environment_worker_launches_active_uniq",
            "environment_worker_launches_claim_idx",
            "environment_worker_launches_cleanup_idx",
            "environment_worker_launches_history_idx",
        ])
        .fetch_all(store.pool())
        .await
        .expect("launch indexes");
        assert_eq!(launch_indexes.len(), 5, "launch indexes missing: {launch_indexes:?}");

        let invalid_indexes: Vec<String> = sqlx::query_scalar(
            "SELECT c.relname FROM pg_index i \
             JOIN pg_class c ON c.oid = i.indexrelid \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = current_schema() AND NOT i.indisvalid",
        )
        .fetch_all(store.pool())
        .await
        .expect("invalid indexes");
        assert!(
            invalid_indexes.is_empty(),
            "invalid indexes after concurrent build: {invalid_indexes:?}"
        );

        // Auth function swap: appended column, old 3-column SELECT resolves, grants set.
        let result_text: String = sqlx::query_scalar(
            "SELECT pg_get_function_result(\
                 'runtide_authenticate_environment_key(bytea)'::regprocedure)",
        )
        .fetch_one(store.pool())
        .await
        .expect("function result");
        assert!(result_text.contains("launch_request_id"), "{result_text}");
        let swap_launch = unique("launch_swap_target");
        insert_raw_launch(
            &store,
            &ws,
            &env,
            &swap_launch,
            "failed",
            false,
            false,
            0,
            0,
            false,
            Some("launcher_reported"),
            false,
        )
        .await
        .expect("swap terminal anchor");
        let key_hash = hash_secret("ma_env_swap");
        sqlx::query(
            "INSERT INTO environment_keys \
                 (id, workspace_id, environment_id, key_prefix, key_hash, launch_request_id) \
             VALUES ($1, $2, $3, 'ma_env_swap', $4, $5)",
        )
        .bind(unique("envkey_swap"))
        .bind(&ws)
        .bind(&env)
        .bind(&key_hash)
        .bind(&swap_launch)
        .execute(store.pool())
        .await
        .expect("swap key");
        let four_columns: Vec<(String, String, String, Option<String>)> = sqlx::query_as(
            "SELECT id, workspace_id, environment_id, launch_request_id \
             FROM runtide_authenticate_environment_key($1)",
        )
        .bind(&key_hash)
        .fetch_all(store.pool())
        .await
        .expect("four-column auth");
        assert_eq!(four_columns.len(), 1);
        assert_eq!(four_columns[0].1, ws);
        assert_eq!(four_columns[0].2, env);
        assert_eq!(four_columns[0].3.as_deref(), Some(swap_launch.as_str()));
        let three_columns: Vec<(String, String, String)> = sqlx::query_as(
            "SELECT id, workspace_id, environment_id \
             FROM runtide_authenticate_environment_key($1)",
        )
        .bind(&key_hash)
        .fetch_all(store.pool())
        .await
        .expect("legacy three-column auth resolves");
        assert_eq!(three_columns.len(), 1);

        for function in [
            "runtide_authenticate_environment_key(bytea)",
            "runtide_worker_launch_queue_depth()",
        ] {
            let exists: bool = sqlx::query_scalar("SELECT to_regprocedure($1) IS NOT NULL")
                .bind(function)
                .fetch_one(store.pool())
                .await
                .expect("function exists");
            assert!(exists, "missing function {function}");
            let app_execute: bool = sqlx::query_scalar(
                "SELECT has_function_privilege(\
                     'runtide_app', $1, 'EXECUTE')",
            )
            .bind(function)
            .fetch_one(store.pool())
            .await
            .expect("app execute");
            assert!(app_execute, "runtide_app must execute {function}");
            let public_execute: bool = sqlx::query_scalar(
                "SELECT EXISTS ( \
                    SELECT 1 FROM pg_proc p \
                    CROSS JOIN LATERAL aclexplode(COALESCE(p.proacl, acldefault('f', p.proowner))) a \
                    WHERE p.oid = to_regprocedure($1) \
                      AND a.grantee = 0 AND a.privilege_type = 'EXECUTE')",
            )
            .bind(function)
            .fetch_one(store.pool())
            .await
            .expect("public execute");
            assert!(!public_execute, "PUBLIC must not execute {function}");
        }

        // Table grants for the three new tables plus the background
        // environment_keys sweep/retention grant.
        for (role, table, privilege, expected) in [
            ("runtide_app", "environment_worker_desired_state", "SELECT", true),
            ("runtide_app", "environment_worker_desired_state", "DELETE", true),
            ("runtide_app", "environment_worker_launches", "INSERT", true),
            ("runtide_app", "environment_worker_launches", "UPDATE", true),
            ("runtide_app", "workspace_rate_lane_windows", "DELETE", true),
            ("runtide_bg", "environment_worker_desired_state", "SELECT", false),
            ("runtide_bg", "environment_worker_launches", "SELECT", true),
            ("runtide_bg", "environment_worker_launches", "UPDATE", true),
            ("runtide_bg", "environment_worker_launches", "INSERT", false),
            ("runtide_bg", "environment_worker_launches", "DELETE", false),
            ("runtide_bg", "workspace_rate_lane_windows", "DELETE", true),
            ("runtide_bg", "workspace_rate_lane_windows", "SELECT", false),
            ("runtide_bg", "environment_keys", "SELECT", true),
            ("runtide_bg", "environment_keys", "UPDATE", true),
            ("runtide_bg", "environment_keys", "DELETE", true),
            ("runtide_bg", "environment_keys", "INSERT", false),
        ] {
            let actual: bool = sqlx::query_scalar(
                "SELECT has_table_privilege($1, $2, $3)",
            )
            .bind(role)
            .bind(table)
            .bind(privilege)
            .fetch_one(store.pool())
            .await
            .expect("table privilege");
            assert_eq!(actual, expected, "{role} {privilege} on {table}");
        }

        // Forced workspace RLS and the standard policy on every new table,
        // plus exactly the five launcher-plane policies by name.
        for table in [
            "environment_worker_desired_state",
            "environment_worker_launches",
            "workspace_rate_lane_windows",
        ] {
            let rls: (bool, bool) = sqlx::query_as(
                "SELECT c.relrowsecurity, c.relforcerowsecurity \
                 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = current_schema() AND c.relname = $1",
            )
            .bind(table)
            .fetch_one(store.pool())
            .await
            .expect("rls flags");
            assert!(rls.0 && rls.1, "{table} must force RLS");
            let policy: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_policies \
                 WHERE schemaname = current_schema() AND tablename = $1 \
                   AND policyname = $2",
            )
            .bind(table)
            .bind(format!("{table}_workspace_isolation"))
            .fetch_one(store.pool())
            .await
            .expect("workspace policy");
            assert_eq!(policy, 1, "{table} workspace policy");
        }
        let launcher_policies = [
            "environment_worker_launches_launcher_plane",
            "environment_worker_desired_state_launcher_plane",
            "environment_keys_launcher_plane",
            "environment_work_workers_launcher_plane",
            "audit_log_launcher_insert",
        ];
        let found: Vec<String> = sqlx::query_scalar(
            "SELECT policyname FROM pg_policies \
             WHERE schemaname = current_schema() AND policyname = ANY($1) \
             ORDER BY policyname",
        )
        .bind(launcher_policies.as_slice())
        .fetch_all(store.pool())
        .await
        .expect("launcher policies");
        let mut expected = launcher_policies
            .iter()
            .map(|name| (*name).to_owned())
            .collect::<Vec<_>>();
        expected.sort();
        assert_eq!(found, expected);
    })
    .await;
}

#[tokio::test]
async fn runtime_roles_execute_worker_launch_paths_with_real_grants() {
    with_store("runtide_wl_runtime_roles", |store| async move {
        let (ws, env) = new_workspace_environment(&store, "ws_wl_roles").await;
        put_running(&store, &ws, &env, "default").await;
        let claimed = claim_for(&store, &ws, &env, "launcher-a").await;
        let launch_id = claimed.launch.launch_request_id.clone();
        let issued = issue_credential(&store, "default", &launch_id, &claimed.lease_token)
            .await
            .expect("issue credential");
        let credential_id = issued.credential_id.clone();
        let expected_depth: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM environment_worker_launches \
             WHERE is_current AND state = 'requested'",
        )
        .fetch_one(store.pool())
        .await
        .expect("superuser queue depth");
        assert_eq!(expected_depth, 0);

        // runtide_app: Workspace-lane and launcher-lane new-table privileges,
        // as the actual runtime role (not a superuser or broader test role).
        let mut app_ws = store.pool().begin().await.expect("begin app workspace");
        sqlx::query("SELECT set_config('app.workspace_id', $1, true)")
            .bind(&ws)
            .execute(&mut *app_ws)
            .await
            .expect("workspace context");
        sqlx::query("SET LOCAL ROLE runtide_app")
            .execute(&mut *app_ws)
            .await
            .expect("set role app workspace");
        let app_visible: i64 =
            sqlx::query_scalar("SELECT count(*) FROM environment_worker_launches WHERE id = $1")
                .bind(&launch_id)
                .fetch_one(&mut *app_ws)
                .await
                .expect("app workspace launch read");
        assert_eq!(app_visible, 1);
        let app_updated =
            sqlx::query("UPDATE environment_worker_launches SET updated_at = now() WHERE id = $1")
                .bind(&launch_id)
                .execute(&mut *app_ws)
                .await
                .expect("app workspace launch update")
                .rows_affected();
        assert_eq!(app_updated, 1);
        let app_lane_insert = sqlx::query(
            "INSERT INTO workspace_rate_lane_windows \
             (workspace_id, lane, window_start, request_count) \
             VALUES ($1, 'worker_launch', now(), 1)",
        )
        .bind(&ws)
        .execute(&mut *app_ws)
        .await
        .expect("app workspace lane insert")
        .rows_affected();
        assert_eq!(app_lane_insert, 1);
        app_ws.rollback().await.expect("rollback app workspace");

        let mut app_lane = store.pool().begin().await.expect("begin app lane");
        sqlx::query("SELECT set_config('app.launcher_id', 'default', true)")
            .execute(&mut *app_lane)
            .await
            .expect("launcher context");
        sqlx::query("SET LOCAL ROLE runtide_app")
            .execute(&mut *app_lane)
            .await
            .expect("set role app lane");
        let launcher_visible: i64 =
            sqlx::query_scalar("SELECT count(*) FROM environment_worker_launches WHERE id = $1")
                .bind(&launch_id)
                .fetch_one(&mut *app_lane)
                .await
                .expect("app launcher launch read");
        assert_eq!(launcher_visible, 1);
        let desired_visible: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM environment_worker_desired_state \
             WHERE environment_id = $1",
        )
        .bind(&env)
        .fetch_one(&mut *app_lane)
        .await
        .expect("app launcher desired read");
        assert_eq!(desired_visible, 1);
        let queue_depth: i64 = sqlx::query_scalar("SELECT runtide_worker_launch_queue_depth()")
            .fetch_one(&mut *app_lane)
            .await
            .expect("app queue depth function");
        assert_eq!(queue_depth, expected_depth);
        app_lane.rollback().await.expect("rollback app lane");

        // runtide_bg: presence/cleanup sweep and retention grant on
        // environment_keys, plus launch SELECT/UPDATE, under workspace RLS.
        let mut bg = store.pool().begin().await.expect("begin bg");
        sqlx::query("SELECT set_config('app.workspace_id', $1, true)")
            .bind(&ws)
            .execute(&mut *bg)
            .await
            .expect("workspace context");
        sqlx::query("SET LOCAL ROLE runtide_bg")
            .execute(&mut *bg)
            .await
            .expect("set role bg");
        let bg_launches: i64 =
            sqlx::query_scalar("SELECT count(*) FROM environment_worker_launches WHERE id = $1")
                .bind(&launch_id)
                .fetch_one(&mut *bg)
                .await
                .expect("bg launch read");
        assert_eq!(bg_launches, 1);
        let bg_key_visible: i64 =
            sqlx::query_scalar("SELECT count(*) FROM environment_keys WHERE id = $1")
                .bind(&credential_id)
                .fetch_one(&mut *bg)
                .await
                .expect("bg key read");
        assert_eq!(bg_key_visible, 1);
        let bg_updated = sqlx::query(
            "UPDATE environment_keys SET revoked_at = now() \
             WHERE id = $1 AND workspace_id = $2",
        )
        .bind(&credential_id)
        .bind(&ws)
        .execute(&mut *bg)
        .await
        .expect("bg key update")
        .rows_affected();
        assert_eq!(bg_updated, 1);
        let bg_deleted =
            sqlx::query("DELETE FROM environment_keys WHERE id = $1 AND workspace_id = $2")
                .bind(&credential_id)
                .bind(&ws)
                .execute(&mut *bg)
                .await
                .expect("bg key delete")
                .rows_affected();
        assert_eq!(bg_deleted, 1);
        bg.rollback().await.expect("rollback bg");

        // runtide_bg's migration grants are narrow: no INSERT on launches or
        // environment_keys.
        let mut bg_launch_insert = store.pool().begin().await.expect("begin bg launch");
        sqlx::query("SELECT set_config('app.workspace_id', $1, true)")
            .bind(&ws)
            .execute(&mut *bg_launch_insert)
            .await
            .expect("workspace context");
        sqlx::query("SET LOCAL ROLE runtide_bg")
            .execute(&mut *bg_launch_insert)
            .await
            .expect("set role bg launch");
        let launch_err = sqlx::query(
            "INSERT INTO environment_worker_launches \
             (id, workspace_id, environment_id, revision, profile, state) \
             VALUES ($1, $2, $3, 1, 'default', 'requested')",
        )
        .bind(unique("launch_bg"))
        .bind(&ws)
        .bind(&env)
        .execute(&mut *bg_launch_insert)
        .await
        .expect_err("bg launch insert must be denied");
        assert_eq!(pg_code(&launch_err).as_deref(), Some("42501"));
        bg_launch_insert
            .rollback()
            .await
            .expect("rollback bg launch");

        let mut bg_key_insert = store.pool().begin().await.expect("begin bg key");
        sqlx::query("SELECT set_config('app.workspace_id', $1, true)")
            .bind(&ws)
            .execute(&mut *bg_key_insert)
            .await
            .expect("workspace context");
        sqlx::query("SET LOCAL ROLE runtide_bg")
            .execute(&mut *bg_key_insert)
            .await
            .expect("set role bg key");
        let key_err = sqlx::query(
            "INSERT INTO environment_keys \
             (id, workspace_id, environment_id, key_prefix, key_hash) \
             VALUES ($1, $2, $3, 'ma_env_bg', $4)",
        )
        .bind(unique("envkey_bg"))
        .bind(&ws)
        .bind(&env)
        .bind(hash_secret("ma_env_bg"))
        .execute(&mut *bg_key_insert)
        .await
        .expect_err("bg key insert must be denied");
        assert_eq!(pg_code(&key_err).as_deref(), Some("42501"));
        bg_key_insert.rollback().await.expect("rollback bg key");
    })
    .await;
}
