// SPDX-License-Identifier: Apache-2.0

use ma_domain::WorkerDesiredState;
use ma_store::Store;

use super::super::support::db::{create_temp_database, database_url, drop_temp_database, unique};
use super::super::support::rls;
use super::*;

#[tokio::test]
async fn workspace_and_launcher_plane_rls_isolation_and_key_policy() {
    let base_url = database_url();
    let base_admin = Store::connect(&base_url).await.expect("base admin connect");
    rls::require_role_capability(&base_admin).await;
    ensure_runtime_roles(&base_admin).await;
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_wl_rls").await;
    let (role_name, role_password) = rls::role_identity("runtide_wl_rls_app");
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let temp_admin = super::super::connect_migrated(&fresh_url).await?;
        rls::create_role(
            &temp_admin,
            &role_name,
            &role_password,
            "NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS",
        )
        .await?;
        let app_store =
            rls::connect_role(&rls::role_url(&fresh_url, &role_name, &role_password)?).await?;

        let ws_a = new_workspace(&temp_admin, "ws_wl_rls_a").await;
        let ws_b = new_workspace(&temp_admin, "ws_wl_rls_b").await;
        let env_a = new_environment(&temp_admin, &ws_a).await;
        let env_b = new_environment(&temp_admin, &ws_b).await;
        let (agent_a, env_seed) =
            super::super::seed_agent_and_environment(&temp_admin, &ws_a).await;
        let session_id =
            super::super::create_session(&temp_admin, &ws_a, &agent_a, &env_seed).await;
        sqlx::query(
            "INSERT INTO workspace_rate_windows (workspace_id, window_start, request_count) \
             VALUES ($1, now(), 1)",
        )
        .bind(&ws_a)
        .execute(temp_admin.pool())
        .await
        .map_err(|error| error.to_string())?;
        let _ = session_id;

        put_desired(
            &temp_admin,
            &ws_a,
            &env_a,
            WorkerDesiredState::Running,
            Some("default"),
            &admission(),
        )
        .await
        .map_err(|error| error.to_string())?;
        put_desired(
            &temp_admin,
            &ws_b,
            &env_b,
            WorkerDesiredState::Running,
            Some("default"),
            &admission(),
        )
        .await
        .map_err(|error| error.to_string())?;
        let batch_a = claim(&temp_admin, "default", "launcher-a", 8, 32).await;
        let launch_a = batch_a
            .launches
            .iter()
            .find(|item| item.launch.workspace_id == ws_a)
            .expect("launch a");
        let launch_a_id = launch_a.launch.launch_request_id.clone();
        let launch_b_id = batch_a
            .launches
            .iter()
            .find(|item| item.launch.workspace_id == ws_b)
            .expect("launch b")
            .launch
            .launch_request_id
            .clone();
        let cred_a = issue_credential(&temp_admin, "default", &launch_a_id, &launch_a.lease_token)
            .await
            .map_err(|error| error.to_string())?;
        let manual_key_a = format!("envkey_{}", uuid::Uuid::now_v7().simple());
        temp_admin
            .create_environment_key(&ws_a, &env_a, &manual_key_a, "test:manual")
            .await
            .map_err(|error| error.to_string())?;
        let _ = temp_admin
            .poll_environment_work(&ws_a, &env_a, Some("manual-rls"), 5000)
            .await
            .map_err(|error| error.to_string())?;
        temp_admin
            .check_worker_launch_rate_limit(&ws_a, 5)
            .await
            .map_err(|error| error.to_string())?;

        // Without a workspace context the app role sees no workspace-owned rows.
        let blind: (i64, i64, i64, i64) = sqlx::query_as(
            "SELECT \
                 (SELECT count(*) FROM environment_worker_desired_state), \
                 (SELECT count(*) FROM environment_worker_launches), \
                 (SELECT count(*) FROM workspace_rate_lane_windows), \
                 (SELECT count(*) FROM environment_work_workers)",
        )
        .fetch_one(app_store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if blind != (0, 0, 0, 0) {
            return Err(format!("unset context must match no rows: {blind:?}"));
        }
        // A GUC-less transaction cannot see other workspaces through the workspace policy.
        for (own, foreign_launch, foreign_env) in
            [(&ws_a, &launch_b_id, &env_b), (&ws_b, &launch_a_id, &env_a)]
        {
            let (own_launches, foreign_hits, own_desired, foreign_desired): (i64, i64, i64, i64) =
                app_store
                    .with_workspace_context(own.as_str(), async {
                        let own_launches: i64 = sqlx::query_scalar(
                            "SELECT count(*) FROM environment_worker_launches \
                             WHERE workspace_id = $1",
                        )
                        .bind(own)
                        .fetch_one(app_store.pool())
                        .await?;
                        let foreign_hits: i64 = sqlx::query_scalar(
                            "SELECT count(*) FROM environment_worker_launches WHERE id = $1",
                        )
                        .bind(foreign_launch)
                        .fetch_one(app_store.pool())
                        .await?;
                        let own_desired: i64 = sqlx::query_scalar(
                            "SELECT count(*) FROM environment_worker_desired_state \
                             WHERE workspace_id = $1",
                        )
                        .bind(own)
                        .fetch_one(app_store.pool())
                        .await?;
                        let foreign_desired: i64 = sqlx::query_scalar(
                            "SELECT count(*) FROM environment_worker_desired_state \
                             WHERE environment_id = $1",
                        )
                        .bind(foreign_env)
                        .fetch_one(app_store.pool())
                        .await?;
                        Ok::<_, sqlx::Error>((
                            own_launches,
                            foreign_hits,
                            own_desired,
                            foreign_desired,
                        ))
                    })
                    .await
                    .map_err(|error| error.to_string())?;
            if own_launches != 1 || own_desired != 1 || foreign_hits != 0 || foreign_desired != 0 {
                return Err(format!(
                    "workspace {own} RLS mismatch: own={own_launches}/{own_desired} \
                     foreign={foreign_hits}/{foreign_desired}"
                ));
            }
        }

        let lane_a = app_store
            .with_workspace_context(ws_a.as_str(), async {
                sqlx::query_scalar::<_, i64>(
                    "SELECT count(*) FROM workspace_rate_lane_windows WHERE workspace_id = $1",
                )
                .bind(&ws_a)
                .fetch_one(app_store.pool())
                .await
            })
            .await
            .map_err(|error| error.to_string())?;
        let lane_b = app_store
            .with_workspace_context(ws_b.as_str(), async {
                sqlx::query_scalar::<_, i64>(
                    "SELECT count(*) FROM workspace_rate_lane_windows WHERE workspace_id = $1",
                )
                .bind(&ws_b)
                .fetch_one(app_store.pool())
                .await
            })
            .await
            .map_err(|error| error.to_string())?;
        if lane_a != 1 || lane_b != 0 {
            return Err(format!(
                "rate lane windows must be workspace isolated: a={lane_a} b={lane_b}"
            ));
        }

        // Launcher-plane GUC sees launch/desired/presence rows across Workspaces and
        // can write launch-bound credential rows only.
        let mut tx = app_store
            .begin_launcher_tx("default")
            .await
            .map_err(|error| error.to_string())?;
        let launches: i64 = sqlx::query_scalar("SELECT count(*) FROM environment_worker_launches")
            .fetch_one(&mut *tx)
            .await
            .map_err(|error| error.to_string())?;
        let desired: i64 =
            sqlx::query_scalar("SELECT count(*) FROM environment_worker_desired_state")
                .fetch_one(&mut *tx)
                .await
                .map_err(|error| error.to_string())?;
        let workers: i64 = sqlx::query_scalar("SELECT count(*) FROM environment_work_workers")
            .fetch_one(&mut *tx)
            .await
            .map_err(|error| error.to_string())?;
        if launches < 2 || desired < 2 || workers < 1 {
            return Err(format!(
                "launcher GUC must see launch rows across workspaces: \
                 launches={launches} desired={desired} workers={workers}"
            ));
        }
        // GUC transaction can insert audit_log but cannot read it.
        sqlx::query(
            "INSERT INTO audit_log \
                 (workspace_id, actor, action, outcome) \
             VALUES ($1, 'launcher:default', 'worker_launch.claimed', 'success')",
        )
        .bind(&ws_a)
        .execute(&mut *tx)
        .await
        .map_err(|error| format!("launcher audit insert: {error}"))?;
        let audit_visible: i64 = sqlx::query_scalar("SELECT count(*) FROM audit_log")
            .fetch_one(&mut *tx)
            .await
            .map_err(|error| error.to_string())?;
        if audit_visible != 0 {
            return Err(format!(
                "launcher GUC must not read audit rows: {audit_visible}"
            ));
        }
        // Launcher plane cannot read Workspace content or rate windows.
        let env_visible: i64 =
            sqlx::query_scalar("SELECT count(*) FROM environments WHERE id = $1")
                .bind(&env_a)
                .fetch_one(&mut *tx)
                .await
                .map_err(|error| error.to_string())?;
        let rate_visible: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM workspace_rate_windows WHERE workspace_id = $1",
        )
        .bind(&ws_a)
        .fetch_one(&mut *tx)
        .await
        .map_err(|error| error.to_string())?;
        if env_visible != 0 || rate_visible != 0 {
            return Err(format!(
                "launcher GUC must not read environments/rate windows: \
                 env={env_visible} rate={rate_visible}"
            ));
        }
        // Manual environment keys are invisible in both directions.
        let manual_visible: i64 =
            sqlx::query_scalar("SELECT count(*) FROM environment_keys WHERE id = $1")
                .bind(&manual_key_a)
                .fetch_one(&mut *tx)
                .await
                .map_err(|error| error.to_string())?;
        if manual_visible != 0 {
            return Err("launcher GUC must not see manual environment keys".to_owned());
        }
        let manual_revoked =
            sqlx::query("UPDATE environment_keys SET revoked_at = now() WHERE id = $1")
                .bind(&manual_key_a)
                .execute(&mut *tx)
                .await
                .map_err(|error| error.to_string())?
                .rows_affected();
        if manual_revoked != 0 {
            return Err("launcher GUC must not revoke manual environment keys".to_owned());
        }
        let launch_key_visible: i64 =
            sqlx::query_scalar("SELECT count(*) FROM environment_keys WHERE id = $1")
                .bind(&cred_a.credential_id)
                .fetch_one(&mut *tx)
                .await
                .map_err(|error| error.to_string())?;
        if launch_key_visible != 1 {
            return Err(format!(
                "launcher GUC must see launch-bound key: {launch_key_visible}"
            ));
        }
        let new_launch_key = format!("envkey_{}", uuid::Uuid::now_v7().simple());
        sqlx::query(
            "INSERT INTO environment_keys \
                 (id, workspace_id, environment_id, key_prefix, key_hash, launch_request_id) \
             VALUES ($1, $2, $3, 'ma_env_lane', $4, $5)",
        )
        .bind(&new_launch_key)
        .bind(&ws_b)
        .bind(&env_b)
        .bind(ma_store::identity::hash_secret("ma_env_lane"))
        .bind(&launch_b_id)
        .execute(&mut *tx)
        .await
        .map_err(|error| format!("launcher-bound key insert: {error}"))?;
        let revoked_rows =
            sqlx::query("UPDATE environment_keys SET revoked_at = now() WHERE id = $1")
                .bind(&new_launch_key)
                .execute(&mut *tx)
                .await
                .map_err(|error| error.to_string())?
                .rows_affected();
        if revoked_rows != 1 {
            return Err("launcher GUC must revoke launch-bound keys".to_owned());
        }
        tx.commit().await.map_err(|error| error.to_string())?;

        // Negative launcher-lane writes each run in a fresh GUC transaction so
        // an expected RLS error cannot abort later assertions.
        let manual_insert_tx = app_store
            .begin_launcher_tx("default")
            .await
            .map_err(|error| error.to_string())?;
        let mut manual_insert_tx = manual_insert_tx;
        let manual_insert = sqlx::query(
            "INSERT INTO environment_keys \
                 (id, workspace_id, environment_id, key_prefix, key_hash) \
             VALUES ($1, $2, $3, 'ma_env_manual', $4)",
        )
        .bind(unique("envkey_manual_guc"))
        .bind(&ws_a)
        .bind(&env_a)
        .bind(ma_store::identity::hash_secret("ma_env_manual_guc"))
        .execute(&mut *manual_insert_tx)
        .await;
        let _ = manual_insert_tx.rollback().await;
        match manual_insert {
            Err(error) if rls::is_rls_violation(&error) => {}
            other => {
                return Err(format!(
                    "launcher GUC manual key insert must fail RLS: {other:?}"
                ));
            }
        }
        // Presence table is read-only in the launcher lane.
        for (statement, must_error) in [
            (
                "INSERT INTO environment_work_workers \
                     (workspace_id, environment_id, worker_id, last_polled_at) \
                 VALUES ($1, $2, 'lane-w', now())",
                true,
            ),
            (
                "UPDATE environment_work_workers SET worker_type = 'x' \
                 WHERE workspace_id = $1 AND environment_id = $2",
                false,
            ),
            (
                "DELETE FROM environment_work_workers \
                 WHERE workspace_id = $1 AND environment_id = $2",
                false,
            ),
        ] {
            let mut negative_tx = app_store
                .begin_launcher_tx("default")
                .await
                .map_err(|error| error.to_string())?;
            let result = sqlx::query(statement)
                .bind(&ws_a)
                .bind(&env_a)
                .execute(&mut *negative_tx)
                .await;
            let _ = negative_tx.rollback().await;
            match result {
                Err(error) if rls::is_rls_violation(&error) => {}
                Ok(outcome) if !must_error && outcome.rows_affected() == 0 => {}
                other => {
                    return Err(format!(
                        "launcher GUC presence write must be refused: {other:?}"
                    ));
                }
            }
        }
        let presence_rows: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM environment_work_workers \
             WHERE workspace_id = $1 AND environment_id = $2 AND worker_id = 'manual-rls'",
        )
        .bind(&ws_a)
        .bind(&env_a)
        .fetch_one(temp_admin.pool())
        .await
        .map_err(|error| error.to_string())?;
        if presence_rows != 1 {
            return Err(format!(
                "launcher lane must not mutate presence rows: {presence_rows}"
            ));
        }
        // The GUC does not survive its transaction.
        let after_tx: i64 = sqlx::query_scalar("SELECT count(*) FROM environment_worker_launches")
            .fetch_one(app_store.pool())
            .await
            .map_err(|error| error.to_string())?;
        if after_tx != 0 {
            return Err(format!("launcher GUC leaked after commit: {after_tx}"));
        }
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    rls::drop_role(&base_admin, &role_name).await;
    outcome.expect("worker launch RLS");
}

#[test]
fn launcher_guc_setter_and_workspace_reads_are_confined() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let launcher_dir = root.join("worker_launch");
    let mut setter_hits = Vec::new();
    let mut launcher_read_hits = Vec::new();
    let probe_files = [
        "claim.rs",
        "report.rs",
        "credentials.rs",
        "snapshot.rs",
        "sweep.rs",
        "stats.rs",
    ];
    let mut stack = vec![root.clone()];
    let mut all_sources = Vec::new();
    while let Some(path) = stack.pop() {
        if path.is_dir() {
            for entry in std::fs::read_dir(&path).expect("read src dir") {
                stack.push(entry.expect("dir entry").path());
            }
            continue;
        }
        if path.extension().and_then(|value| value.to_str()) != Some("rs") {
            continue;
        }
        let content = std::fs::read_to_string(&path).expect("read source");
        if content.contains("set_config('app.launcher_id'") {
            setter_hits.push(path.clone());
        }
        let file_name = path.file_name().and_then(|value| value.to_str());
        if path.starts_with(&launcher_dir)
            && file_name.is_some_and(|name| probe_files.contains(&name))
            && (content.contains("FROM workspaces") || content.contains("FROM environments"))
        {
            launcher_read_hits.push(path.clone());
        }
        all_sources.push((path, content));
    }
    assert_eq!(
        setter_hits.len(),
        1,
        "app.launcher_id setter must live in exactly one helper: {setter_hits:?}"
    );
    assert!(
        setter_hits[0].ends_with("worker_launch/mod.rs"),
        "unexpected setter location {:?}",
        setter_hits[0]
    );
    assert!(
        launcher_read_hits.is_empty(),
        "launcher-lane source must not read workspaces/environments: {launcher_read_hits:?}"
    );
    assert!(!all_sources.is_empty());
}
