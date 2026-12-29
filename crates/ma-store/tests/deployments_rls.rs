// SPDX-License-Identifier: Apache-2.0

//! Deployment table row-level security tests under a non-privileged
//! application role. Requires `MA_DATABASE_URL` and a fresh temporary database.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

use ma_store::Store;

#[path = "../../../tests/support/mod.rs"]
mod support;

use support::db::{create_temp_database, database_url, drop_temp_database, unique};
use support::rls;

async fn connect_migrated(url: &str) -> Result<Store, String> {
    support::db::connect_migrated(url)
        .await
        .map_err(|error| error.to_string())
}

#[tokio::test]
async fn deployment_tables_enforce_workspace_rls_under_application_role() {
    let base_url = database_url();
    let base_admin = Store::connect(&base_url).await.expect("base admin connect");
    rls::require_role_capability(&base_admin).await;
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_deployments_rls").await;
    let (role_name, role_password) = rls::role_identity("runtide_depl_app");
    let outcome = support::db::guard::<(), String, _>(async {
        let temp_admin = connect_migrated(&fresh_url).await?;
        rls::create_role(
            &temp_admin,
            &role_name,
            &role_password,
            "NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS",
        )
        .await?;
        let ws_a = unique("ws_depl_rls_a");
        let ws_b = unique("ws_depl_rls_b");
        for (workspace_id, name) in [(&ws_a, &ws_a), (&ws_b, &ws_b)] {
            sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $2)")
                .bind(workspace_id)
                .bind(name)
                .execute(temp_admin.pool())
                .await
                .map_err(|error| format!("seed workspace: {error}"))?;
        }
        for (workspace_id, agent_id, environment_id) in [
            (&ws_a, "agent_a", "env_a"),
            (&ws_b, "agent_b", "env_b"),
        ] {
            sqlx::query(
                "INSERT INTO agents (id, workspace_id, name, latest_version) \
                 VALUES ($1, $2, $1, 1)",
            )
            .bind(agent_id)
            .bind(workspace_id)
            .execute(temp_admin.pool())
            .await
            .map_err(|error| format!("seed agent: {error}"))?;
            sqlx::query(
                "INSERT INTO environments (id, workspace_id, name, config) \
                 VALUES ($1, $2, $1, '{\"type\":\"self_hosted\"}'::jsonb)",
            )
            .bind(environment_id)
            .bind(workspace_id)
            .execute(temp_admin.pool())
            .await
            .map_err(|error| format!("seed environment: {error}"))?;
        }
        temp_admin.pool().close().await;
        let app_store =
            rls::connect_role(&rls::role_url(&fresh_url, &role_name, &role_password)?).await?;

        let deploy_a = unique("depl_rls_a");
        let deploy_b = unique("depl_rls_b");
        let run_a = unique("drun_rls_a");
        app_store
            .with_workspace_context(ws_a.as_str(), async {
                sqlx::query(
                    "INSERT INTO deployments \
                     (id, workspace_id, name, agent_id, agent_version, environment_id, \
                      initial_events, resources, metadata) \
                     VALUES ($1, $2, 'a', 'agent_a', 1, 'env_a', '[]'::jsonb, '[]'::jsonb, '{}'::jsonb)",
                )
                .bind(&deploy_a)
                .bind(&ws_a)
                .execute(app_store.pool())
                .await?;
                sqlx::query(
                    "INSERT INTO deployment_resource_secrets \
                     (workspace_id, deployment_id, resource_index, token_nonce, token_ciphertext) \
                     VALUES ($1, $2, 0, '\\x01'::bytea, '\\x0203'::bytea)",
                )
                .bind(&ws_a)
                .bind(&deploy_a)
                .execute(app_store.pool())
                .await?;
                sqlx::query(
                    "INSERT INTO deployment_runs \
                     (id, workspace_id, deployment_id, agent_id, agent_version, trigger_type) \
                     VALUES ($1, $2, $3, 'agent_a', 1, 'manual')",
                )
                .bind(&run_a)
                .bind(&ws_a)
                .bind(&deploy_a)
                .execute(app_store.pool())
                .await?;
                Ok::<_, sqlx::Error>(())
            })
            .await
            .map_err(|error| format!("insert workspace A deployment rows: {error}"))?;

        app_store
            .with_workspace_context(ws_b.as_str(), async {
                sqlx::query(
                    "INSERT INTO deployments \
                     (id, workspace_id, name, agent_id, agent_version, environment_id, \
                      initial_events, resources, metadata) \
                     VALUES ($1, $2, 'b', 'agent_b', 1, 'env_b', '[]'::jsonb, '[]'::jsonb, '{}'::jsonb)",
                )
                .bind(&deploy_b)
                .bind(&ws_b)
                .execute(app_store.pool())
                .await?;
                Ok::<_, sqlx::Error>(())
            })
            .await
            .map_err(|error| format!("insert workspace B deployment: {error}"))?;

        let no_context: (i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM deployments), \
                    (SELECT count(*) FROM deployment_runs), \
                    (SELECT count(*) FROM deployment_resource_secrets)",
        )
        .fetch_one(app_store.pool())
        .await
        .map_err(|error| format!("no-context counts: {error}"))?;
        if no_context != (0, 0, 0) {
            return Err(format!("unset context must match no rows: {no_context:?}"));
        }

        let contexts: (i64, i64, i64) = app_store
            .with_workspace_context(ws_a.as_str(), async {
                let deployments: i64 = sqlx::query_scalar(
                    "SELECT count(*) FROM deployments WHERE workspace_id = $1",
                )
                .bind(&ws_a)
                .fetch_one(app_store.pool())
                .await?;
                let other_workspace: i64 = sqlx::query_scalar(
                    "SELECT count(*) FROM deployments WHERE workspace_id = $1",
                )
                .bind(&ws_b)
                .fetch_one(app_store.pool())
                .await?;
                let visible_other: i64 = sqlx::query_scalar(
                    "SELECT count(*) FROM deployments WHERE id = $1",
                )
                .bind(&deploy_b)
                .fetch_one(app_store.pool())
                .await?;
                Ok::<_, sqlx::Error>((deployments, other_workspace, visible_other))
            })
            .await
            .map_err(|error| format!("workspace A context counts: {error}"))?;
        if contexts != (1, 0, 0) {
            return Err(format!("unexpected workspace A visibility: {contexts:?}"));
        }

        let cross_workspace_insert = app_store
            .with_workspace_context(ws_a.as_str(), async {
                sqlx::query(
                    "INSERT INTO deployments \
                     (id, workspace_id, name, agent_id, agent_version, environment_id, \
                      initial_events, resources, metadata) \
                     VALUES ($1, $2, 'cross', 'agent_b', 1, 'env_b', '[]'::jsonb, '[]'::jsonb, '{}'::jsonb)",
                )
                .bind(unique("depl_cross"))
                .bind(&ws_b)
                .execute(app_store.pool())
                .await
            })
            .await
            .expect_err("cross-workspace deployment insert must fail RLS");
        if !rls::is_rls_violation(&cross_workspace_insert) {
            return Err(format!(
                "expected RLS violation for deployment insert, got {cross_workspace_insert:?}"
            ));
        }

        let cross_secret_insert = app_store
            .with_workspace_context(ws_b.as_str(), async {
                sqlx::query(
                    "INSERT INTO deployment_resource_secrets \
                     (workspace_id, deployment_id, resource_index, token_nonce, token_ciphertext) \
                     VALUES ($1, $2, 1, '\\x04'::bytea, '\\x0506'::bytea)",
                )
                .bind(&ws_a)
                .bind(&deploy_a)
                .execute(app_store.pool())
                .await
            })
            .await
            .expect_err("cross-workspace secret insert must fail RLS");
        if !rls::is_rls_violation(&cross_secret_insert) {
            return Err(format!(
                "expected RLS violation for secret insert, got {cross_secret_insert:?}"
            ));
        }

        let cross_run_insert = app_store
            .with_workspace_context(ws_b.as_str(), async {
                sqlx::query(
                    "INSERT INTO deployment_runs \
                     (id, workspace_id, deployment_id, agent_id, agent_version, trigger_type) \
                     VALUES ($1, $2, $3, 'agent_a', 1, 'manual')",
                )
                .bind(unique("drun_cross"))
                .bind(&ws_a)
                .bind(&deploy_a)
                .execute(app_store.pool())
                .await
            })
            .await
            .expect_err("cross-workspace run insert must fail RLS");
        if !rls::is_rls_violation(&cross_run_insert) {
            return Err(format!(
                "expected RLS violation for run insert, got {cross_run_insert:?}"
            ));
        }

        // Workspace B cannot update or see workspace A rows.
        let cross_update = app_store
            .with_workspace_context(ws_b.as_str(), async {
                sqlx::query("UPDATE deployments SET name = 'hacked' WHERE id = $1")
                    .bind(&deploy_a)
                    .execute(app_store.pool())
                    .await
            })
            .await
            .map_err(|error| format!("cross update: {error}"))?;
        if cross_update.rows_affected() != 0 {
            return Err("workspace B cross-updated workspace A deployment".to_owned());
        }
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    rls::drop_role(&base_admin, &role_name).await;
    outcome.expect("deployment RLS behavior");
}
