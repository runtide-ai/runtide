// SPDX-License-Identifier: Apache-2.0

//! Queue retention cleanup under forced workspace RLS with a non-privileged
//! application role and per-workspace retention overrides.

use ma_store::Store;
use serde_json::json;

use super::connect_migrated;
use super::seed_agent_and_environment;
use super::support::db::{create_temp_database, database_url, drop_temp_database, unique};
use super::support::rls;
use super::work_retention::{fresh_session_without_work, insert_token, insert_work, insert_worker};

#[tokio::test]
async fn work_retention_runs_under_forced_rls_application_role() {
    let base_url = database_url();
    let base_admin = Store::connect(&base_url).await.expect("base admin connect");
    rls::require_role_capability(&base_admin).await;
    let (db_name, fresh_url) =
        create_temp_database(&base_admin, "runtide_work_retention_rls").await;
    let (role_name, role_password) = rls::role_identity("runtide_work_retention_app");
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let temp_admin = connect_migrated(&fresh_url).await?;
        rls::create_role(
            &temp_admin,
            &role_name,
            &role_password,
            "NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS",
        )
        .await?;
        let app_store =
            rls::connect_role(&rls::role_url(&fresh_url, &role_name, &role_password)?).await?;

        let ws_a = unique("ws_work_rls_a");
        let ws_b = unique("ws_work_rls_b");
        app_store
            .bootstrap_workspace(&ws_a, &unique("key_work_rls_a"), &ws_a, true)
            .await
            .map_err(|error| format!("bootstrap workspace A: {error}"))?;
        app_store
            .bootstrap_workspace(&ws_b, &unique("key_work_rls_b"), &ws_b, true)
            .await
            .map_err(|error| format!("bootstrap workspace B: {error}"))?;
        sqlx::query("UPDATE workspaces SET retention_overrides = $2 WHERE id = $1")
            .bind(&ws_b)
            .bind(json!({
                "environment_work_worker_days": 60,
                "session_token_days": 60,
                "environment_work_days": 60
            }))
            .execute(temp_admin.pool())
            .await
            .map_err(|error| error.to_string())?;

        let (agent_a, env_a) = seed_agent_and_environment(&temp_admin, &ws_a).await;
        let session_a = fresh_session_without_work(&temp_admin, &ws_a, &agent_a, &env_a).await?;
        insert_worker(&temp_admin, &ws_a, &env_a, "worker_a_old", 40.0).await?;
        insert_work(
            &temp_admin,
            &ws_a,
            &env_a,
            &session_a,
            "work_a_old",
            "stopped",
            Some(40.0),
            40.0,
        )
        .await?;
        insert_token(
            &temp_admin,
            &ws_a,
            &session_a,
            "work_a_old",
            "token_a_old",
            Some(40.0),
            41.0,
        )
        .await?;

        let (agent_b, env_b) = seed_agent_and_environment(&temp_admin, &ws_b).await;
        let session_b = fresh_session_without_work(&temp_admin, &ws_b, &agent_b, &env_b).await?;
        // Workspace B keeps 40-day-old rows under its 60-day override and
        // deletes 70-day-old rows.
        insert_worker(&temp_admin, &ws_b, &env_b, "worker_b_old", 40.0).await?;
        insert_work(
            &temp_admin,
            &ws_b,
            &env_b,
            &session_b,
            "work_b_old",
            "stopped",
            Some(40.0),
            40.0,
        )
        .await?;
        insert_token(
            &temp_admin,
            &ws_b,
            &session_b,
            "work_b_old",
            "token_b_old",
            Some(40.0),
            41.0,
        )
        .await?;
        insert_worker(&temp_admin, &ws_b, &env_b, "worker_b_older", 70.0).await?;
        insert_work(
            &temp_admin,
            &ws_b,
            &env_b,
            &session_b,
            "work_b_older",
            "stopped",
            Some(70.0),
            70.0,
        )
        .await?;
        insert_token(
            &temp_admin,
            &ws_b,
            &session_b,
            "work_b_older",
            "token_b_older",
            Some(70.0),
            71.0,
        )
        .await?;
        temp_admin.pool().close().await;

        let sweep = app_store
            .sweep_retention(100)
            .await
            .map_err(|error| format!("RLS-scoped retention sweep: {error}"))?;
        if (
            sweep.work_workers_deleted,
            sweep.session_tokens_deleted,
            sweep.terminal_work_deleted,
        ) != (2, 2, 2)
        {
            return Err(format!("RLS sweep counts are wrong: {sweep:?}"));
        }

        for (workspace_id, probe_workspace) in [(&ws_a, &ws_a), (&ws_b, &ws_b)] {
            let (workers, tokens, work) = app_store
                .with_workspace_context(workspace_id.as_str(), async {
                    let workers: i64 = sqlx::query_scalar(
                        "SELECT count(*) FROM environment_work_workers WHERE workspace_id = $1",
                    )
                    .bind(probe_workspace)
                    .fetch_one(app_store.pool())
                    .await
                    .map_err(|error| error.to_string())?;
                    let tokens: i64 = sqlx::query_scalar(
                        "SELECT count(*) FROM session_tokens WHERE workspace_id = $1",
                    )
                    .bind(probe_workspace)
                    .fetch_one(app_store.pool())
                    .await
                    .map_err(|error| error.to_string())?;
                    let work: i64 = sqlx::query_scalar(
                        "SELECT count(*) FROM environment_work WHERE workspace_id = $1",
                    )
                    .bind(probe_workspace)
                    .fetch_one(app_store.pool())
                    .await
                    .map_err(|error| error.to_string())?;
                    Ok::<_, String>((workers, tokens, work))
                })
                .await
                .map_err(|error| format!("workspace {workspace_id} counts: {error}"))?;
            let expected = if workspace_id == &ws_a {
                (0, 0, 0)
            } else {
                (1, 1, 1)
            };
            if (workers, tokens, work) != expected {
                return Err(format!(
                    "workspace {workspace_id} RLS retention counts: got {:?}",
                    (workers, tokens, work)
                ));
            }
        }
        Ok(())
    })
    .await;
    drop_temp_database(&base_admin, &db_name).await;
    rls::drop_role(&base_admin, &role_name).await;
    outcome.expect("work retention under forced RLS");
}
