// SPDX-License-Identifier: Apache-2.0

//! Set-based retention candidate discovery honors per-workspace retention
//! overrides, including shorter-than-default windows, and skips workspaces
//! without eligible work.

use ma_store::Store;
use serde_json::json;

use crate::connect_migrated;
use crate::create_session;
use crate::seed_agent_and_environment;
use crate::support::access::SharedAccessFixture;
use crate::support::db::{create_temp_database, database_url, drop_temp_database, unique};

async fn set_overrides(
    store: &Store,
    workspace_id: &str,
    overrides: serde_json::Value,
) -> Result<(), String> {
    sqlx::query("UPDATE workspaces SET retention_overrides = $2 WHERE id = $1")
        .bind(workspace_id)
        .bind(overrides)
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;
    Ok(())
}

async fn count(store: &Store, sql: &str, workspace_id: &str, marker: &str) -> Result<i64, String> {
    sqlx::query_scalar(sql)
        .bind(workspace_id)
        .bind(marker)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())
}

#[tokio::test]
async fn retention_candidates_honor_per_workspace_overrides() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_retention_candidates").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let ws_default = unique("ws_cand_default");
        let ws_override = unique("ws_cand_override");
        let ws_short = unique("ws_cand_short");
        for workspace_id in [&ws_default, &ws_override, &ws_short] {
            store
                .bootstrap_workspace(
                    workspace_id,
                    &unique("key_cand"),
                    workspace_id,
                    true,
                )
                .await
                .map_err(|error| error.to_string())?;
        }
        set_overrides(
            &store,
            &ws_override,
            json!({
                "environment_work_worker_days": 60,
                "audit_log_days": 365,
                "session_events_days": 60,
                "session_metadata_days": 200
            }),
        )
        .await?;
        set_overrides(
            &store,
            &ws_short,
            json!({"session_events_days": 5, "session_metadata_days": 5}),
        )
        .await?;

        for workspace_id in [&ws_default, &ws_override] {
            let (_agent_id, env_id) =
                seed_agent_and_environment(&store, workspace_id).await;
            sqlx::query(
                "INSERT INTO environment_work_workers \
                 (workspace_id, environment_id, worker_id, last_polled_at) \
                 VALUES ($1, $2, $3, now() - interval '40 days')",
            )
            .bind(workspace_id)
            .bind(&env_id)
            .bind(unique("wrk_cand"))
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
            sqlx::query(
                "INSERT INTO audit_log (workspace_id, actor, action, outcome, created_at) \
                 VALUES ($1, 'test', 'legacy.candidate', 'success', \
                         now() - interval '200 days')",
            )
            .bind(workspace_id)
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        }

        let (agent_short, env_short) = seed_agent_and_environment(&store, &ws_short).await;
        let session_short = create_session(&store, &ws_short, &agent_short, &env_short).await;
        let access = SharedAccessFixture::new(&ws_short, "test");
        store
            .authorized_archive_session(&access.as_access(), &session_short)
            .await
            .map_err(|error| error.to_string())?;
        sqlx::query(
            "UPDATE sessions SET archived_at = now() - interval '10 days' \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(&ws_short)
        .bind(&session_short)
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;

        let sweep = store
            .sweep_retention(100)
            .await
            .map_err(|error| error.to_string())?;
        if sweep.work_workers_deleted != 1
            || sweep.audit_rows_deleted != 1
            || sweep.event_tombstones != 1
            || sweep.session_tombstones != 1
        {
            return Err(format!(
                "candidate discovery must only sweep expired workspaces under their overrides: {sweep:?}"
            ));
        }

        let default_workers: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM environment_work_workers WHERE workspace_id = $1",
        )
        .bind(&ws_default)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        let override_workers: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM environment_work_workers WHERE workspace_id = $1",
        )
        .bind(&ws_override)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        let default_audit = count(
            &store,
            "SELECT count(*) FROM audit_log \
             WHERE workspace_id = $1 AND action = $2",
            &ws_default,
            "legacy.candidate",
        )
        .await?;
        let override_audit = count(
            &store,
            "SELECT count(*) FROM audit_log \
             WHERE workspace_id = $1 AND action = $2",
            &ws_override,
            "legacy.candidate",
        )
        .await?;
        let short_tombstones: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM deletion_tombstones \
             WHERE workspace_id = $1 AND status = 'pending'",
        )
        .bind(&ws_short)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        let override_tombstones: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM deletion_tombstones WHERE workspace_id = $1",
        )
        .bind(&ws_override)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if (default_workers, override_workers, default_audit, override_audit) != (0, 1, 0, 1)
            || short_tombstones != 2
            || override_tombstones != 0
        {
            return Err(format!(
                "unexpected retention results: workers=({default_workers},{override_workers}) \
                 audit=({default_audit},{override_audit}) \
                 short_tombstones={short_tombstones} override_tombstones={override_tombstones}"
            ));
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("retention candidate overrides");
}
