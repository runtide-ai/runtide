// SPDX-License-Identifier: Apache-2.0

//! Queue auxiliary and terminal work retention behavior against real Postgres:
//! threshold edges, state preservation, bounded oldest-first batches,
//! idempotent repeats, per-workspace policy overrides, and forced-RLS scope.

use ma_store::Store;
use serde_json::json;

use super::connect_migrated;
use super::create_session;
use super::seed_agent_and_environment;
use super::support::db::{create_temp_database, database_url, drop_temp_database, unique};

pub(super) async fn fresh_session_without_work(
    store: &Store,
    workspace_id: &str,
    agent_id: &str,
    env_id: &str,
) -> Result<String, String> {
    let session_id = create_session(store, workspace_id, agent_id, env_id).await;
    sqlx::query("DELETE FROM environment_work WHERE workspace_id = $1 AND data_id = $2")
        .bind(workspace_id)
        .bind(&session_id)
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;
    Ok(session_id)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn insert_work(
    store: &Store,
    workspace_id: &str,
    env_id: &str,
    session_id: &str,
    work_id: &str,
    state: &str,
    stopped_days_ago: Option<f64>,
    fallback_days_ago: f64,
) -> Result<(), String> {
    sqlx::query(
        "INSERT INTO environment_work \
         (id, workspace_id, environment_id, data_type, data_id, state, \
          stopped_at, created_at, updated_at) \
         VALUES ($1, $2, $3, 'session', $4, $5, \
                 CASE WHEN $6::double precision IS NULL THEN NULL \
                      ELSE now() - ($6::double precision * interval '1 day') END, \
                 now() - (COALESCE($6, $7)::double precision * interval '1 day'), \
                 now() - (COALESCE($6, $7)::double precision * interval '1 day'))",
    )
    .bind(work_id)
    .bind(workspace_id)
    .bind(env_id)
    .bind(session_id)
    .bind(state)
    .bind(stopped_days_ago)
    .bind(fallback_days_ago)
    .execute(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    Ok(())
}

pub(super) async fn insert_token(
    store: &Store,
    workspace_id: &str,
    session_id: &str,
    work_id: &str,
    token_id: &str,
    revoked_days_ago: Option<f64>,
    created_days_ago: f64,
) -> Result<(), String> {
    sqlx::query(
        "INSERT INTO session_tokens \
         (id, workspace_id, session_id, work_id, claim_generation, token_hash, \
          revoked_at, created_at) \
         VALUES ($1, $2, $3, $4, 1, $5, \
                 CASE WHEN $6::double precision IS NULL THEN NULL \
                      ELSE now() - ($6::double precision * interval '1 day') END, \
                 now() - ($7::double precision * interval '1 day'))",
    )
    .bind(token_id)
    .bind(workspace_id)
    .bind(session_id)
    .bind(work_id)
    .bind(format!("hash_{token_id}").into_bytes())
    .bind(revoked_days_ago)
    .bind(created_days_ago)
    .execute(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    Ok(())
}

pub(super) async fn insert_worker(
    store: &Store,
    workspace_id: &str,
    env_id: &str,
    worker_id: &str,
    polled_days_ago: f64,
) -> Result<(), String> {
    sqlx::query(
        "INSERT INTO environment_work_workers \
         (workspace_id, environment_id, worker_id, last_polled_at) \
         VALUES ($1, $2, $3, now() - ($4::double precision * interval '1 day'))",
    )
    .bind(workspace_id)
    .bind(env_id)
    .bind(worker_id)
    .bind(polled_days_ago)
    .execute(store.pool())
    .await
    .map_err(|error| error.to_string())?;
    Ok(())
}

async fn id_exists(store: &Store, table: &str, id_column: &str, id: &str) -> Result<bool, String> {
    let sql = format!("SELECT EXISTS (SELECT 1 FROM {table} WHERE {id_column} = $1)");
    sqlx::query_scalar(&sql)
        .bind(id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())
}

async fn worker_exists(store: &Store, workspace_id: &str, worker_id: &str) -> Result<bool, String> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM environment_work_workers \
         WHERE workspace_id = $1 AND worker_id = $2)",
    )
    .bind(workspace_id)
    .bind(worker_id)
    .fetch_one(store.pool())
    .await
    .map_err(|error| error.to_string())
}

#[tokio::test]
async fn work_retention_prunes_only_expired_auxiliary_and_terminal_rows() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_work_retention").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace_id = unique("ws_work_retention");
        store
            .bootstrap_workspace(
                &workspace_id,
                &unique("key_work_retention"),
                &workspace_id,
                true,
            )
            .await
            .map_err(|error| error.to_string())?;
        let (agent_id, env_id) = seed_agent_and_environment(&store, &workspace_id).await;
        let terminal_session =
            fresh_session_without_work(&store, &workspace_id, &agent_id, &env_id).await?;
        let queued_session =
            fresh_session_without_work(&store, &workspace_id, &agent_id, &env_id).await?;
        let starting_session =
            fresh_session_without_work(&store, &workspace_id, &agent_id, &env_id).await?;
        let active_session =
            fresh_session_without_work(&store, &workspace_id, &agent_id, &env_id).await?;
        let stopping_session =
            fresh_session_without_work(&store, &workspace_id, &agent_id, &env_id).await?;

        // Workers: default retention is 7 days after last poll.
        insert_worker(&store, &workspace_id, &env_id, "worker-old", 8.0).await?;
        insert_worker(&store, &workspace_id, &env_id, "worker-recent", 6.0).await?;

        // Terminal work: default retention is 30 days after stop; null
        // stopped_at falls back to updated_at.
        insert_work(
            &store,
            &workspace_id,
            &env_id,
            &terminal_session,
            "work_stopped_old",
            "stopped",
            Some(40.0),
            40.0,
        )
        .await?;
        insert_work(
            &store,
            &workspace_id,
            &env_id,
            &terminal_session,
            "work_stopped_recent",
            "stopped",
            Some(10.0),
            10.0,
        )
        .await?;
        insert_work(
            &store,
            &workspace_id,
            &env_id,
            &terminal_session,
            "work_stopped_null_old",
            "stopped",
            None,
            40.0,
        )
        .await?;

        // Non-terminal work is never deleted regardless of age.
        insert_work(
            &store,
            &workspace_id,
            &env_id,
            &queued_session,
            "work_queued_old",
            "queued",
            None,
            200.0,
        )
        .await?;
        insert_work(
            &store,
            &workspace_id,
            &env_id,
            &starting_session,
            "work_starting_old",
            "starting",
            None,
            200.0,
        )
        .await?;
        insert_work(
            &store,
            &workspace_id,
            &env_id,
            &active_session,
            "work_active_old",
            "active",
            None,
            200.0,
        )
        .await?;
        insert_work(
            &store,
            &workspace_id,
            &env_id,
            &stopping_session,
            "work_stopping_old",
            "stopping",
            None,
            200.0,
        )
        .await?;

        // Session tokens: default retention is 7 days for revoked tokens on
        // terminal work; non-terminal work tokens are never deleted.
        insert_token(
            &store,
            &workspace_id,
            &terminal_session,
            "work_stopped_recent",
            "tok_recent_revoked_old",
            Some(10.0),
            11.0,
        )
        .await?;
        insert_token(
            &store,
            &workspace_id,
            &terminal_session,
            "work_stopped_recent",
            "tok_recent_revoked_recent",
            Some(1.0),
            11.0,
        )
        .await?;
        insert_token(
            &store,
            &workspace_id,
            &terminal_session,
            "work_stopped_recent",
            "tok_recent_unrevoked_old",
            None,
            10.0,
        )
        .await?;
        insert_token(
            &store,
            &workspace_id,
            &terminal_session,
            "work_stopped_null_old",
            "tok_cascade_with_work",
            Some(1.0),
            1.0,
        )
        .await?;
        insert_token(
            &store,
            &workspace_id,
            &active_session,
            "work_active_old",
            "tok_active",
            Some(40.0),
            41.0,
        )
        .await?;
        insert_token(
            &store,
            &workspace_id,
            &queued_session,
            "work_queued_old",
            "tok_queued",
            Some(40.0),
            41.0,
        )
        .await?;
        insert_token(
            &store,
            &workspace_id,
            &starting_session,
            "work_starting_old",
            "tok_starting",
            None,
            40.0,
        )
        .await?;
        insert_token(
            &store,
            &workspace_id,
            &stopping_session,
            "work_stopping_old",
            "tok_stopping",
            Some(40.0),
            41.0,
        )
        .await?;

        let sweep = store
            .sweep_retention(100)
            .await
            .map_err(|error| error.to_string())?;
        if sweep.work_workers_deleted != 1
            || sweep.session_tokens_deleted != 2
            || sweep.terminal_work_deleted != 2
            || sweep.event_tombstones != 0
            || sweep.session_tombstones != 0
            || sweep.is_empty()
        {
            return Err(format!("unexpected work retention sweep: {sweep:?}"));
        }

        if worker_exists(&store, &workspace_id, "worker-old").await?
            || !worker_exists(&store, &workspace_id, "worker-recent").await?
        {
            return Err("idle worker retention boundary is wrong".to_owned());
        }
        for id in ["work_stopped_old", "work_stopped_null_old"] {
            if id_exists(&store, "environment_work", "id", id).await? {
                return Err(format!("expired terminal work {id} was kept"));
            }
        }
        for id in [
            "work_stopped_recent",
            "work_queued_old",
            "work_starting_old",
            "work_active_old",
            "work_stopping_old",
        ] {
            if !id_exists(&store, "environment_work", "id", id).await? {
                return Err(format!("retained work {id} was deleted"));
            }
        }
        for id in [
            "tok_recent_revoked_old",
            "tok_recent_unrevoked_old",
            "tok_cascade_with_work",
        ] {
            if id_exists(&store, "session_tokens", "id", id).await? {
                return Err(format!("expired terminal token {id} was kept"));
            }
        }
        for id in [
            "tok_recent_revoked_recent",
            "tok_active",
            "tok_queued",
            "tok_starting",
            "tok_stopping",
        ] {
            if !id_exists(&store, "session_tokens", "id", id).await? {
                return Err(format!("retained token {id} was deleted"));
            }
        }

        // Repeating the sweep is a no-op once the backlog is drained.
        let repeat = store
            .sweep_retention(100)
            .await
            .map_err(|error| error.to_string())?;
        if !repeat.is_empty() {
            return Err(format!("repeat sweep must be idempotent: {repeat:?}"));
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("work retention pruning");
}

#[tokio::test]
async fn work_retention_token_cleanup_skips_ineligible_rows_without_starvation() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_work_retention_starve").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace_id = unique("ws_work_starve");
        store
            .bootstrap_workspace(
                &workspace_id,
                &unique("key_work_starve"),
                &workspace_id,
                true,
            )
            .await
            .map_err(|error| error.to_string())?;
        let (agent_id, env_id) = seed_agent_and_environment(&store, &workspace_id).await;
        let session_id =
            fresh_session_without_work(&store, &workspace_id, &agent_id, &env_id).await?;

        // The older terminal work has only a recently revoked token, which
        // is within the token retention window and must stay untouched.
        insert_work(
            &store,
            &workspace_id,
            &env_id,
            &session_id,
            "work_blocker",
            "stopped",
            Some(12.0),
            12.0,
        )
        .await?;
        insert_token(
            &store,
            &workspace_id,
            &session_id,
            "work_blocker",
            "token_blocker",
            Some(1.0),
            13.0,
        )
        .await?;

        // A younger terminal work has an eligible token. A batch of one must
        // keep scanning past the blocker and make progress.
        insert_work(
            &store,
            &workspace_id,
            &env_id,
            &session_id,
            "work_ready",
            "stopped",
            Some(10.0),
            10.0,
        )
        .await?;
        insert_token(
            &store,
            &workspace_id,
            &session_id,
            "work_ready",
            "token_ready",
            Some(10.0),
            11.0,
        )
        .await?;

        let sweep = store
            .sweep_retention(1)
            .await
            .map_err(|error| error.to_string())?;
        if sweep.session_tokens_deleted != 1 || sweep.terminal_work_deleted != 0 {
            return Err(format!("unexpected starvation sweep result: {sweep:?}"));
        }
        if id_exists(&store, "session_tokens", "id", "token_ready").await? {
            return Err("eligible token behind an ineligible work was not deleted".to_owned());
        }
        if !id_exists(&store, "session_tokens", "id", "token_blocker").await?
            || !id_exists(&store, "environment_work", "id", "work_blocker").await?
            || !id_exists(&store, "environment_work", "id", "work_ready").await?
        {
            return Err("ineligible token or recent terminal work was deleted".to_owned());
        }
        let repeat = store
            .sweep_retention(1)
            .await
            .map_err(|error| error.to_string())?;
        if !repeat.is_empty() {
            return Err(format!("blocked work must not loop forever: {repeat:?}"));
        }

        // Drained steady state: backdating the blocker token makes it
        // eligible; one sweep clears it and later sweeps stay idle.
        sqlx::query(
            "UPDATE session_tokens SET revoked_at = now() - interval '10 days' \
             WHERE workspace_id = $1 AND id = 'token_blocker'",
        )
        .bind(&workspace_id)
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        let drained = store
            .sweep_retention(1)
            .await
            .map_err(|error| error.to_string())?;
        if drained.session_tokens_deleted != 1 {
            return Err(format!("drained token was not deleted: {drained:?}"));
        }
        let steady = store
            .sweep_retention(1)
            .await
            .map_err(|error| error.to_string())?;
        if !steady.is_empty() {
            return Err(format!("steady-state sweep must stay idle: {steady:?}"));
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("token cleanup starvation regression");
}

#[tokio::test]
async fn work_retention_enforces_batch_limit_and_workspace_policies() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_work_retention_batch").await;
    let outcome = crate::support::db::guard::<(), String, _>(async {
        let store = connect_migrated(&fresh_url).await?;
        let workspace_a = unique("ws_work_batch_a");
        let workspace_b = unique("ws_work_batch_b");
        for workspace_id in [&workspace_a, &workspace_b] {
            store
                .bootstrap_workspace(workspace_id, &unique("key_work_batch"), workspace_id, true)
                .await
                .map_err(|error| error.to_string())?;
        }
        let (agent_a, env_a) = seed_agent_and_environment(&store, &workspace_a).await;
        let session_a = fresh_session_without_work(&store, &workspace_a, &agent_a, &env_a).await?;

        let worker_ids = [
            "worker_old_0",
            "worker_old_1",
            "worker_old_2",
            "worker_old_3",
            "worker_old_4",
        ];
        for (index, worker_id) in worker_ids.iter().enumerate() {
            let age = 12.0 - f64::from(u32::try_from(index).map_err(|error| error.to_string())?);
            insert_worker(&store, &workspace_a, &env_a, worker_id, age).await?;
        }
        let token_ids = [
            "token_old_0",
            "token_old_1",
            "token_old_2",
            "token_old_3",
            "token_old_4",
        ];
        insert_work(
            &store,
            &workspace_a,
            &env_a,
            &session_a,
            "work_token_host",
            "stopped",
            Some(10.0),
            10.0,
        )
        .await?;
        for (index, token_id) in token_ids.iter().enumerate() {
            let age = 13.0 - f64::from(u32::try_from(index).map_err(|error| error.to_string())?);
            insert_token(
                &store,
                &workspace_a,
                &session_a,
                "work_token_host",
                token_id,
                Some(age),
                age + 1.0,
            )
            .await?;
        }
        let stopped_ids = [
            "work_old_0",
            "work_old_1",
            "work_old_2",
            "work_old_3",
            "work_old_4",
        ];
        for (index, work_id) in stopped_ids.iter().enumerate() {
            let age = 45.0 - f64::from(u32::try_from(index).map_err(|error| error.to_string())?);
            insert_work(
                &store,
                &workspace_a,
                &env_a,
                &session_a,
                work_id,
                "stopped",
                Some(age),
                age,
            )
            .await?;
        }

        // Each batch deletes at most the limit from each class, oldest first.
        for (step, expected) in [
            (0_u64, (2_u64, 2_u64, 2_u64)),
            (1, (2, 2, 2)),
            (2, (1, 1, 1)),
        ] {
            let sweep = store
                .sweep_retention(2)
                .await
                .map_err(|error| error.to_string())?;
            if (
                sweep.work_workers_deleted,
                sweep.session_tokens_deleted,
                sweep.terminal_work_deleted,
            ) != expected
            {
                return Err(format!("batch step {step} counts changed: {sweep:?}"));
            }
        }
        for worker_id in &worker_ids {
            if worker_exists(&store, &workspace_a, worker_id).await? {
                return Err(format!("bounded sweep kept expired worker {worker_id}"));
            }
        }
        for token_id in &token_ids {
            if id_exists(&store, "session_tokens", "id", token_id).await? {
                return Err(format!("bounded sweep kept expired token {token_id}"));
            }
        }
        for work_id in &stopped_ids {
            if id_exists(&store, "environment_work", "id", work_id).await? {
                return Err(format!("bounded sweep kept expired work {work_id}"));
            }
        }
        if !id_exists(&store, "environment_work", "id", "work_token_host").await? {
            return Err("recent terminal work host was deleted".to_owned());
        }
        let drained = store
            .sweep_retention(100)
            .await
            .map_err(|error| error.to_string())?;
        if !drained.is_empty() {
            return Err(format!("drained workspace must be empty: {drained:?}"));
        }

        // Invalid per-workspace overrides fall back to defaults; valid
        // overrides apply only to their own workspace.
        let (agent_b, env_b) = seed_agent_and_environment(&store, &workspace_b).await;
        let session_b = fresh_session_without_work(&store, &workspace_b, &agent_b, &env_b).await?;
        sqlx::query("UPDATE workspaces SET retention_overrides = $2 WHERE id = $1")
            .bind(&workspace_b)
            .bind(json!({
                "environment_work_worker_days": 0,
                "session_token_days": 0,
                "environment_work_days": 0
            }))
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        insert_worker(&store, &workspace_b, &env_b, "worker_invalid", 3.0).await?;
        insert_work(
            &store,
            &workspace_b,
            &env_b,
            &session_b,
            "work_invalid",
            "stopped",
            Some(3.0),
            3.0,
        )
        .await?;
        insert_token(
            &store,
            &workspace_b,
            &session_b,
            "work_invalid",
            "token_invalid",
            Some(3.0),
            4.0,
        )
        .await?;
        let fallback = store
            .sweep_retention(100)
            .await
            .map_err(|error| error.to_string())?;
        if !fallback.is_empty() {
            return Err(format!("invalid overrides must use defaults: {fallback:?}"));
        }
        if !worker_exists(&store, &workspace_b, "worker_invalid").await?
            || !id_exists(&store, "environment_work", "id", "work_invalid").await?
            || !id_exists(&store, "session_tokens", "id", "token_invalid").await?
        {
            return Err("invalid override fallback deleted default-retained rows".to_owned());
        }

        sqlx::query("UPDATE workspaces SET retention_overrides = $2 WHERE id = $1")
            .bind(&workspace_b)
            .bind(json!({
                "environment_work_worker_days": 1,
                "session_token_days": 1,
                "environment_work_days": 1
            }))
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        insert_worker(&store, &workspace_b, &env_b, "worker_recent_b", 0.5).await?;
        insert_work(
            &store,
            &workspace_b,
            &env_b,
            &session_b,
            "work_recent_b",
            "stopped",
            Some(0.5),
            0.5,
        )
        .await?;
        insert_token(
            &store,
            &workspace_b,
            &session_b,
            "work_recent_b",
            "token_recent_b",
            Some(0.5),
            1.0,
        )
        .await?;
        // Workspace A keeps 2-day-old rows under its default 7/30-day policy.
        insert_worker(&store, &workspace_a, &env_a, "worker_default_a", 2.0).await?;
        insert_work(
            &store,
            &workspace_a,
            &env_a,
            &session_a,
            "work_default_a",
            "stopped",
            Some(2.0),
            2.0,
        )
        .await?;
        insert_token(
            &store,
            &workspace_a,
            &session_a,
            "work_default_a",
            "token_default_a",
            Some(2.0),
            3.0,
        )
        .await?;

        let scoped = store
            .sweep_retention(100)
            .await
            .map_err(|error| error.to_string())?;
        if (
            scoped.work_workers_deleted,
            scoped.session_tokens_deleted,
            scoped.terminal_work_deleted,
        ) != (1, 1, 1)
        {
            return Err(format!("override sweep counts are wrong: {scoped:?}"));
        }
        if worker_exists(&store, &workspace_b, "worker_invalid").await?
            || id_exists(&store, "environment_work", "id", "work_invalid").await?
            || id_exists(&store, "session_tokens", "id", "token_invalid").await?
        {
            return Err("workspace B override did not delete its expired rows".to_owned());
        }
        if !worker_exists(&store, &workspace_b, "worker_recent_b").await?
            || !id_exists(&store, "environment_work", "id", "work_recent_b").await?
            || !id_exists(&store, "session_tokens", "id", "token_recent_b").await?
        {
            return Err("workspace B override deleted rows within its window".to_owned());
        }
        if !worker_exists(&store, &workspace_a, "worker_default_a").await?
            || !id_exists(&store, "environment_work", "id", "work_default_a").await?
            || !id_exists(&store, "session_tokens", "id", "token_default_a").await?
        {
            return Err("workspace B override leaked into workspace A defaults".to_owned());
        }
        Ok(())
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("work retention batch and policy overrides");
}
