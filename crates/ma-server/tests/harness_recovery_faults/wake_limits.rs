// SPDX-License-Identifier: Apache-2.0

//! Compensation sweep bounds: bounded per-workspace batches, eventual wake of
//! every eligible run, and state-gated predicate branches.

use ma_api::ids::{IdPrefix, new_id};
use ma_store::harness::{WAKE_RUN_BATCH_LIMIT, WAKE_RUN_MAX_BATCHES_PER_WORKSPACE};
use serde_json::json;

use super::wake_compensation::{coordinator_session, first_child_thread};
use crate::{
    MockReply, MockRoute, builtin_toolset, create_agent, create_environment, create_session,
    runtime, with_env,
};

macro_rules! ensure {
    ($condition:expr) => {
        ensure!($condition, "assertion failed");
    };
    ($condition:expr, $($arg:tt)*) => {
        if !$condition {
            return Err(Box::<dyn std::error::Error>::from(format!($($arg)*)));
        }
    };
}

/// Seeds more actionable `waiting_worker` runs than one sweep tick can process
/// and verifies the per-tick cap, eventual convergence, and idempotence.
#[tokio::test]
async fn sweep_wakes_bounded_batches_and_eventually_all_eligible_runs() {
    with_env("runtide_wake_batch_limit", |env| async move {
        let agent_id = create_agent(&env.router, &env.admin_key, builtin_toolset()).await?;
        let env_id = create_environment(&env.router, &env.admin_key).await?;
        let session_id = create_session(&env.router, &env.admin_key, &agent_id, &env_id).await?;
        let (run_id, primary, work_id): (String, String, String) = sqlx::query_as(
            "SELECT hr.id, hr.thread_id, ew.id FROM harness_runs hr \
             JOIN environment_work ew \
               ON ew.workspace_id = hr.workspace_id AND ew.data_type = 'session' \
              AND ew.data_id = hr.session_id \
             WHERE hr.workspace_id = $1 AND hr.session_id = $2 \
               AND hr.state NOT IN ('completed', 'cancelled', 'failed') LIMIT 1",
        )
        .bind(&env.workspace_id)
        .bind(&session_id)
        .fetch_one(env.store.pool())
        .await?;
        sqlx::query(
            "UPDATE harness_runs SET state = 'completed', runnable = false, completed_at = now() \
             WHERE id = $1",
        )
        .bind(&run_id)
        .execute(env.store.pool())
        .await?;
        sqlx::query(
            "UPDATE environment_work SET state = 'stopped', stopped_at = now() WHERE id = $1",
        )
        .bind(&work_id)
        .execute(env.store.pool())
        .await?;

        let max_per_tick = u64::try_from(WAKE_RUN_BATCH_LIMIT).unwrap_or(u64::MAX)
            * u64::try_from(WAKE_RUN_MAX_BATCHES_PER_WORKSPACE).unwrap_or(u64::MAX);
        let total = max_per_tick + 50;
        let total_i64 = i64::try_from(total)?;
        sqlx::query(
            "INSERT INTO session_threads \
             (id, workspace_id, session_id, parent_thread_id, spawn_tool_use_id, spawn_seq, \
              status, agent_snapshot) \
             SELECT 'thr_batch_' || g, $1, $2, $3, 'toolu_spawn_batch_' || g, g, 'idle', \
                    '{}'::jsonb \
             FROM generate_series(1, $4::bigint) g",
        )
        .bind(&env.workspace_id)
        .bind(&session_id)
        .bind(&primary)
        .bind(total_i64)
        .execute(env.store.pool())
        .await?;
        sqlx::query(
            "INSERT INTO harness_runs \
             (id, workspace_id, session_id, thread_id, state, runnable) \
             SELECT 'hrun_batch_' || g, $1, $2, 'thr_batch_' || g, 'waiting_worker', false \
             FROM generate_series(1, $3::bigint) g",
        )
        .bind(&env.workspace_id)
        .bind(&session_id)
        .bind(total_i64)
        .execute(env.store.pool())
        .await?;
        sqlx::query(
            "INSERT INTO harness_tool_calls \
             (tool_use_id, workspace_id, session_id, thread_id, run_id, family, name, state, \
              work_id, claim_generation) \
             SELECT 'toolu_batch_' || g, $1, $2, 'thr_batch_' || g, 'hrun_batch_' || g, \
                    'builtin', 'bash', 'dispatched', $3, 0 \
             FROM generate_series(1, $4::bigint) g",
        )
        .bind(&env.workspace_id)
        .bind(&session_id)
        .bind(&work_id)
        .bind(total_i64)
        .execute(env.store.pool())
        .await?;

        let first = env
            .store
            .wake_expired_worker_runs(Some(&env.workspace_id))
            .await?;
        ensure!(
            first == max_per_tick,
            "one tick must stop at the batch cap: {first} vs {max_per_tick}"
        );
        let woken: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM harness_runs WHERE workspace_id = $1 AND session_id = $2 \
             AND thread_id LIKE 'thr_batch_%' AND runnable = true",
        )
        .bind(&env.workspace_id)
        .bind(&session_id)
        .fetch_one(env.store.pool())
        .await?;
        ensure!(
            u64::try_from(woken)? == max_per_tick,
            "first tick must wake exactly the capped rows: {woken}"
        );

        let second = env
            .store
            .wake_expired_worker_runs(Some(&env.workspace_id))
            .await?;
        ensure!(
            second == total - max_per_tick,
            "second tick must wake the remaining rows: {second}"
        );
        let remaining: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM harness_runs WHERE workspace_id = $1 AND session_id = $2 \
             AND thread_id LIKE 'thr_batch_%' AND runnable = false",
        )
        .bind(&env.workspace_id)
        .bind(&session_id)
        .fetch_one(env.store.pool())
        .await?;
        ensure!(
            remaining == 0,
            "all eligible rows must be woken: {remaining}"
        );
        ensure!(
            env.store
                .wake_expired_worker_runs(Some(&env.workspace_id))
                .await?
                == 0,
            "repeated sweep must be idempotent"
        );
        env.cleanup_dir();
        Ok(())
    })
    .await;
}

/// A delegated child parked in `idle` `requires_action` keeps the parent
/// parked; terminating the child makes the parent actionable.
#[tokio::test]
async fn waiting_thread_stays_parked_while_child_requires_action() {
    with_env("runtide_wake_child_requires_action", |env| async move {
        let (session_id, child_agent, _env_id) = coordinator_session(&env).await?;
        let route = MockRoute::new(vec![MockReply::Tools {
            calls: vec![(
                "delegate_to_agent".to_owned(),
                json!({"agent_id": child_agent, "message": "work"}),
            )],
        }]);
        let harness = runtime(&env.store, &route, "requires-action-sweep");
        ensure!(harness.run_once(Some(&env.workspace_id)).await?);
        let (primary, child) = first_child_thread(&env, &session_id).await?;
        let parent_id: String = sqlx::query_scalar(
            "SELECT id FROM harness_runs WHERE workspace_id = $1 AND session_id = $2 \
             AND thread_id = $3 AND state NOT IN ('completed', 'cancelled', 'failed')",
        )
        .bind(&env.workspace_id)
        .bind(&session_id)
        .bind(&primary)
        .fetch_one(env.store.pool())
        .await?;
        sqlx::query(
            "UPDATE harness_runs SET state = 'completed', runnable = false, completed_at = now() \
             WHERE workspace_id = $1 AND session_id = $2 AND thread_id = $3 \
               AND state NOT IN ('completed', 'cancelled', 'failed')",
        )
        .bind(&env.workspace_id)
        .bind(&session_id)
        .bind(&child)
        .execute(env.store.pool())
        .await?;
        sqlx::query(
            "UPDATE session_threads SET status = 'idle', stop_reason = $4 \
             WHERE workspace_id = $1 AND session_id = $2 AND id = $3",
        )
        .bind(&env.workspace_id)
        .bind(&session_id)
        .bind(&child)
        .bind(json!({"type": "requires_action"}))
        .execute(env.store.pool())
        .await?;
        sqlx::query("UPDATE harness_runs SET runnable = false, wake_reason = NULL WHERE id = $1")
            .bind(&parent_id)
            .execute(env.store.pool())
            .await?;

        ensure!(
            env.store
                .wake_expired_worker_runs(Some(&env.workspace_id))
                .await?
                == 0,
            "idle requires_action child must keep the parent parked"
        );
        let parent_runnable: bool =
            sqlx::query_scalar("SELECT runnable FROM harness_runs WHERE id = $1")
                .bind(&parent_id)
                .fetch_one(env.store.pool())
                .await?;
        ensure!(!parent_runnable, "parent must still be parked");

        sqlx::query(
            "UPDATE session_threads SET status = 'terminated', stop_reason = NULL \
             WHERE workspace_id = $1 AND session_id = $2 AND id = $3",
        )
        .bind(&env.workspace_id)
        .bind(&session_id)
        .bind(&child)
        .execute(env.store.pool())
        .await?;
        ensure!(
            env.store
                .wake_expired_worker_runs(Some(&env.workspace_id))
                .await?
                == 1,
            "terminated child must make the parent actionable"
        );
        let parent_runnable: bool =
            sqlx::query_scalar("SELECT runnable FROM harness_runs WHERE id = $1")
                .bind(&parent_id)
                .fetch_one(env.store.pool())
                .await?;
        ensure!(
            parent_runnable,
            "parent must be woken after child termination"
        );
        env.cleanup_dir();
        Ok(())
    })
    .await;
}

/// A custom-result event on a `waiting_worker` run must not be woken or
/// mislabelled by the custom-result branch; state gating keeps it parked.
#[tokio::test]
async fn waiting_worker_is_not_woken_by_custom_result_branch() {
    with_env("runtide_wake_custom_state_gate", |env| async move {
        let agent_id = create_agent(&env.router, &env.admin_key, builtin_toolset()).await?;
        let env_id = create_environment(&env.router, &env.admin_key).await?;
        let session_id = create_session(&env.router, &env.admin_key, &agent_id, &env_id).await?;
        let (run_id, thread_id): (String, String) = sqlx::query_as(
            "SELECT id, thread_id FROM harness_runs WHERE workspace_id = $1 AND session_id = $2 \
             AND state NOT IN ('completed', 'cancelled', 'failed') LIMIT 1",
        )
        .bind(&env.workspace_id)
        .bind(&session_id)
        .fetch_one(env.store.pool())
        .await?;
        let work = env
            .store
            .ensure_harness_work(&env.workspace_id, &session_id, &env_id)
            .await?
            .ok_or("session work must exist")?;
        sqlx::query(
            "UPDATE harness_runs SET state = 'waiting_worker', runnable = false, \
                 lease_owner = NULL, lease_expires_at = NULL, wake_reason = NULL WHERE id = $1",
        )
        .bind(&run_id)
        .execute(env.store.pool())
        .await?;
        sqlx::query(
            "INSERT INTO harness_tool_calls \
             (tool_use_id, workspace_id, session_id, thread_id, run_id, family, name, state, \
              work_id, claim_generation) \
             VALUES ('toolu_custom_gate', $1, $2, $3, $4, 'custom', 'lookup', \
                     'waiting_custom_result', $5, 0)",
        )
        .bind(&env.workspace_id)
        .bind(&session_id)
        .bind(&thread_id)
        .bind(&run_id)
        .bind(&work.id)
        .execute(env.store.pool())
        .await?;
        let event_id = new_id(IdPrefix::Event);
        sqlx::query(
            "INSERT INTO session_events \
             (workspace_id, session_id, seq, id, thread_id, type, data, primary_visible) \
             SELECT $1, $2, COALESCE(MAX(seq), 0) + 1, $3, $4, 'user.custom_tool_result', \
                    $5, true \
             FROM session_events WHERE workspace_id = $1 AND session_id = $2",
        )
        .bind(&env.workspace_id)
        .bind(&session_id)
        .bind(&event_id)
        .bind(&thread_id)
        .bind(json!({
            "type": "user.custom_tool_result",
            "id": event_id,
            "custom_tool_use_id": "toolu_custom_gate",
            "content": [{"type": "text", "text": "custom-output"}]
        }))
        .execute(env.store.pool())
        .await?;

        ensure!(
            env.store
                .wake_expired_worker_runs(Some(&env.workspace_id))
                .await?
                == 0,
            "custom result branch must not wake a waiting_worker run"
        );
        let (runnable, wake_reason): (bool, Option<String>) =
            sqlx::query_as("SELECT runnable, wake_reason FROM harness_runs WHERE id = $1")
                .bind(&run_id)
                .fetch_one(env.store.pool())
                .await?;
        ensure!(
            !runnable && wake_reason.is_none(),
            "waiting_worker must stay parked: {runnable} {wake_reason:?}"
        );
        env.cleanup_dir();
        Ok(())
    })
    .await;
}
