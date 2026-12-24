// SPDX-License-Identifier: Apache-2.0

//! The durable wake compensation sweep runs per workspace, so a workspace
//! whose wake update fails never blocks the remaining workspaces.

use ma_api::ids::{IdPrefix, new_id};

use super::wake_compensation::{arm_session_wake_fault, disarm_wake_fault};
use crate::{
    Env, TestResult, builtin_toolset, create_agent, create_environment, create_session, with_env,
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

/// Seeds a non-runnable `waiting_worker` run whose dispatched work row is
/// already stopped, so the compensation predicate matches it.
async fn seed_stopped_waiting_worker(
    env: &Env,
    workspace_id: &str,
    key: &str,
) -> TestResult<String> {
    let agent_id = create_agent(&env.router, key, builtin_toolset()).await?;
    let env_id = create_environment(&env.router, key).await?;
    let session_id = create_session(&env.router, key, &agent_id, &env_id).await?;
    let (run_id, thread_id): (String, String) = sqlx::query_as(
        "SELECT id, thread_id FROM harness_runs WHERE workspace_id = $1 AND session_id = $2 \
         AND state NOT IN ('completed', 'cancelled', 'failed') LIMIT 1",
    )
    .bind(workspace_id)
    .bind(&session_id)
    .fetch_one(env.store.pool())
    .await?;
    let work = env
        .store
        .ensure_harness_work(workspace_id, &session_id, &env_id)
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
        "UPDATE environment_work SET state = 'stopping', \
             stop_requested_at = now() - interval '1 hour' \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(workspace_id)
    .bind(&work.id)
    .execute(env.store.pool())
    .await?;
    sqlx::query(
        "INSERT INTO harness_tool_calls \
         (tool_use_id, workspace_id, session_id, thread_id, run_id, family, name, state, work_id, claim_generation) \
         VALUES ($1, $2, $3, $4, $5, 'builtin', 'bash', 'dispatched', $6, 0)",
    )
    .bind(format!("toolu_iso_{run_id}"))
    .bind(workspace_id)
    .bind(&session_id)
    .bind(&thread_id)
    .bind(&run_id)
    .bind(&work.id)
    .execute(env.store.pool())
    .await?;
    Ok(session_id)
}

async fn run_runnable(env: &Env, workspace_id: &str, session_id: &str) -> TestResult<bool> {
    Ok(sqlx::query_scalar(
        "SELECT runnable FROM harness_runs WHERE workspace_id = $1 AND session_id = $2 \
         AND state = 'waiting_worker' LIMIT 1",
    )
    .bind(workspace_id)
    .bind(session_id)
    .fetch_one(env.store.pool())
    .await?)
}

#[tokio::test]
async fn sweep_isolates_workspace_failure_and_wakes_other_workspaces() {
    with_env("runtide_wake_workspace_isolation", |env| async move {
        let session_a =
            seed_stopped_waiting_worker(&env, &env.workspace_id, &env.admin_key).await?;
        let workspace_b = new_id(IdPrefix::Workspace);
        let (bootstrapped, issued) = env
            .store
            .bootstrap_workspace(&workspace_b, &new_id(IdPrefix::ApiKey), &workspace_b, true)
            .await?;
        ensure!(bootstrapped.id == workspace_b);
        let session_b = seed_stopped_waiting_worker(&env, &workspace_b, &issued.key).await?;

        arm_session_wake_fault(
            &env.store,
            &env.workspace_id,
            std::slice::from_ref(&session_a),
            false,
        )
        .await?;
        let woken = env.store.wake_expired_worker_runs(None).await?;
        ensure!(
            woken == 1,
            "workspace B must be woken while workspace A fails: {woken}"
        );
        ensure!(
            !run_runnable(&env, &env.workspace_id, &session_a).await?,
            "workspace A must stay parked after its failed sweep"
        );
        ensure!(
            run_runnable(&env, &workspace_b, &session_b).await?,
            "workspace B must be runnable"
        );

        disarm_wake_fault(&env.store).await?;
        let woken = env.store.wake_expired_worker_runs(None).await?;
        ensure!(
            woken == 1,
            "workspace A must wake on the next sweep: {woken}"
        );
        ensure!(
            run_runnable(&env, &env.workspace_id, &session_a).await?,
            "workspace A must be runnable after the retry"
        );
        ensure!(
            env.store.wake_expired_worker_runs(None).await? == 0,
            "repeated global sweep must be idempotent"
        );
        env.cleanup_dir();
        Ok(())
    })
    .await;
}
