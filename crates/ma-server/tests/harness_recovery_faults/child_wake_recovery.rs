// SPDX-License-Identifier: Apache-2.0

//! Child-run wake retry and persistent-failure recovery tests with injected
//! PostgreSQL fault triggers.

use super::wake_compensation::{
    arm_child_wake_fault, coordinator_session, crash_parent_on_child, disarm_wake_fault,
    drain_bounded, first_child_thread, run_for_thread,
};
use crate::{
    MockReply, MockRoute, count_type, data_of, event_rows, expire_harness_lease, runtime, text_at,
    with_env,
};
use serde_json::json;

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

/// A child wake that fails once is retried and the parent still parks on the
/// now-runnable child, then both settle.
#[tokio::test]
async fn parent_recovery_retries_child_wake_after_transient_failure() {
    with_env("runtide_wake_child_retry", |env| async move {
        let (session_id, child_agent, _env_id) = coordinator_session(&env).await?;
        let route = MockRoute::new(vec![
            MockReply::Tools {
                calls: vec![(
                    "send_to_agent".to_owned(),
                    json!({"agent_id": child_agent, "message": "work"}),
                )],
            },
            MockReply::Text("child-once".to_owned()),
            MockReply::Text("parent-recovered".to_owned()),
        ]);
        let harness = runtime(&env.store, &route, "retry-owner");
        ensure!(harness.run_once(Some(&env.workspace_id)).await?);
        let (primary, child) = first_child_thread(&env, &session_id).await?;
        crash_parent_on_child(&env, &session_id, &primary, &child).await?;
        arm_child_wake_fault(&env.store, &child, 1).await?;

        let claimed = harness
            .claim_runs(Some(&env.workspace_id), 1)
            .await?
            .into_iter()
            .next()
            .ok_or("expired parent lease must be claimable")?;
        ensure!(
            claimed.run.thread_id == primary,
            "only the crashed parent may be claimed first"
        );
        harness.run_claimed(claimed).await?;
        let attempts: i64 =
            sqlx::query_scalar("SELECT last_value FROM test_harness_wake_attempts_seq")
                .fetch_one(env.store.pool())
                .await?;
        ensure!(
            attempts == 2,
            "wake must fail once and succeed on retry, attempts={attempts}"
        );
        let child_runnable: bool = sqlx::query_scalar(
            "SELECT runnable FROM harness_runs WHERE workspace_id = $1 AND session_id = $2 \
             AND thread_id = $3 AND state = 'queued'",
        )
        .bind(&env.workspace_id)
        .bind(&session_id)
        .bind(&child)
        .fetch_one(env.store.pool())
        .await?;
        ensure!(
            child_runnable,
            "retried child wake must make the child run runnable"
        );
        let parent = run_for_thread(&env, &session_id, &primary).await?;
        ensure!(
            parent.state == "waiting_thread" && !parent.runnable && parent.lease_owner.is_none(),
            "parent must park only after the child wake succeeded: {parent:?}"
        );

        disarm_wake_fault(&env.store).await?;
        drain_bounded(&harness, &env.workspace_id).await?;
        let rows = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        let results = data_of(&rows, "agent.tool_result");
        let payload: serde_json::Value = serde_json::from_str(&text_at(results[0]))?;
        ensure!(
            results.len() == 1
                && payload["session_thread_id"] == child
                && payload["result"] == "child-once",
            "child result must settle on the parent: {results:?}"
        );
        ensure!(
            rows.iter()
                .any(|row| row.event_type == "agent.message"
                    && text_at(&row.data) == "parent-recovered"),
            "parent must complete after the child: {rows:?}"
        );
        env.cleanup_dir();
        Ok(())
    })
    .await;
}

/// A persistent child wake failure fails the recovery pass without parking the
/// parent; the run stays reclaimable and succeeds after the retry.
#[tokio::test]
async fn parent_recovery_failure_stays_reclaimable_instead_of_parking_forever() {
    with_env("runtide_wake_child_persistent", |env| async move {
        let (session_id, child_agent, _env_id) = coordinator_session(&env).await?;
        let route = MockRoute::new(vec![
            MockReply::Tools {
                calls: vec![(
                    "send_to_agent".to_owned(),
                    json!({"agent_id": child_agent, "message": "work"}),
                )],
            },
            MockReply::Text("child-later".to_owned()),
            MockReply::Text("parent-later".to_owned()),
        ]);
        let harness = runtime(&env.store, &route, "failing-owner");
        ensure!(harness.run_once(Some(&env.workspace_id)).await?);
        let (primary, child) = first_child_thread(&env, &session_id).await?;
        crash_parent_on_child(&env, &session_id, &primary, &child).await?;
        arm_child_wake_fault(&env.store, &child, 1_000_000).await?;

        let claimed = harness
            .claim_runs(Some(&env.workspace_id), 1)
            .await?
            .into_iter()
            .next()
            .ok_or("expired parent lease must be claimable")?;
        ensure!(claimed.run.thread_id == primary);
        let error = harness
            .run_claimed(claimed)
            .await
            .expect_err("persistent child wake failure must fail the recovery pass");
        ensure!(
            !error.to_string().is_empty(),
            "recovery error must be visible"
        );
        let attempts: i64 =
            sqlx::query_scalar("SELECT last_value FROM test_harness_wake_attempts_seq")
                .fetch_one(env.store.pool())
                .await?;
        ensure!(
            attempts == 3,
            "child wake retries must be bounded to three attempts, attempts={attempts}"
        );
        let parent = run_for_thread(&env, &session_id, &primary).await?;
        ensure!(
            parent.state == "running" && !parent.runnable,
            "failed recovery must not park the parent: {parent:?}"
        );
        ensure!(
            parent.lease_owner.as_deref() == Some("failing-owner"),
            "failed recovery keeps the lease until it expires: {parent:?}"
        );
        let child_runnable: bool = sqlx::query_scalar(
            "SELECT runnable FROM harness_runs WHERE workspace_id = $1 AND session_id = $2 \
             AND thread_id = $3 AND state = 'queued'",
        )
        .bind(&env.workspace_id)
        .bind(&session_id)
        .bind(&child)
        .fetch_one(env.store.pool())
        .await?;
        ensure!(
            !child_runnable,
            "failed wake leaves the child queued but not runnable"
        );
        let rows = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            count_type(&rows, "agent.tool_result") == 0,
            "failed recovery must not settle the delegation: {rows:?}"
        );

        disarm_wake_fault(&env.store).await?;
        expire_harness_lease(&env.store, &parent.id).await?;
        ensure!(
            harness.run_once(Some(&env.workspace_id)).await?,
            "expired failed recovery must be claimable again"
        );
        let parent = run_for_thread(&env, &session_id, &primary).await?;
        ensure!(
            parent.state == "waiting_thread" && parent.lease_owner.is_none(),
            "retry must park the parent once the child wake succeeds: {parent:?}"
        );
        let child_runnable: bool = sqlx::query_scalar(
            "SELECT runnable FROM harness_runs WHERE workspace_id = $1 AND session_id = $2 \
             AND thread_id = $3 AND state = 'queued'",
        )
        .bind(&env.workspace_id)
        .bind(&session_id)
        .bind(&child)
        .fetch_one(env.store.pool())
        .await?;
        ensure!(child_runnable, "retried recovery must wake the child");
        drain_bounded(&harness, &env.workspace_id).await?;
        let rows = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        let results = data_of(&rows, "agent.tool_result");
        let payload: serde_json::Value = serde_json::from_str(&text_at(results[0]))?;
        ensure!(
            results.len() == 1
                && payload["session_thread_id"] == child
                && payload["result"] == "child-later",
            "parent must settle the child result: {results:?}"
        );
        ensure!(
            rows.iter().any(
                |row| row.event_type == "agent.message" && text_at(&row.data) == "parent-later"
            ),
            "parent must finish after recovery: {rows:?}"
        );
        env.cleanup_dir();
        Ok(())
    })
    .await;
}
