// SPDX-License-Identifier: Apache-2.0

//! Parked-run wake compensation, child wake retry failure injection, and
//! post-commit stop/reaper wake failure isolation.

use axum::http::StatusCode;
use ma_api::ids::{IdPrefix, new_id};
use ma_store::Store;
use serde_json::json;

use crate::{
    Auth, Env, MockReply, MockRoute, TestResult, auth_send, builtin_toolset, call_state,
    claim_work, confirmation_toolset, count_type, create_agent, create_env_key, create_environment,
    create_session, data_of, event_rows, expire_worker_heartbeat, field, post_session_events,
    run_row, runtime, session_row, text_at, with_env,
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

const UNKNOWN_TOOL_RESULT: &str = "Tool outcome unknown: operation may have committed; another attempt requires explicit authorization.";
const WAKE_FAULT_TRIGGER: &str = "test_harness_wake_fault";

/// Creates a coordinator agent with one child roster member and a session.
pub(super) async fn coordinator_session(env: &Env) -> TestResult<(String, String, String)> {
    let child_agent = create_agent(&env.router, &env.admin_key, json!([])).await?;
    let (status, coord) = auth_send(
        &env.router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&env.admin_key),
        Some(json!({
            "name": format!("coordinator-{}", new_id(IdPrefix::Agent)),
            "model": "claude-sonnet-4-6",
            "tools": [],
            "multiagent": {"type": "multiagent_20261001", "subagents": {"type": "enabled", "predefined_agents": [child_agent]}, "workflows": {"type": "disabled"}},
        })),
    )
    .await;
    ensure!(status == StatusCode::OK, "create coordinator: {coord}");
    let coordinator = coord["id"].as_str().expect("coordinator id").to_owned();
    let env_id = create_environment(&env.router, &env.admin_key).await?;
    let (status, session) = auth_send(
        &env.router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(&env.admin_key),
        Some(json!({
            "agent": coordinator,
            "environment_id": env_id,
            "initial_events": [{
                "type": "user.message",
                "content": [{"type": "text", "text": "delegate"}]
            }],
        })),
    )
    .await;
    ensure!(status == StatusCode::OK, "create session: {session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    Ok((session_id, child_agent, env_id))
}

pub(super) async fn first_child_thread(
    env: &Env,
    session_id: &str,
) -> TestResult<(String, String)> {
    let row: Option<(String, String)> = sqlx::query_as(
        "SELECT ( \
             SELECT id FROM session_threads \
             WHERE workspace_id = $1 AND session_id = $2 AND parent_thread_id IS NULL \
         ), ( \
             SELECT id FROM session_threads \
             WHERE workspace_id = $1 AND session_id = $2 AND parent_thread_id IS NOT NULL \
             ORDER BY spawn_seq ASC LIMIT 1 \
         )",
    )
    .bind(&env.workspace_id)
    .bind(session_id)
    .fetch_optional(env.store.pool())
    .await?;
    let (primary, child) = row.ok_or("session threads missing")?;
    ensure!(!primary.is_empty() && !child.is_empty(), "missing threads");
    Ok((primary, child))
}

/// Simulates a parent owner that died while parked on a child: the parent
/// lease expires and the child `runnable` flag is lost.
pub(super) async fn crash_parent_on_child(
    env: &Env,
    session_id: &str,
    primary: &str,
    child: &str,
) -> TestResult {
    sqlx::query(
        "UPDATE harness_runs \
         SET state = 'running', runnable = false, lease_owner = 'dead-parent', \
             lease_expires_at = now() - interval '1 second', wake_reason = NULL \
         WHERE workspace_id = $1 AND session_id = $2 AND thread_id = $3 \
           AND state NOT IN ('completed', 'cancelled', 'failed')",
    )
    .bind(&env.workspace_id)
    .bind(session_id)
    .bind(primary)
    .execute(env.store.pool())
    .await?;
    sqlx::query(
        "UPDATE harness_runs \
         SET state = 'queued', runnable = false, lease_owner = NULL, \
             lease_expires_at = NULL, wake_reason = NULL \
         WHERE workspace_id = $1 AND session_id = $2 AND thread_id = $3 \
           AND state NOT IN ('completed', 'cancelled', 'failed')",
    )
    .bind(&env.workspace_id)
    .bind(session_id)
    .bind(child)
    .execute(env.store.pool())
    .await?;
    Ok(())
}

/// Injects failures into the child-run wake update: the first `failures`
/// attempts raise via a non-transactional sequence, later attempts succeed.
pub(super) async fn arm_child_wake_fault(
    store: &Store,
    child_id: &str,
    failures: i64,
) -> TestResult {
    let function = format!(
        "CREATE OR REPLACE FUNCTION test_harness_wake_fault() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN \
           IF nextval('test_harness_wake_attempts_seq') <= {failures} THEN \
             RAISE EXCEPTION 'injected child wake failure'; \
           END IF; \
           RETURN NEW; \
         END $$"
    );
    let trigger = format!(
        "CREATE TRIGGER {WAKE_FAULT_TRIGGER} BEFORE UPDATE ON harness_runs \
         FOR EACH ROW WHEN (OLD.thread_id = '{child_id}' AND OLD.state = 'queued' \
                            AND OLD.runnable = false AND NEW.runnable = true) \
         EXECUTE FUNCTION test_harness_wake_fault()"
    );
    sqlx::query("CREATE SEQUENCE test_harness_wake_attempts_seq")
        .execute(store.pool())
        .await?;
    sqlx::query(&function).execute(store.pool()).await?;
    sqlx::query(&trigger).execute(store.pool()).await?;
    Ok(())
}

/// Injects a wake failure on harness runs for the listed sessions: either the
/// second update attempt only (batch isolation) or every attempt.
pub(super) async fn arm_session_wake_fault(
    store: &Store,
    workspace_id: &str,
    session_ids: &[String],
    fail_second_only: bool,
) -> TestResult {
    let function = if fail_second_only {
        "CREATE OR REPLACE FUNCTION test_harness_wake_fault() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN \
           IF nextval('test_harness_wake_attempts_seq') = 2 THEN \
             RAISE EXCEPTION 'injected session wake failure'; \
           END IF; \
           RETURN NEW; \
         END $$"
            .to_owned()
    } else {
        "CREATE OR REPLACE FUNCTION test_harness_wake_fault() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN \
           RAISE EXCEPTION 'injected session wake failure'; \
         END $$"
            .to_owned()
    };
    let quoted: String = session_ids
        .iter()
        .map(|id| format!("'{id}'"))
        .collect::<Vec<_>>()
        .join(", ");
    let trigger = format!(
        "CREATE TRIGGER {WAKE_FAULT_TRIGGER} BEFORE UPDATE ON harness_runs \
         FOR EACH ROW WHEN (OLD.workspace_id = '{workspace_id}' \
                            AND OLD.session_id IN ({quoted})) \
         EXECUTE FUNCTION test_harness_wake_fault()"
    );
    sqlx::query("CREATE SEQUENCE test_harness_wake_attempts_seq")
        .execute(store.pool())
        .await?;
    sqlx::query(&function).execute(store.pool()).await?;
    sqlx::query(&trigger).execute(store.pool()).await?;
    Ok(())
}

pub(super) async fn disarm_wake_fault(store: &Store) -> TestResult {
    sqlx::query(&format!(
        "DROP TRIGGER IF EXISTS {WAKE_FAULT_TRIGGER} ON harness_runs"
    ))
    .execute(store.pool())
    .await?;
    sqlx::query("DROP FUNCTION IF EXISTS test_harness_wake_fault()")
        .execute(store.pool())
        .await?;
    sqlx::query("DROP SEQUENCE IF EXISTS test_harness_wake_attempts_seq")
        .execute(store.pool())
        .await?;
    Ok(())
}

pub(super) async fn drain_bounded(
    harness: &ma_server::harness::HarnessRuntime,
    workspace_id: &str,
) -> TestResult {
    let mut passes = 0;
    while harness.run_once(Some(workspace_id)).await? {
        passes += 1;
        ensure!(passes <= 6, "run loop must terminate");
    }
    Ok(())
}

/// Loads the active run for one thread (parent and child runs can share a
/// creation timestamp inside the spawning commit).
pub(super) async fn run_for_thread(
    env: &Env,
    session_id: &str,
    thread_id: &str,
) -> TestResult<crate::RunRow> {
    let (id, state, runnable, lease_owner): (String, String, bool, Option<String>) =
        sqlx::query_as(
            "SELECT id, state, runnable, lease_owner FROM harness_runs \
             WHERE workspace_id = $1 AND session_id = $2 AND thread_id = $3 \
             ORDER BY created_at DESC, id DESC LIMIT 1",
        )
        .bind(&env.workspace_id)
        .bind(session_id)
        .bind(thread_id)
        .fetch_one(env.store.pool())
        .await?;
    Ok(crate::RunRow {
        id,
        state,
        runnable,
        lease_owner,
    })
}

/// A live worker claim stays parked; an expired one is woken and settled.
#[tokio::test]
async fn sweep_wakes_expired_waiting_worker_and_settles_unknown_result() {
    with_env("runtide_wake_worker", |env| async move {
        let agent_id = create_agent(&env.router, &env.admin_key, builtin_toolset()).await?;
        let env_id = create_environment(&env.router, &env.admin_key).await?;
        let env_key = create_env_key(&env.router, &env.admin_key, &env_id).await?;
        let session_id = create_session(&env.router, &env.admin_key, &agent_id, &env_id).await?;
        let route = MockRoute::new(vec![
            MockReply::Tool {
                name: "bash".to_owned(),
                input: json!({"command": "echo hi"}),
            },
            MockReply::Text("worker-done".to_owned()),
        ]);
        let harness = runtime(&env.store, &route, "worker-sweep");
        ensure!(harness.run_once(Some(&env.workspace_id)).await?);
        let rows = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        let tool_use_id = field(data_of(&rows, "agent.tool_use")[0], "id");
        let (work_id, _token) = claim_work(&env.router, &env_key, &env_id).await?;
        let parked = run_row(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            parked.state == "waiting_worker" && !parked.runnable && parked.lease_owner.is_none(),
            "dispatch must park on the worker: {parked:?}"
        );

        let live = env
            .store
            .wake_expired_worker_runs(Some(&env.workspace_id))
            .await?;
        ensure!(live == 0, "live worker heartbeat must not be woken: {live}");
        ensure!(
            !run_row(&env.store, &env.workspace_id, &session_id)
                .await?
                .runnable,
            "live waiting_worker must stay parked"
        );

        expire_worker_heartbeat(&env.store, &work_id).await?;
        let woken = env
            .store
            .wake_expired_worker_runs(Some(&env.workspace_id))
            .await?;
        ensure!(woken == 1, "expired worker claim must wake once: {woken}");
        let woken_run = run_row(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            woken_run.state == "waiting_worker" && woken_run.runnable,
            "expired waiting_worker must become runnable: {woken_run:?}"
        );
        let repeated = env
            .store
            .wake_expired_worker_runs(Some(&env.workspace_id))
            .await?;
        ensure!(
            repeated == 0,
            "repeated sweep must be idempotent: {repeated}"
        );

        ensure!(harness.run_once(Some(&env.workspace_id)).await?);
        let rows = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        let results = data_of(&rows, "agent.tool_result");
        ensure!(
            results.len() == 1 && text_at(results[0]) == UNKNOWN_TOOL_RESULT,
            "expired worker call must settle as unknown: {results:?}"
        );
        ensure!(
            count_type(&rows, "agent.message") == 1
                && text_at(data_of(&rows, "agent.message")[0]) == "worker-done",
            "settled turn must continue: {rows:?}"
        );
        let (state, result_id) = call_state(&env.store, &tool_use_id).await?;
        ensure!(
            state == "completed" && result_id.is_some(),
            "settled call must complete: {state} {result_id:?}"
        );
        let (status, stop_reason) = session_row(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            status == "idle" && stop_reason == Some(json!({"type": "end_turn"})),
            "settled session must reach idle/end_turn: {status} {stop_reason:?}"
        );
        ensure!(
            env.store
                .wake_expired_worker_runs(Some(&env.workspace_id))
                .await?
                == 0,
            "completed run must not be woken"
        );
        env.cleanup_dir();
        Ok(())
    })
    .await;
}

/// A waiting_thread parent is skipped while its child is active, then woken
/// once the child is terminal and settled from durable child state.
#[tokio::test]
async fn sweep_wakes_waiting_thread_after_child_terminal_and_settles_child_result() {
    with_env("runtide_wake_thread", |env| async move {
        let (session_id, child_agent, _env_id) = coordinator_session(&env).await?;
        let route = MockRoute::new(vec![
            MockReply::Tools {
                calls: vec![(
                    "send_to_agent".to_owned(),
                    json!({"agent_id": child_agent, "message": "work"}),
                )],
            },
            MockReply::Text("child result".to_owned()),
            MockReply::Text("parent done".to_owned()),
        ]);
        let harness = runtime(&env.store, &route, "thread-sweep");
        ensure!(harness.run_once(Some(&env.workspace_id)).await?);
        let (primary, child) = first_child_thread(&env, &session_id).await?;
        let parked = run_for_thread(&env, &session_id, &primary).await?;
        ensure!(
            parked.state == "waiting_thread" && !parked.runnable && parked.lease_owner.is_none(),
            "parent must park on the active child: {parked:?}"
        );
        let active = env
            .store
            .wake_expired_worker_runs(Some(&env.workspace_id))
            .await?;
        ensure!(
            active == 0,
            "an active child must keep waiting_thread parked: {active}"
        );

        ensure!(harness.run_once(Some(&env.workspace_id)).await?);
        let child_run: String = sqlx::query_scalar(
            "SELECT state FROM harness_runs WHERE workspace_id = $1 AND session_id = $2 \
             AND thread_id = $3 AND state NOT IN ('completed', 'cancelled', 'failed') \
             LIMIT 1",
        )
        .bind(&env.workspace_id)
        .bind(&session_id)
        .bind(&child)
        .fetch_optional(env.store.pool())
        .await?
        .unwrap_or_default();
        ensure!(
            child_run.is_empty(),
            "child run must be terminal after its reply: {child_run}"
        );
        let parent = run_for_thread(&env, &session_id, &primary).await?;
        ensure!(
            parent.state == "waiting_thread",
            "completed child leaves parent parked waiting_thread: {parent:?}"
        );
        // Simulate the child-completion wake being lost.
        sqlx::query(
            "UPDATE harness_runs SET runnable = false, wake_reason = NULL \
             WHERE id = $1",
        )
        .bind(&parent.id)
        .execute(env.store.pool())
        .await?;
        let woken = env
            .store
            .wake_expired_worker_runs(Some(&env.workspace_id))
            .await?;
        ensure!(
            woken == 1,
            "terminal children must wake the waiting_thread parent: {woken}"
        );
        ensure!(
            run_for_thread(&env, &session_id, &primary).await?.runnable,
            "waiting_thread parent must become runnable"
        );
        ensure!(
            env.store
                .wake_expired_worker_runs(Some(&env.workspace_id))
                .await?
                == 0,
            "repeated sweep must be idempotent"
        );

        ensure!(harness.run_once(Some(&env.workspace_id)).await?);
        let rows = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        let results = data_of(&rows, "agent.tool_result");
        let payload: serde_json::Value = serde_json::from_str(&text_at(results[0]))?;
        ensure!(
            results.len() == 1
                && payload["result"] == "child result"
                && results[0]["is_error"] == json!(false),
            "parent must settle the child result from durable state: {results:?}"
        );
        ensure!(
            rows.iter().any(|row| row.event_type == "agent.message"
                && text_at(&row.data) == "parent done"),
            "parent must finish its turn: {rows:?}"
        );
        let (status, stop_reason) = session_row(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            status == "idle" && stop_reason == Some(json!({"type": "end_turn"})),
            "parent session must reach idle/end_turn: {status} {stop_reason:?}"
        );
        env.cleanup_dir();
        Ok(())
    })
    .await;
}

/// A waiting_custom_result call whose durable result event exists but whose
/// wake was lost is woken and settled exactly once.
#[tokio::test]
async fn sweep_wakes_waiting_custom_tool_with_durable_result() {
    with_env("runtide_wake_custom", |env| async move {
        let agent_id = create_agent(&env.router, &env.admin_key, confirmation_toolset()).await?;
        let env_id = create_environment(&env.router, &env.admin_key).await?;
        let session_id = create_session(&env.router, &env.admin_key, &agent_id, &env_id).await?;
        let route = MockRoute::new(vec![
            MockReply::Tool {
                name: "lookup".to_owned(),
                input: json!({"q": "x"}),
            },
            MockReply::Text("custom-done".to_owned()),
        ]);
        let harness = runtime(&env.store, &route, "custom-sweep");
        ensure!(harness.run_once(Some(&env.workspace_id)).await?);
        let rows = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        let tool_use_id = field(data_of(&rows, "agent.custom_tool_use")[0], "id");
        let (call, _) = call_state(&env.store, &tool_use_id).await?;
        ensure!(
            call == "waiting_custom_result",
            "custom call must wait for its result: {call}"
        );
        let parked = run_row(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            parked.state == "waiting_custom_tool" && !parked.runnable,
            "custom wait must park the run: {parked:?}"
        );

        post_session_events(
            &env.router,
            Auth::ApiKey(&env.admin_key),
            &session_id,
            json!([{
                "type": "user.custom_tool_result",
                "custom_tool_use_id": tool_use_id,
                "content": [{"type": "text", "text": "custom-output"}]
            }]),
        )
        .await?;
        // Simulate the result wake being lost after the event was persisted.
        sqlx::query("UPDATE harness_runs SET runnable = false, wake_reason = NULL WHERE id = $1")
            .bind(&parked.id)
            .execute(env.store.pool())
            .await?;
        let woken = env
            .store
            .wake_expired_worker_runs(Some(&env.workspace_id))
            .await?;
        ensure!(
            woken == 1,
            "durable custom result must wake the parked run: {woken}"
        );
        ensure!(
            env.store
                .wake_expired_worker_runs(Some(&env.workspace_id))
                .await?
                == 0,
            "repeated sweep must be idempotent"
        );

        ensure!(harness.run_once(Some(&env.workspace_id)).await?);
        let rows = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        let results = data_of(&rows, "agent.tool_result");
        ensure!(
            results.len() == 1 && text_at(results[0]) == "custom-output",
            "custom result must settle once: {results:?}"
        );
        ensure!(
            count_type(&rows, "agent.message") == 1
                && text_at(data_of(&rows, "agent.message")[0]) == "custom-done",
            "turn must continue after custom result: {rows:?}"
        );
        let (state, result_id) = call_state(&env.store, &tool_use_id).await?;
        ensure!(
            state == "completed" && result_id.is_some(),
            "custom call must complete: {state} {result_id:?}"
        );
        let (status, stop_reason) = session_row(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            status == "idle" && stop_reason == Some(json!({"type": "end_turn"})),
            "session must reach idle/end_turn: {status} {stop_reason:?}"
        );
        env.cleanup_dir();
        Ok(())
    })
    .await;
}

/// A wake failure for the second row of a stopping batch must not abort row
/// three or roll back the finalized work rows; the sweep closes the gap.
#[tokio::test]
async fn reaper_isolates_wake_failure_and_compensation_wakes_the_remaining_run() {
    with_env("runtide_reaper_wake_isolated", |env| async move {
        let agent_id = create_agent(&env.router, &env.admin_key, builtin_toolset()).await?;
        let env_id = create_environment(&env.router, &env.admin_key).await?;
        let mut sessions = Vec::new();
        let mut works = Vec::new();
        for index in 0..3 {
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
            let age = format!("{} hours", index + 1);
            sqlx::query(
                "UPDATE environment_work SET state = 'stopping', \
                     stop_requested_at = now() - $3::interval \
                 WHERE workspace_id = $1 AND id = $2",
            )
            .bind(&env.workspace_id)
            .bind(&work.id)
            .bind(age)
            .execute(env.store.pool())
            .await?;
            sqlx::query(
                "INSERT INTO harness_tool_calls \
                 (tool_use_id, workspace_id, session_id, thread_id, run_id, family, name, state, work_id, claim_generation) \
                 VALUES ($1, $2, $3, $4, $5, 'builtin', 'bash', 'dispatched', $6, 0)",
            )
            .bind(format!("toolu_reaper_{index}"))
            .bind(&env.workspace_id)
            .bind(&session_id)
            .bind(&thread_id)
            .bind(&run_id)
            .bind(&work.id)
            .execute(env.store.pool())
            .await?;
            sessions.push(session_id);
            works.push(work.id);
        }
        arm_session_wake_fault(&env.store, &env.workspace_id, &sessions, true).await?;
        let reaped = env.store.reap_expired_stopping_work(10).await?;
        ensure!(
            reaped == 3,
            "reaper must finalize all three rows despite one wake failure: {reaped}"
        );
        let finalized: bool = sqlx::query_scalar(
            "SELECT bool_and(state = 'stopped' AND stopped_at IS NOT NULL) \
             FROM environment_work WHERE workspace_id = $1 AND id = ANY($2)",
        )
        .bind(&env.workspace_id)
        .bind(&works)
        .fetch_one(env.store.pool())
        .await?;
        ensure!(
            finalized,
            "a wake failure must not roll back or leave unfinalized work rows"
        );
        let runnable: i64 = sqlx::query_scalar(
            "SELECT count(*) FILTER (WHERE runnable) FROM harness_runs \
             WHERE workspace_id = $1 AND state = 'waiting_worker' AND session_id = ANY($2)",
        )
        .bind(&env.workspace_id)
        .bind(&sessions)
        .fetch_one(env.store.pool())
        .await?;
        ensure!(
            runnable == 2,
            "the failed second wake must not abort the third row: {runnable} woken"
        );
        ensure!(
            env.store.reap_expired_stopping_work(10).await? == 0,
            "reaper must be idempotent"
        );

        disarm_wake_fault(&env.store).await?;
        let compensated = env
            .store
            .wake_expired_worker_runs(Some(&env.workspace_id))
            .await?;
        ensure!(
            compensated == 1,
            "compensation sweep must wake the single failed row: {compensated}"
        );
        let remaining: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM harness_runs WHERE workspace_id = $1 AND session_id = ANY($2) \
             AND runnable = false",
        )
        .bind(&env.workspace_id)
        .bind(&sessions)
        .fetch_one(env.store.pool())
        .await?;
        ensure!(remaining == 0, "no parked run may remain: {remaining}");
        ensure!(
            env.store
                .wake_expired_worker_runs(Some(&env.workspace_id))
                .await?
                == 0,
            "compensation sweep must be idempotent"
        );
        env.cleanup_dir();
        Ok(())
    })
    .await;
}

/// A failed post-commit wake in `stop_environment_work` still returns the
/// committed stopped row; the compensation sweep later wakes the parked run.
#[tokio::test]
async fn stop_work_wake_failure_preserves_committed_stop_and_compensates() {
    with_env("runtide_stop_wake_failure", |env| async move {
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
             (tool_use_id, workspace_id, session_id, thread_id, run_id, family, name, state, work_id, claim_generation) \
             VALUES ($1, $2, $3, $4, $5, 'builtin', 'bash', 'dispatched', $6, 0)",
        )
        .bind("toolu_stop_wake_failure")
        .bind(&env.workspace_id)
        .bind(&session_id)
        .bind(&thread_id)
        .bind(&run_id)
        .bind(&work.id)
        .execute(env.store.pool())
        .await?;
        arm_session_wake_fault(
            &env.store,
            &env.workspace_id,
            std::slice::from_ref(&session_id),
            false,
        )
        .await?;

        let stopped = env
            .store
            .stop_environment_work(&env.workspace_id, &env_id, &work.id, true, None)
            .await?;
        ensure!(
            stopped.state == "stopped" && stopped.stopped_at.is_some(),
            "wake failure must not reject the committed stop: {stopped:?}"
        );
        let persisted: bool = sqlx::query_scalar(
            "SELECT state = 'stopped' AND stopped_at IS NOT NULL \
             FROM environment_work WHERE workspace_id = $1 AND id = $2",
        )
        .bind(&env.workspace_id)
        .bind(&work.id)
        .fetch_one(env.store.pool())
        .await?;
        ensure!(persisted, "stopped work must stay finalized");
        ensure!(
            !run_row(&env.store, &env.workspace_id, &session_id).await?.runnable,
            "failed wake must leave the run parked for compensation"
        );

        disarm_wake_fault(&env.store).await?;
        let woken = env
            .store
            .wake_expired_worker_runs(Some(&env.workspace_id))
            .await?;
        ensure!(
            woken == 1,
            "compensation sweep must wake the run after a failed stop wake: {woken}"
        );
        ensure!(
            run_row(&env.store, &env.workspace_id, &session_id).await?.runnable,
            "compensated run must be runnable"
        );
        ensure!(
            env.store
                .wake_expired_worker_runs(Some(&env.workspace_id))
                .await?
                == 0,
            "compensation sweep must be idempotent"
        );
        env.cleanup_dir();
        Ok(())
    })
    .await;
}
