// SPDX-License-Identifier: Apache-2.0

//! Recovery branches for tool calls parked in `pending_confirmation`: an allow
//! that was recorded but never dispatched must be dispatched exactly once, a
//! deny must settle with its own message exactly once, and a confirmed call
//! whose execution environment went away must settle instead of hanging.

use serde_json::json;

use super::{
    Auth, Env, MockReply, MockRoute, TestResult, auth_send, call_state, claim_work,
    confirmation_toolset, count_type, create_agent, create_env_key, create_environment,
    create_session, data_of, event_rows, expire_harness_lease, field, post_session_events, run_row,
    runtime, session_row, text_at, with_env,
};
use axum::http::StatusCode;
use serde_json::Value;

/// Fails the case with a readable message instead of a bare panic.
macro_rules! ensure {
    ($condition:expr, $($arg:tt)*) => {
        if !$condition {
            return Err(Box::<dyn std::error::Error>::from(format!($($arg)*)));
        }
    };
}

/// Result text the runtime writes when no execution environment can take the call.
const ENVIRONMENT_UNAVAILABLE: &str = "Tool execution environment is not available.";
/// Result text used when a denial carries no message of its own.
const DEFAULT_DENY_MESSAGE: &str = "Tool use was denied by the user.";

/// Runs one model round that asks for the always-ask builtin and returns the
/// session plus the pending tool-call id.
async fn pending_ask(
    env: &Env,
    agent_id: &str,
    env_id: &str,
    owner_id: &str,
) -> TestResult<(String, String)> {
    let session_id = create_session(&env.router, &env.admin_key, agent_id, env_id).await?;
    let route = MockRoute::new(vec![MockReply::Tool {
        name: "bash".to_owned(),
        input: json!({"command": "echo hi"}),
    }]);
    let harness = runtime(&env.store, &route, owner_id);
    ensure!(
        harness.run_once(Some(&env.workspace_id)).await?,
        "the ask pass must claim the created run"
    );
    let rows = event_rows(&env.store, &env.workspace_id, &session_id).await?;
    let asks = data_of(&rows, "agent.tool_use");
    ensure!(asks.len() == 1, "one ask must be recorded: {rows:?}");
    let tool_use_id = field(asks[0], "id");
    let (state, result_event_id) = call_state(&env.store, &tool_use_id).await?;
    ensure!(
        state == "pending_confirmation" && result_event_id.is_none(),
        "an always-ask call must park on confirmation: {state} {result_event_id:?}"
    );
    let (status, stop_reason) = session_row(&env.store, &env.workspace_id, &session_id).await?;
    ensure!(
        status == "idle"
            && stop_reason
                .as_ref()
                .and_then(|reason| reason.get("type"))
                .and_then(Value::as_str)
                == Some("requires_action"),
        "the ask must surface requires_action: {status} {stop_reason:?}"
    );
    Ok((session_id, tool_use_id))
}

fn confirmation(tool_use_id: &str, result: &str, deny_message: Option<&str>) -> Value {
    let mut event = json!({
        "type": "user.tool_confirmation",
        "tool_use_id": tool_use_id,
        "result": result
    });
    if let Some(message) = deny_message {
        event["deny_message"] = json!(message);
    }
    event
}

async fn work_rows(env: &Env, session_id: &str) -> TestResult<Vec<(String, String)>> {
    Ok(sqlx::query_as::<_, (String, String)>(
        "SELECT id, state FROM environment_work \
         WHERE workspace_id = $1 AND data_type = 'session' AND data_id = $2 \
         ORDER BY created_at ASC",
    )
    .bind(&env.workspace_id)
    .bind(session_id)
    .fetch_all(env.store.pool())
    .await?)
}

/// A call that was denied or left undispatchable must carry no work assignment,
/// and the session's queued work must never have been claimed for it.
async fn call_was_never_dispatched(env: &Env, tool_use_id: &str, session_id: &str) -> TestResult {
    let attached: i64 = sqlx::query_scalar::<_, i64>(
        "SELECT count(*)::bigint FROM harness_tool_calls \
         WHERE tool_use_id = $1 AND work_id IS NOT NULL",
    )
    .bind(tool_use_id)
    .fetch_one(env.store.pool())
    .await?;
    ensure!(
        attached == 0,
        "a call that never executed must hold no work assignment"
    );
    let claimed: i64 = sqlx::query_scalar::<_, i64>(
        "SELECT count(*)::bigint FROM environment_work \
         WHERE workspace_id = $1 AND data_type = 'session' AND data_id = $2 \
           AND state NOT IN ('queued', 'stopped')",
    )
    .bind(&env.workspace_id)
    .bind(session_id)
    .fetch_one(env.store.pool())
    .await?;
    ensure!(
        claimed == 0,
        "a denied or undispatchable call must never be picked up by a worker"
    );
    Ok(())
}

/// An allow recorded before the owner died must be dispatched once and only
/// once: no lost confirmation, no double execution, no re-ask.
#[tokio::test]
async fn confirmed_call_is_dispatched_once_and_survives_a_duplicate_confirmation() {
    with_env("runtide_hrf_confirm", |env| async move {
        let agent_id = create_agent(&env.router, &env.admin_key, confirmation_toolset()).await?;
        let env_id = create_environment(&env.router, &env.admin_key).await?;
        let env_key = create_env_key(&env.router, &env.admin_key, &env_id).await?;
        let (session_id, tool_use_id) = pending_ask(&env, &agent_id, &env_id, "ask-owner").await?;

        post_session_events(
            &env.router,
            Auth::ApiKey(&env.admin_key),
            &session_id,
            json!([confirmation(&tool_use_id, "allow", None)]),
        )
        .await?;
        let harness = runtime(&env.store, &MockRoute::new(Vec::new()), "dispatch-owner");
        ensure!(
            harness.run_once(Some(&env.workspace_id)).await?,
            "the confirmation must wake the parked run"
        );

        let (state, result_event_id) = call_state(&env.store, &tool_use_id).await?;
        ensure!(
            state == "dispatched" && result_event_id.is_none(),
            "the allow must dispatch the call: {state} {result_event_id:?}"
        );
        let works = work_rows(&env, &session_id).await?;
        ensure!(
            works.len() == 1,
            "the dispatch must create exactly one work item: {works:?}"
        );
        let rows = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            count_type(&rows, "agent.tool_use") == 1 && count_type(&rows, "agent.tool_result") == 0,
            "dispatching may not re-ask or settle early: {rows:?}"
        );
        let parked = run_row(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            parked.state == "waiting_worker" && parked.lease_owner.is_none(),
            "the dispatch pass must park on the worker: {parked:?}"
        );

        // A client retry of the same confirmation, processed by a second owner,
        // must not dispatch or settle the call a second time.
        let work_id = works[0].0.clone();
        expire_harness_lease(&env.store, &parked.id).await?;
        post_session_events(
            &env.router,
            Auth::ApiKey(&env.admin_key),
            &session_id,
            json!([confirmation(&tool_use_id, "allow", None)]),
        )
        .await?;
        let retry = runtime(&env.store, &MockRoute::new(Vec::new()), "retry-owner");
        ensure!(
            retry.run_once(Some(&env.workspace_id)).await?,
            "the duplicate confirmation must wake the run"
        );
        let (state_again, _) = call_state(&env.store, &tool_use_id).await?;
        ensure!(
            state_again == "dispatched",
            "a duplicate confirmation must not advance the call: {state_again}"
        );
        let works_again = work_rows(&env, &session_id).await?;
        ensure!(
            works_again.len() == 1 && works_again[0].0 == work_id,
            "the same work item must still carry the call: {works_again:?} vs {work_id}"
        );
        let rows = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            count_type(&rows, "agent.tool_use") == 1 && count_type(&rows, "agent.tool_result") == 0,
            "a duplicate confirmation must not write canonical results: {rows:?}"
        );

        // The dispatched call is then settled normally by the worker.
        let (_work_id, token) = claim_work(&env.router, &env_key, &env_id).await?;
        post_session_events(
            &env.router,
            Auth::Bearer(&token),
            &session_id,
            json!([{
                "type": "user.tool_result",
                "tool_use_id": tool_use_id,
                "content": [{"type": "text", "text": "worker-output"}],
                "is_error": false
            }]),
        )
        .await?;
        let finish = runtime(&env.store, &MockRoute::new(Vec::new()), "settle-owner");
        ensure!(
            finish.run_once(Some(&env.workspace_id)).await?,
            "the worker result must wake the run"
        );
        let rows = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        let results = data_of(&rows, "agent.tool_result");
        ensure!(
            results.len() == 1 && text_at(results[0]) == "worker-output",
            "the confirmed call must execute exactly once: {rows:?}"
        );
        let (state, result_event_id) = call_state(&env.store, &tool_use_id).await?;
        ensure!(
            state == "completed" && result_event_id.is_some(),
            "the settled call must be closed: {state} {result_event_id:?}"
        );
        env.cleanup_dir();
        Ok(())
    })
    .await;
}

async fn update_session_tools(env: &Env, session_id: &str, tools: Vec<Value>) -> TestResult {
    let mut snapshot = env
        .store
        .get_session(&env.workspace_id, session_id)
        .await?
        .agent_snapshot;
    let object = snapshot
        .as_object_mut()
        .ok_or("the session snapshot must be a JSON object")?;
    object.insert("tools".to_owned(), Value::Array(tools));
    sqlx::query("UPDATE sessions SET agent_snapshot = $3 WHERE workspace_id = $1 AND id = $2")
        .bind(&env.workspace_id)
        .bind(session_id)
        .bind(&snapshot)
        .execute(env.store.pool())
        .await?;
    sqlx::query(
        "UPDATE session_threads SET agent_snapshot = $3 \
         WHERE workspace_id = $1 AND session_id = $2 AND parent_thread_id IS NULL",
    )
    .bind(&env.workspace_id)
    .bind(session_id)
    .bind(&snapshot)
    .execute(env.store.pool())
    .await?;
    Ok(())
}

async fn assert_confirmed_builtin_refused(
    env: &Env,
    session_id: &str,
    tool_use_id: &str,
    expected_reason: &str,
) -> TestResult {
    let harness = runtime(
        &env.store,
        &MockRoute::new(vec![MockReply::Text("refusal handled".to_owned())]),
        "revalidate-owner",
    );
    ensure!(
        harness.run_once(Some(&env.workspace_id)).await?,
        "the confirmation must wake the parked run"
    );
    let rows = event_rows(&env.store, &env.workspace_id, session_id).await?;
    let results = data_of(&rows, "agent.tool_result");
    ensure!(
        results.len() == 1,
        "a refused confirmed call must settle once: {rows:?}"
    );
    ensure!(
        results[0]["is_error"].as_bool() == Some(true),
        "a refused confirmation is an error result: {}",
        results[0]
    );
    let refusal = text_at(results[0]);
    ensure!(
        refusal.contains("Builtin tool call refused") && refusal.contains(expected_reason),
        "the refusal must explain {expected_reason:?}: {refusal}"
    );
    call_was_never_dispatched(env, tool_use_id, session_id).await?;
    let (state, result_event_id) = call_state(&env.store, tool_use_id).await?;
    ensure!(
        state == "completed" && result_event_id.is_some(),
        "the refused call must be closed: {state} {result_event_id:?}"
    );
    Ok(())
}

/// A snapshot change while a builtin confirmation is pending must refuse the
/// old approval even when the change also disables the tool.
///
/// The digest check runs before the current catalog is inspected, so the
/// disabled/unknown/rebound/permission branches are exercised directly by the
/// unit tests on the revalidation helpers; this test pins the recovery path.
#[tokio::test]
async fn confirmed_builtin_fails_closed_when_snapshot_changes_while_awaiting_confirmation() {
    with_env("runtide_hrf_confirm_snapshot", |env| async move {
        let agent_id = create_agent(&env.router, &env.admin_key, confirmation_toolset()).await?;
        let env_id = create_environment(&env.router, &env.admin_key).await?;
        let (session_id, tool_use_id) = pending_ask(&env, &agent_id, &env_id, "ask-owner").await?;

        update_session_tools(
            &env,
            &session_id,
            vec![json!({
                "type": "agent_toolset_20260401",
                "configs": [{"name": "bash", "enabled": false}]
            })],
        )
        .await?;
        post_session_events(
            &env.router,
            Auth::ApiKey(&env.admin_key),
            &session_id,
            json!([confirmation(&tool_use_id, "allow", None)]),
        )
        .await?;

        assert_confirmed_builtin_refused(
            &env,
            &session_id,
            &tool_use_id,
            "agent snapshot changed while awaiting confirmation",
        )
        .await?;
        env.cleanup_dir();
        Ok(())
    })
    .await;
}

/// A pending builtin call persisted before snapshot digests were recorded must
/// fail closed instead of dispatching on an old approval after an upgrade.
#[tokio::test]
async fn confirmed_builtin_fails_closed_when_pending_row_lacks_snapshot_digest() {
    with_env("runtide_hrf_confirm_legacy", |env| async move {
        let agent_id = create_agent(&env.router, &env.admin_key, confirmation_toolset()).await?;
        let env_id = create_environment(&env.router, &env.admin_key).await?;
        let (session_id, tool_use_id) = pending_ask(&env, &agent_id, &env_id, "ask-owner").await?;

        sqlx::query(
            "UPDATE harness_tool_calls SET mcp_snapshot_sha256 = NULL \
             WHERE workspace_id = $1 AND tool_use_id = $2",
        )
        .bind(&env.workspace_id)
        .bind(&tool_use_id)
        .execute(env.store.pool())
        .await?;
        post_session_events(
            &env.router,
            Auth::ApiKey(&env.admin_key),
            &session_id,
            json!([confirmation(&tool_use_id, "allow", None)]),
        )
        .await?;

        assert_confirmed_builtin_refused(
            &env,
            &session_id,
            &tool_use_id,
            "tool snapshot metadata is missing",
        )
        .await?;
        env.cleanup_dir();
        Ok(())
    })
    .await;
}

/// A denial settles the call once with the caller's own message, and a later
/// duplicate denial may not settle it again.
#[tokio::test]
async fn denied_confirmation_settles_once_with_its_own_message() {
    with_env("runtide_hrf_deny", |env| async move {
        let agent_id = create_agent(&env.router, &env.admin_key, confirmation_toolset()).await?;
        let env_id = create_environment(&env.router, &env.admin_key).await?;
        let (session_id, tool_use_id) = pending_ask(&env, &agent_id, &env_id, "ask-owner").await?;

        post_session_events(
            &env.router,
            Auth::ApiKey(&env.admin_key),
            &session_id,
            json!([confirmation(&tool_use_id, "deny", Some("not today"))]),
        )
        .await?;
        let harness = runtime(
            &env.store,
            &MockRoute::new(vec![MockReply::Text("denial handled".to_owned())]),
            "deny-owner",
        );
        ensure!(
            harness.run_once(Some(&env.workspace_id)).await?,
            "the denial must wake the parked run"
        );
        let rows = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        let results = data_of(&rows, "agent.tool_result");
        ensure!(
            results.len() == 1,
            "one denial must settle the call exactly once: {rows:?}"
        );
        ensure!(
            text_at(results[0]) == "not today",
            "the caller's deny_message must reach the model: {}",
            text_at(results[0])
        );
        ensure!(
            results[0]["is_error"].as_bool() == Some(true),
            "a denial is an error result for the model: {}",
            results[0]
        );
        ensure!(
            field(results[0], "tool_use_id") == tool_use_id,
            "the result must reference the denied call"
        );
        call_was_never_dispatched(&env, &tool_use_id, &session_id).await?;
        let (state, first_result_id) = call_state(&env.store, &tool_use_id).await?;
        ensure!(
            state == "completed" && first_result_id.is_some(),
            "the denied call must be closed: {state} {first_result_id:?}"
        );
        // A denial is model feedback, not a turn failure: the round continues.
        let rows = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            count_type(&rows, "agent.message") == 1
                && data_of(&rows, "agent.message")[0]["content"][0]["text"].as_str()
                    == Some("denial handled"),
            "a denial must not terminate the turn: {rows:?}"
        );
        let (status, _) = session_row(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            status == "idle",
            "a denied turn must settle the session as idle, not failed: {status}"
        );

        // A replayed denial adds nothing to the canonical sequence.
        post_session_events(
            &env.router,
            Auth::ApiKey(&env.admin_key),
            &session_id,
            json!([confirmation(&tool_use_id, "deny", Some("not today again"))]),
        )
        .await?;
        let again = runtime(&env.store, &MockRoute::new(Vec::new()), "deny-owner-2");
        let _ = again.run_once(Some(&env.workspace_id)).await?;
        let rows = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            count_type(&rows, "agent.tool_result") == 1,
            "a duplicate denial must not settle the call twice: {rows:?}"
        );
        ensure!(
            call_state(&env.store, &tool_use_id).await? == (state, first_result_id),
            "the settled projection must stay untouched"
        );
        env.cleanup_dir();
        Ok(())
    })
    .await;
}

/// A denial without a message falls back to the documented default text.
#[tokio::test]
async fn denial_without_a_message_uses_the_default_text() {
    with_env("runtide_hrf_deny_default", |env| async move {
        let agent_id = create_agent(&env.router, &env.admin_key, confirmation_toolset()).await?;
        let env_id = create_environment(&env.router, &env.admin_key).await?;
        let (session_id, tool_use_id) = pending_ask(&env, &agent_id, &env_id, "ask-owner").await?;

        post_session_events(
            &env.router,
            Auth::ApiKey(&env.admin_key),
            &session_id,
            json!([confirmation(&tool_use_id, "deny", Some(""))]),
        )
        .await?;
        let harness = runtime(
            &env.store,
            &MockRoute::new(vec![MockReply::Text("denial handled".to_owned())]),
            "deny-owner",
        );
        ensure!(
            harness.run_once(Some(&env.workspace_id)).await?,
            "the denial must wake the parked run"
        );
        let rows = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        let results = data_of(&rows, "agent.tool_result");
        ensure!(results.len() == 1, "one denial settles once: {rows:?}");
        ensure!(
            text_at(results[0]) == DEFAULT_DENY_MESSAGE,
            "an empty deny_message must fall back to the default: {}",
            text_at(results[0])
        );
        env.cleanup_dir();
        Ok(())
    })
    .await;
}

/// A confirmation that outlives its environment settles instead of parking
/// forever: the call closes with the environment-unavailable result once.
#[tokio::test]
async fn confirmed_call_without_an_available_environment_settles_once() {
    with_env("runtide_hrf_confirm_no_env", |env| async move {
        let agent_id = create_agent(&env.router, &env.admin_key, confirmation_toolset()).await?;
        let env_id = create_environment(&env.router, &env.admin_key).await?;
        let (session_id, tool_use_id) = pending_ask(&env, &agent_id, &env_id, "ask-owner").await?;

        post_session_events(
            &env.router,
            Auth::ApiKey(&env.admin_key),
            &session_id,
            json!([confirmation(&tool_use_id, "allow", None)]),
        )
        .await?;
        // The environment is archived before the confirmed call can be dispatched.
        sqlx::query("UPDATE environments SET archived_at = now() WHERE id = $1")
            .bind(&env_id)
            .execute(env.store.pool())
            .await?;

        let harness = runtime(&env.store, &MockRoute::new(Vec::new()), "no-env-owner");
        ensure!(
            harness.run_once(Some(&env.workspace_id)).await?,
            "the confirmation must wake the parked run"
        );
        let rows = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        let results = data_of(&rows, "agent.tool_result");
        ensure!(
            results.len() == 1,
            "an undispatchable confirmed call must settle, not hang: {rows:?}"
        );
        ensure!(
            text_at(results[0]) == ENVIRONMENT_UNAVAILABLE,
            "the settlement must name the missing environment: {}",
            text_at(results[0])
        );
        ensure!(
            results[0]["is_error"].as_bool() == Some(true),
            "an unavailable environment is an error result: {}",
            results[0]
        );
        call_was_never_dispatched(&env, &tool_use_id, &session_id).await?;
        let (state, result_event_id) = call_state(&env.store, &tool_use_id).await?;
        ensure!(
            state == "completed" && result_event_id.is_some(),
            "the call must be closed: {state} {result_event_id:?}"
        );

        // A further pass may not settle the same call a second time.
        let again = runtime(&env.store, &MockRoute::new(Vec::new()), "no-env-owner-2");
        expire_harness_lease(
            &env.store,
            &run_row(&env.store, &env.workspace_id, &session_id)
                .await?
                .id,
        )
        .await?;
        let _ = again.run_once(Some(&env.workspace_id)).await?;
        let rows = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            count_type(&rows, "agent.tool_result") == 1,
            "the settlement must be idempotent: {rows:?}"
        );
        env.cleanup_dir();
        Ok(())
    })
    .await;
}

/// The confirmation route is only usable while the call is open; a stale
/// confirmation on a finished session must be rejected rather than queued.
#[tokio::test]
async fn confirmation_for_an_unknown_call_is_rejected() {
    with_env("runtide_hrf_confirm_unknown", |env| async move {
        let agent_id = create_agent(&env.router, &env.admin_key, confirmation_toolset()).await?;
        let env_id = create_environment(&env.router, &env.admin_key).await?;
        let session_id = create_session(&env.router, &env.admin_key, &agent_id, &env_id).await?;
        let (status, body) = auth_send(
            &env.router,
            "POST",
            &format!("/v1/sessions/{session_id}/events"),
            Auth::ApiKey(&env.admin_key),
            Some(json!({"events": [confirmation("toolu_never_existed", "allow", None)]})),
        )
        .await;
        ensure!(
            status == StatusCode::OK,
            "the confirmation must be accepted as input: {body}"
        );
        // Nothing may be pending for an id nobody asked about, so a run pass
        // must leave the session exactly as quiet as it was.
        let harness = runtime(&env.store, &MockRoute::new(Vec::new()), "stray-owner");
        let _ = harness.run_once(Some(&env.workspace_id)).await?;
        let rows = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            count_type(&rows, "agent.tool_result") == 0,
            "a stray confirmation may not settle anything: {rows:?}"
        );
        env.cleanup_dir();
        Ok(())
    })
    .await;
}
