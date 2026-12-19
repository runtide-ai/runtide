// SPDX-License-Identifier: Apache-2.0

//! Boundary coverage for `user.interrupt` delivered while a worker holds a
//! tool call, immediately followed by a new `user.message` before any run pass
//! observes the interrupt. The accepted follow-up input must outrank the
//! cancellation: the abandoned call closes exactly once, and the follow-up runs
//! as a fresh turn that is not re-cancelled by the same interrupt.

use axum::http::StatusCode;
use serde_json::{Value, json};

use super::common::Auth;
use super::{
    ScriptedReply, ScriptedRoute, claim_work, create_agent, create_env_key, create_environment,
    create_session, event_types, events, scripted_runtime, send, setup,
};

/// Result text the runtime writes for a call abandoned by an interrupt.
const INTERRUPTED_RESULT: &str = "interrupted: the execution was lost before this tool finished; it was not re-run automatically";

/// One `harness_runs` row plus the fields that decide turn watermarks.
#[derive(Debug)]
struct RunState {
    turn_start_seq: i64,
    state: String,
    runnable: bool,
    wake_reason: Option<String>,
    lease_owner: Option<String>,
}

async fn run_rows(store: &ma_store::Store, workspace_id: &str, session_id: &str) -> Vec<RunState> {
    sqlx::query_as::<_, (i64, String, bool, Option<String>, Option<String>)>(
        "SELECT turn_start_seq, state, runnable, wake_reason, lease_owner FROM harness_runs \
         WHERE workspace_id = $1 AND session_id = $2 ORDER BY created_at ASC, id ASC",
    )
    .bind(workspace_id)
    .bind(session_id)
    .fetch_all(store.pool())
    .await
    .expect("harness runs")
    .into_iter()
    .map(
        |(turn_start_seq, state, runnable, wake_reason, lease_owner)| RunState {
            turn_start_seq,
            state,
            runnable,
            wake_reason,
            lease_owner,
        },
    )
    .collect()
}

/// Canonical sequence numbers by event id, for watermark comparisons.
async fn seq_of(store: &ma_store::Store, session_id: &str, event_type: &str, nth: usize) -> i64 {
    let rows: Vec<(i64, String)> = sqlx::query_as(
        "SELECT seq, type FROM session_events WHERE session_id = $1 ORDER BY seq ASC",
    )
    .bind(session_id)
    .fetch_all(store.pool())
    .await
    .expect("session event sequence");
    rows.iter()
        .filter(|(_, kind)| kind == event_type)
        .nth(nth)
        .unwrap_or_else(|| panic!("event {event_type} #{nth} is missing from {rows:?}"))
        .0
}

async fn post_events(router: &axum::Router, key: &str, session_id: &str, event: Value) {
    let (status, body) = send(
        router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(key),
        Some(json!({"events": [event]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

/// The interrupt lands while a worker holds the call and the follow-up message
/// is accepted before any pass observes the interrupt. The abandoned call must
/// close exactly once with interrupt semantics, no second execution may be
/// handed to a worker, and the accepted follow-up must stay in the transcript so
/// the next turn still delivers it to the model.
#[tokio::test]
async fn active_interrupt_followed_by_message_closes_the_call_once_and_keeps_the_input() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let env_key = create_env_key(&router, &admin_key, &env_id).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![ScriptedReply::Tool {
            name: "bash".to_owned(),
            input: json!({"command": "sleep 30"}),
        }],
        None,
    );
    let runtime = scripted_runtime(&store, &route);

    // Turn 1 is active: the model dispatched a worker tool call and a worker
    // holds the claim, so nothing can settle it on its own.
    assert!(
        runtime
            .run_once(Some(&workspace_id))
            .await
            .expect("dispatch"),
        "the first pass must claim the created run"
    );
    let (_work_id, _token) = claim_work(&router, &env_key, &env_id, "worker-interrupt-turn").await;
    let (status, session) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    assert_eq!(session["status"], "running", "{session}");

    // Interrupt and follow-up input land back to back, with no run pass between
    // them, so the runtime observes both at once.
    post_events(
        &router,
        &admin_key,
        &session_id,
        json!({"type": "user.interrupt"}),
    )
    .await;
    post_events(
        &router,
        &admin_key,
        &session_id,
        json!({"type": "user.message", "content": [{"type": "text", "text": "follow-up"}]}),
    )
    .await;
    let pending = run_rows(&store, &workspace_id, &session_id).await;
    assert_eq!(pending.len(), 1, "one active run per turn");
    assert_eq!(
        pending[0].wake_reason.as_deref(),
        Some("user.message"),
        "the accepted follow-up must be the wake the cancellation sees"
    );

    // Drive the cancellation to completion.
    let mut passes = 0usize;
    while runtime.run_once(Some(&workspace_id)).await.expect("run") {
        passes += 1;
        assert!(passes <= 5, "the run loop must terminate: {passes} passes");
    }

    let listing = events(&router, &admin_key, &session_id).await;
    let types = event_types(&listing);
    let interrupt_at = types
        .iter()
        .position(|kind| kind == "user.interrupt")
        .expect("interrupt event");
    assert_eq!(
        &types[interrupt_at..],
        &[
            "user.interrupt",
            "user.message",
            "agent.tool_result",
            "session.status_idle"
        ],
        "canonical sequence of an interrupted turn with queued follow-up input: {listing:?}"
    );
    assert_eq!(
        route.requests().len(),
        1,
        "the cancellation must not start another model round behind the user's back"
    );

    // The abandoned call is closed exactly once, with interrupt semantics, and
    // is never handed to a worker again.
    let interrupted = listing
        .iter()
        .filter(|event| event["type"] == "agent.tool_result")
        .collect::<Vec<_>>();
    assert_eq!(interrupted.len(), 1, "{listing:?}");
    assert_eq!(interrupted[0]["is_error"], true);
    assert_eq!(interrupted[0]["content"][0]["text"], INTERRUPTED_RESULT);
    let tool_use_id = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_use")
        .and_then(|event| event["id"].as_str())
        .expect("tool use id")
        .to_owned();
    let (call_state, result_event_id): (String, Option<String>) = sqlx::query_as(
        "SELECT state, result_event_id FROM harness_tool_calls WHERE tool_use_id = $1",
    )
    .bind(&tool_use_id)
    .fetch_one(store.pool())
    .await
    .expect("tool call row");
    assert_eq!(call_state, "completed");
    assert_eq!(result_event_id.as_deref(), interrupted[0]["id"].as_str());

    let runs = run_rows(&store, &workspace_id, &session_id).await;
    assert_eq!(runs.len(), 1, "{runs:?}");
    assert!(
        matches!(runs[0].state.as_str(), "cancelled" | "completed"),
        "the interrupted turn must reach a terminal run state: {runs:?}"
    );
    assert!(!runs[0].runnable, "no wake may be left behind: {runs:?}");
    assert!(runs[0].lease_owner.is_none(), "lease must be released");
    let (status, session) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    assert_eq!(session["status"], "idle");
    let idle = listing
        .iter()
        .rev()
        .find(|event| event["type"] == "session.status_idle")
        .expect("final idle");
    assert_eq!(idle["stop_reason"], json!({"type": "end_turn"}));

    // The accepted follow-up is part of the durable transcript, so the user's
    // next turn delivers it — nothing typed before the interrupt is lost.
    post_events(
        &router,
        &admin_key,
        &session_id,
        json!({"type": "user.message", "content": [{"type": "text", "text": "are you there?"}]}),
    )
    .await;
    let next_route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![ScriptedReply::Text("back-after-interrupt".to_owned())],
        None,
    );
    let next_runtime = scripted_runtime(&store, &next_route);
    let mut passes = 0usize;
    while next_runtime
        .run_once(Some(&workspace_id))
        .await
        .expect("next turn")
    {
        passes += 1;
        assert!(passes <= 5, "the run loop must terminate: {passes} passes");
    }
    let runs = run_rows(&store, &workspace_id, &session_id).await;
    assert_eq!(
        runs.len(),
        2,
        "the follow-up turn runs in its own run: {runs:?}"
    );
    assert_eq!(runs[1].state, "completed", "{runs:?}");
    assert!(
        runs[1].turn_start_seq > seq_of(&store, &session_id, "user.interrupt", 0).await,
        "the follow-up turn must start after the processed interrupt: {:?}",
        runs[1]
    );
    let history = serde_json::to_string(&next_route.requests()[0].messages).expect("messages");
    assert!(
        history.contains("follow-up") && history.contains("are you there?"),
        "both accepted messages must reach the model: {history}"
    );
    assert!(
        history.contains(INTERRUPTED_RESULT),
        "the closed tool pair must stay visible to the next turn: {history}"
    );
    let listing = events(&router, &admin_key, &session_id).await;
    let types = event_types(&listing);
    let last_start = types
        .iter()
        .rposition(|kind| kind == "span.model_request_start")
        .expect("follow-up model round");
    assert_eq!(
        &types[last_start..],
        &[
            "span.model_request_start",
            "agent.message",
            "span.model_request_end",
            "session.status_idle",
        ],
        "the follow-up turn must complete normally: {listing:?}"
    );
    assert_eq!(
        listing
            .iter()
            .filter(|event| event["type"] == "user.interrupt")
            .count(),
        1,
        "the processed interrupt must not be replayed into the follow-up turn"
    );
    assert_eq!(
        listing
            .iter()
            .filter(|event| event["type"] == "agent.tool_result")
            .count(),
        1,
        "the abandoned call stays closed exactly once"
    );
    assert!(
        !next_runtime
            .run_once(Some(&workspace_id))
            .await
            .expect("idle"),
        "a completed session must not stay claimable"
    );
}

#[tokio::test]
async fn interrupt_without_followup_input_cancels_and_later_input_starts_a_new_run() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let env_key = create_env_key(&router, &admin_key, &env_id).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![
            ScriptedReply::Tool {
                name: "bash".to_owned(),
                input: json!({"command": "sleep 30"}),
            },
            ScriptedReply::Text("next-turn".to_owned()),
        ],
        None,
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(
        runtime
            .run_once(Some(&workspace_id))
            .await
            .expect("dispatch")
    );
    claim_work(&router, &env_key, &env_id, "worker-interrupt-only").await;

    post_events(
        &router,
        &admin_key,
        &session_id,
        json!({"type": "user.interrupt"}),
    )
    .await;
    assert!(
        runtime
            .run_once(Some(&workspace_id))
            .await
            .expect("cancel pass")
    );
    let runs = run_rows(&store, &workspace_id, &session_id).await;
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].state, "cancelled");
    assert!(!runs[0].runnable);
    let cancelled_seq = seq_of(&store, &session_id, "session.status_idle", 0).await;

    // Input accepted after the cancellation must start a brand new run whose
    // turn watermark is past every event of the cancelled turn.
    post_events(
        &router,
        &admin_key,
        &session_id,
        json!({"type": "user.message", "content": [{"type": "text", "text": "after-cancel"}]}),
    )
    .await;
    let mut passes = 0usize;
    while runtime.run_once(Some(&workspace_id)).await.expect("run") {
        passes += 1;
        assert!(passes <= 5, "the run loop must terminate: {passes} passes");
    }
    let runs = run_rows(&store, &workspace_id, &session_id).await;
    assert_eq!(runs.len(), 2, "a cancelled turn cannot absorb new input");
    assert_eq!(runs[1].state, "completed", "{runs:?}");
    assert!(
        runs[1].turn_start_seq > cancelled_seq,
        "the new turn must start after the cancelled turn ended: {:?} vs {cancelled_seq}",
        runs[1].turn_start_seq
    );
    assert_eq!(
        runs[1].turn_start_seq,
        seq_of(&store, &session_id, "user.message", 1).await
    );

    let listing = events(&router, &admin_key, &session_id).await;
    let types = event_types(&listing);
    let second_start = types
        .iter()
        .rposition(|kind| kind == "span.model_request_start")
        .expect("model request");
    assert_eq!(
        &types[second_start..],
        &[
            "span.model_request_start",
            "agent.message",
            "span.model_request_end",
            "session.status_idle",
        ],
        "the new turn must run to completion: {listing:?}"
    );
    assert_eq!(
        listing
            .iter()
            .filter(|event| event["type"] == "user.interrupt")
            .count(),
        1,
        "the cancelled turn's interrupt must not be replayed into the new turn"
    );
    assert_eq!(
        listing
            .iter()
            .filter(|event| event["type"] == "agent.tool_result")
            .count(),
        1,
        "the abandoned call must be closed exactly once"
    );
    let (status, session) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    assert_eq!(session["status"], "idle");
    assert!(
        !runtime.run_once(Some(&workspace_id)).await.expect("idle"),
        "the session must be quiescent"
    );
}
