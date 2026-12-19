// SPDX-License-Identifier: Apache-2.0

//! Worker-token result fencing: a sessions token may only settle the open tool
//! call of its own live claim. Unknown ids, wrong event families, and results
//! from a different work claim are rejected with the route's own status and
//! error semantics, and append nothing to the canonical sequence.

use axum::http::StatusCode;
use serde_json::{Value, json};

use super::common::Auth;
use super::{
    ScriptedReply, ScriptedRoute, claim_work, create_agent, create_env_key, create_environment,
    create_session, events, parsed_secret_token, scripted_runtime, send, setup,
};

/// Result text the runtime writes when the outcome of a dispatched call is lost.
const UNKNOWN_TOOL_RESULT: &str = "Tool outcome unknown: operation may have committed; another attempt requires explicit authorization.";

async fn post_as(
    router: &axum::Router,
    auth: Auth<'_>,
    session_id: &str,
    event: Value,
) -> (StatusCode, Value) {
    send(
        router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        auth,
        Some(json!({"events": [event]})),
        &[],
    )
    .await
}

fn worker_result(tool_use_id: &str, text: &str) -> Value {
    json!({
        "type": "user.tool_result",
        "tool_use_id": tool_use_id,
        "content": [{"type": "text", "text": text}],
        "is_error": false
    })
}

async fn call_state(store: &ma_store::Store, tool_use_id: &str) -> (String, Option<String>) {
    sqlx::query_as("SELECT state, result_event_id FROM harness_tool_calls WHERE tool_use_id = $1")
        .bind(tool_use_id)
        .fetch_one(store.pool())
        .await
        .expect("tool call row")
}

/// The server-side wiring every case shares, borrowed from the test locals.
struct Ctx<'a> {
    router: &'a axum::Router,
    store: &'a ma_store::Store,
    workspace_id: &'a str,
    admin_key: &'a str,
}

/// Runs one model round that dispatches a builtin call, then lets a worker take
/// the claim, and returns `(session_id, tool_use_id, sessions_token)`.
async fn dispatched_call(
    ctx: &Ctx<'_>,
    env_id: &str,
    env_key: &str,
    worker_id: &str,
    replies: Vec<ScriptedReply>,
) -> (String, String, String) {
    let Ctx {
        router,
        store,
        workspace_id,
        admin_key,
    } = *ctx;
    let agent_id = create_agent(router, admin_key).await;
    let session_id = create_session(router, admin_key, &agent_id, env_id).await;
    let route = ScriptedRoute::new(store, workspace_id, &session_id, replies, None);
    let runtime = scripted_runtime(store, &route);
    assert!(
        runtime
            .run_once(Some(workspace_id))
            .await
            .expect("dispatch"),
        "the first pass must claim the created run"
    );
    let listing = events(router, admin_key, &session_id).await;
    let tool_use_id = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_use")
        .and_then(|event| event["id"].as_str())
        .expect("dispatched tool use id")
        .to_owned();
    let (work_id, token) = claim_work(router, env_key, env_id, worker_id).await;
    assert!(
        !work_id.is_empty(),
        "the worker must receive the dispatched call's work item"
    );
    assert_eq!(call_state(store, &tool_use_id).await.0, "dispatched");
    (session_id, tool_use_id, token)
}

#[tokio::test]
async fn worker_result_for_an_unknown_call_or_wrong_family_is_rejected_without_writing() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let env_id = create_environment(&router, &admin_key).await;
    let env_key = create_env_key(&router, &admin_key, &env_id).await;
    let (session_id, tool_use_id, token) = dispatched_call(
        &Ctx {
            router: &router,
            store: &store,
            workspace_id: &workspace_id,
            admin_key: &admin_key,
        },
        &env_id,
        &env_key,
        "worker-fence-unknown",
        vec![ScriptedReply::Tool {
            name: "bash".to_owned(),
            input: json!({"command": "echo hi"}),
        }],
    )
    .await;
    let before = events(&router, &admin_key, &session_id).await;

    for (label, event, message) in [
        (
            "unknown tool_use_id",
            worker_result("toolu_never_existed", "ghost"),
            "tool result does not match an open tool call",
        ),
        (
            "custom result for a builtin call",
            json!({
                "type": "user.custom_tool_result",
                "custom_tool_use_id": tool_use_id,
                "content": [{"type": "text", "text": "wrong family"}]
            }),
            "tool result does not match an open tool call",
        ),
        (
            // Rejected by the event schema before the open-call lookup runs.
            "missing result id",
            json!({"type": "user.tool_result", "content": [{"type": "text", "text": "no id"}]}),
            "events[0].tool_use_id must be a string",
        ),
    ] {
        let (status, body) = post_as(&router, Auth::Bearer(&token), &session_id, event).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{label}: {body}");
        assert_eq!(body["error"]["type"], "invalid_request_error", "{label}");
        assert_eq!(body["error"]["message"], message, "{label}");
        assert_eq!(body["type"], "error", "{label}");
    }
    let after = events(&router, &admin_key, &session_id).await;
    assert_eq!(
        after.len(),
        before.len(),
        "rejected worker input must not append canonical events: {after:?}"
    );
    assert_eq!(call_state(&store, &tool_use_id).await.0, "dispatched");

    // The same token still settles its own live call afterwards.
    let (status, accepted) = post_as(
        &router,
        Auth::Bearer(&token),
        &session_id,
        worker_result(&tool_use_id, "worker-finished"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{accepted}");
    assert!(
        events(&router, &admin_key, &session_id)
            .await
            .iter()
            .any(|event| {
                event["type"] == "user.tool_result"
                    && event["tool_use_id"] == tool_use_id
                    && event["content"][0]["text"] == "worker-finished"
            }),
        "the live claim must still be able to settle its own call"
    );
}

/// A worker whose claim was reclaimed keeps no write authority: neither its old
/// (revoked) token nor the replacement claim may settle the call that was
/// dispatched under the previous generation. Recovery then closes the call with
/// unknown-outcome semantics exactly once, and the late result still cannot
/// overwrite it.
#[tokio::test]
async fn reclaimed_claim_cannot_settle_the_call_and_recovery_closes_it_once() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let env_id = create_environment(&router, &admin_key).await;
    let env_key = create_env_key(&router, &admin_key, &env_id).await;
    let (session_id, tool_use_id, stale_token) = dispatched_call(
        &Ctx {
            router: &router,
            store: &store,
            workspace_id: &workspace_id,
            admin_key: &admin_key,
        },
        &env_id,
        &env_key,
        "worker-fence-stale",
        vec![ScriptedReply::Tool {
            name: "bash".to_owned(),
            input: json!({"command": "echo hi"}),
        }],
    )
    .await;
    let before = events(&router, &admin_key, &session_id).await;
    let work_id: String = sqlx::query_scalar(
        "SELECT id FROM environment_work WHERE workspace_id = $1 AND data_type = 'session' \
         AND data_id = $2 ORDER BY created_at ASC",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("dispatched work item");

    // The worker dies without heartbeating; a replacement worker reclaims the
    // same queue item, which revokes the old session token and bumps the claim
    // generation the tool call was dispatched under.
    sqlx::query(
        "UPDATE environment_work \
         SET claimed_at = now() - interval '2 seconds', \
             latest_heartbeat_at = now() - interval '2 seconds', \
             acknowledged_at = now() - interval '2 seconds', \
             heartbeat_ttl_seconds = 1 \
         WHERE id = $1",
    )
    .bind(&work_id)
    .execute(store.pool())
    .await
    .expect("expire the worker heartbeat");
    let (status, claimed) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work/poll"),
        Auth::Bearer(&env_key),
        None,
        &[("anthropic-worker-id", "worker-fence-replacement")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claimed}");
    assert_eq!(
        claimed["id"].as_str(),
        Some(work_id.as_str()),
        "the reclaimed item is the one carrying the open call: {claimed}"
    );
    let (status, acked) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/ack"),
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{acked}");
    let replacement_token = parsed_secret_token(&claimed);

    for (label, token) in [
        ("reclaimed (revoked) claim", &stale_token),
        ("replacement generation", &replacement_token),
    ] {
        let (status, body) = post_as(
            &router,
            Auth::Bearer(token),
            &session_id,
            worker_result(&tool_use_id, "late"),
        )
        .await;
        assert_eq!(status, StatusCode::PRECONDITION_FAILED, "{label}: {body}");
        assert_eq!(body["error"]["type"], "conflict_error", "{label}");
        assert_eq!(
            body["error"]["message"], "session token is no longer active",
            "{label}"
        );
    }
    let rejected = events(&router, &admin_key, &session_id).await;
    assert_eq!(
        rejected.len(),
        before.len(),
        "fenced rejections must not append canonical events: {rejected:?}"
    );

    // The replacement worker stops the item it cannot serve, which is what makes
    // the parked run recoverable.
    let (status, stopped) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/stop"),
        Auth::Bearer(&env_key),
        Some(json!({})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{stopped}");

    // Recovery closes the lost call exactly once, and the turn still finishes.
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![ScriptedReply::Text("after-unknown".to_owned())],
        None,
    );
    let runtime = scripted_runtime(&store, &route);
    let mut passes = 0usize;
    while runtime.run_once(Some(&workspace_id)).await.expect("run") {
        passes += 1;
        assert!(passes <= 5, "the run loop must terminate: {passes} passes");
    }
    let listing = events(&router, &admin_key, &session_id).await;
    let unknown = listing
        .iter()
        .filter(|event| event["type"] == "agent.tool_result")
        .collect::<Vec<_>>();
    assert_eq!(unknown.len(), 1, "{listing:?}");
    assert_eq!(unknown[0]["is_error"], true);
    assert_eq!(unknown[0]["content"][0]["text"], UNKNOWN_TOOL_RESULT);
    let (state, result_event_id) = call_state(&store, &tool_use_id).await;
    assert_eq!(state, "completed");
    assert_eq!(result_event_id.as_deref(), unknown[0]["id"].as_str());
    assert!(
        listing.iter().any(|event| {
            event["type"] == "agent.message" && event["content"][0]["text"] == "after-unknown"
        }),
        "the turn must continue after closing the lost call: {listing:?}"
    );

    // A result that arrives after the unknown-outcome settlement can never
    // overwrite it: the reclaimed claim stays fenced off.
    let (status, body) = post_as(
        &router,
        Auth::Bearer(&replacement_token),
        &session_id,
        worker_result(&tool_use_id, "too late"),
    )
    .await;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED, "{body}");
    let final_listing = events(&router, &admin_key, &session_id).await;
    assert_eq!(
        final_listing
            .iter()
            .filter(|event| event["type"] == "agent.tool_result")
            .count(),
        1,
        "{final_listing:?}"
    );
    assert_eq!(
        call_state(&store, &tool_use_id).await,
        (state, result_event_id)
    );
}
