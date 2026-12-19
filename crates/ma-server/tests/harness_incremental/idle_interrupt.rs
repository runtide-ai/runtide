// SPDX-License-Identifier: Apache-2.0

//! Regression coverage for no-op idle `user.interrupt` handling.

use axum::http::StatusCode;
use serde_json::json;

use super::common::Auth;
use super::{
    ScriptedReply, ScriptedRoute, create_agent, create_environment, events, scripted_runtime, send,
    setup,
};

#[tokio::test]
async fn idle_interrupt_is_noop_and_does_not_swallow_next_message() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let (status, session) = send(
        &router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(&admin_key),
        Some(json!({"agent": agent_id, "environment_id": env_id})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    assert_eq!(session["status"], "idle");

    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(&admin_key),
        Some(json!({"events": [{"type": "user.interrupt"}]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(&admin_key),
        Some(json!({"events": [
            {"type": "user.message", "content": [{"type": "text", "text": "after-idle-interrupt"}]}
        ]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![ScriptedReply::Text("replied".to_owned())],
        None,
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));

    let listing = events(&router, &admin_key, &session_id).await;
    assert!(
        listing
            .iter()
            .any(|event| event["type"] == "span.model_request_start"),
        "next turn must start a model request: {listing:?}"
    );
    assert!(
        listing.iter().any(|event| {
            event["type"] == "agent.message" && event["content"][0]["text"] == "replied"
        }),
        "next turn must produce a reply: {listing:?}"
    );
    let idle = listing
        .iter()
        .rev()
        .find(|event| event["type"] == "session.status_idle")
        .expect("idle");
    assert_eq!(idle["stop_reason"], json!({"type": "end_turn"}));
}
