// SPDX-License-Identifier: Apache-2.0

//! End-to-end interrupt coverage where the control plane, persistence, and the
//! SSE surface meet: a live `/events/stream` subscriber must observe the whole
//! canonical interrupted turn, in order, with the same event ids the database
//! persisted.

use std::time::Duration;

use axum::http::StatusCode;
use serde_json::json;

use super::common::{self, Auth, SSE_FRAME_TIMEOUT, SseFrame, SseReader};
use super::{
    ScriptedReply, ScriptedRoute, create_agent, create_environment, create_session,
    scripted_runtime, send, setup,
};

/// Longest a test waits for the canonical interrupted turn to be delivered.
const TURN_WINDOW: Duration = Duration::from_secs(20);

fn event_name(frame: &SseFrame) -> &str {
    frame.event.as_deref().unwrap_or_default()
}

async fn subscribe(router: &axum::Router, key: &str, session_id: &str) -> SseReader {
    let response = common::raw_send(
        router,
        "GET",
        &format!("/v1/sessions/{session_id}/events/stream"),
        Auth::ApiKey(key),
        None,
        &[],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "text/event-stream");
    SseReader::new(response, SSE_FRAME_TIMEOUT)
}

#[tokio::test]
async fn interrupted_turn_reaches_an_sse_subscriber_with_canonical_frames() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    // The scripted route appends `user.interrupt` while the model request is in
    // flight, which is the same state an HTTP interrupt produces.
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![ScriptedReply::Text("must not be delivered".to_owned())],
        Some(0),
    );
    let runtime = scripted_runtime(&store, &route);

    let mut reader = subscribe(&router, &admin_key, &session_id).await;
    let workspace_for_run = workspace_id.clone();
    let running = tokio::spawn(async move {
        runtime
            .run_once(Some(&workspace_for_run))
            .await
            .expect("interrupted run must complete")
    });

    let frames = reader
        .read_until(TURN_WINDOW, |frame| {
            event_name(frame) == "session.status_idle"
        })
        .await;
    assert!(
        running.await.expect("run task"),
        "the interrupted run must have been claimed"
    );

    let names: Vec<&str> = frames.iter().map(event_name).collect();
    let interrupt_at = names
        .iter()
        .position(|name| *name == "user.interrupt")
        .unwrap_or_else(|| panic!("subscriber never saw the interrupt: {names:?}"));
    assert_eq!(
        &names[interrupt_at..],
        &[
            "user.interrupt",
            "span.model_request_end",
            "session.status_idle",
        ],
        "canonical interrupted turn over SSE: {names:?}"
    );
    let start_at = names
        .iter()
        .rposition(|name| *name == "span.model_request_start")
        .expect("model request start before the interrupt");
    assert!(start_at < interrupt_at, "{names:?}");
    let end = &frames[interrupt_at + 1];
    assert_eq!(
        end.data["model_request_start_id"].as_str(),
        frames[start_at].data["id"].as_str(),
        "the closing span must reference the opened request: {}",
        end.data
    );
    assert_eq!(end.data["is_error"], true, "{}", end.data);
    let idle = &frames[interrupt_at + 2];
    assert_eq!(idle.data["stop_reason"], json!({"type": "end_turn"}));
    assert!(
        !names.contains(&"agent.message"),
        "an interrupted stream must not deliver a model message over SSE: {names:?}"
    );

    // Every delivered frame carries its canonical sequence id, and the tail the
    // subscriber saw matches the persisted canonical sequence exactly.
    let mut last_seq = 0_i64;
    for frame in &frames {
        let seq: i64 = frame
            .id
            .as_deref()
            .unwrap_or_default()
            .parse()
            .unwrap_or_else(|_| panic!("frame must carry a numeric id: {:?}", frame.event));
        assert!(seq > last_seq, "SSE ids must advance: {names:?}");
        last_seq = seq;
    }
    let interrupt_seq: i64 = frames[interrupt_at]
        .id
        .as_deref()
        .expect("interrupt id")
        .parse()
        .expect("interrupt seq");
    let persisted: Vec<(i64, String, String)> = sqlx::query_as(
        "SELECT seq, type, id FROM session_events \
         WHERE session_id = $1 AND seq >= $2 ORDER BY seq ASC",
    )
    .bind(&session_id)
    .bind(interrupt_seq)
    .fetch_all(store.pool())
    .await
    .expect("persisted tail");
    let observed: Vec<(i64, String, String)> = frames[interrupt_at..]
        .iter()
        .map(|frame| {
            (
                frame.id.as_deref().expect("id").parse().expect("seq"),
                event_name(frame).to_owned(),
                frame.data["id"].as_str().expect("event id").to_owned(),
            )
        })
        .collect();
    assert_eq!(observed, persisted, "SSE tail must equal the stored tail");

    // The control-plane read agrees with both.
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
    assert_eq!(route.requests().len(), 1, "the round was cut short once");
}
