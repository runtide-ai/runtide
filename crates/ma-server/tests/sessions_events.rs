// SPDX-License-Identifier: Apache-2.0

//! End-to-end session, event, thread, resource, and SSE tests against Postgres.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

mod common;
#[path = "sessions_events/list_query_contracts.rs"]
mod list_query_contracts;
#[path = "sessions_events/preview_and_terminal_frames.rs"]
mod preview_and_terminal_frames;
#[path = "sessions_events/reference_contracts.rs"]
mod reference_contracts;

use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::http::{Request, StatusCode};
use common::{Auth, SetupOptions, TestServer};
use ma_api::MANAGED_AGENTS_BETA;
use ma_api::ids::{IdPrefix, new_id};
use ma_store::SessionPreview;
use ma_store::Store;
use serde_json::{Value, json};
use tokio_stream::StreamExt;
use tower::ServiceExt;

async fn setup() -> (Router, Store, String, String) {
    let server = TestServer::connect(SetupOptions::new(false, 4 * 1024 * 1024)).await;
    (
        server.router,
        server.store,
        server.workspace_id,
        server.admin_key,
    )
}

async fn send(
    router: &Router,
    method: &str,
    uri: &str,
    key: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    common::send(router, method, uri, Auth::ApiKey(key), body, &[]).await
}

async fn raw_send(
    router: &Router,
    method: &str,
    uri: &str,
    key: &str,
    body: Option<Value>,
    extra_headers: &[(&str, &str)],
) -> axum::response::Response {
    common::raw_send(router, method, uri, Auth::ApiKey(key), body, extra_headers).await
}

async fn send_with_headers(
    router: &Router,
    method: &str,
    uri: &str,
    key: &str,
    body: Option<Value>,
    headers: &[(&str, &str)],
) -> (StatusCode, Value) {
    common::send(router, method, uri, Auth::ApiKey(key), body, headers).await
}

async fn create_agent_and_environment(router: &Router, key: &str) -> (String, String) {
    let (status, agent) = send(
        router,
        "POST",
        "/v1/agents",
        key,
        Some(json!({"name": "session-agent", "model": "claude-sonnet-4-6"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    let (status, environment) = send(
        router,
        "POST",
        "/v1/environments",
        key,
        Some(json!({"name": "session-env", "config": {"type": "self_hosted"}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{environment}");
    (
        agent["id"].as_str().expect("agent id").to_owned(),
        environment["id"].as_str().expect("env id").to_owned(),
    )
}

async fn create_session(
    router: &Router,
    key: &str,
    agent_id: &str,
    environment_id: &str,
) -> String {
    let (status, session) = send(
        router,
        "POST",
        "/v1/sessions",
        key,
        Some(json!({"agent": agent_id, "environment_id": environment_id})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    session["id"].as_str().expect("session id").to_owned()
}

#[derive(Debug)]
struct SseFrame {
    event: Option<String>,
    id: Option<String>,
    data: Value,
}

async fn read_sse_frame(
    stream: &mut (impl tokio_stream::Stream<Item = Result<Bytes, axum::Error>> + Unpin),
    buffer: &mut String,
) -> SseFrame {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if let Some(position) = buffer.find("\n\n") {
            let raw = buffer[..position].to_owned();
            buffer.drain(..position + 2);
            let mut event = None;
            let mut id = None;
            let mut data = String::new();
            for line in raw.lines() {
                if let Some(value) = line.strip_prefix("event: ") {
                    event = Some(value.to_owned());
                } else if let Some(value) = line.strip_prefix("id: ") {
                    id = Some(value.to_owned());
                } else if let Some(value) = line.strip_prefix("data: ") {
                    data.push_str(value);
                }
            }
            if data.is_empty() {
                continue;
            }
            return SseFrame {
                event,
                id,
                data: serde_json::from_str(&data).expect("sse json"),
            };
        }
        let remaining = deadline.duration_since(tokio::time::Instant::now());
        let chunk = tokio::time::timeout(remaining, stream.next())
            .await
            .expect("sse chunk timeout")
            .expect("sse stream ended")
            .expect("sse chunk");
        buffer.push_str(std::str::from_utf8(&chunk).expect("utf8"));
    }
}

#[tokio::test]
async fn sessions_crud_threads_and_archive() {
    let (router, _store, _workspace, key) = setup().await;
    let (agent_id, environment_id) = create_agent_and_environment(&router, &key).await;
    let (status, session) = send(
        &router,
        "POST",
        "/v1/sessions",
        &key,
        Some(json!({
            "agent": agent_id,
            "environment_id": environment_id,
            "title": "first",
            "metadata": {"a": "1"}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    assert_eq!(session["type"], "session");
    assert_eq!(session["status"], "idle");
    assert_eq!(session["title"], "first");
    assert_eq!(session["metadata"]["a"], "1");
    assert_eq!(session["agent"]["id"], agent_id);
    assert_eq!(session["agent"]["version"], 1);
    assert_eq!(session["resources"].as_array().expect("resources").len(), 0);
    assert_eq!(session["usage"]["input_tokens"], 0);
    assert!(session["stats"]["duration_seconds"].is_number());
    assert!(session["archived_at"].is_null());
    let session_id = session["id"].as_str().expect("id").to_owned();
    assert!(session_id.starts_with("sesn_"));
    let newer_session_id = create_session(&router, &key, &agent_id, &environment_id).await;

    let (status, listed) = send(&router, "GET", "/v1/sessions", &key, None).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["data"].as_array().expect("data").len(), 2);
    // Official beta resources append ?beta=true to every request.
    let (status, beta_listed) = send(&router, "GET", "/v1/sessions?beta=true", &key, None).await;
    assert_eq!(status, StatusCode::OK, "{beta_listed}");
    assert_eq!(beta_listed["data"].as_array().expect("data").len(), 2);
    assert_eq!(listed["data"][0]["id"], newer_session_id);
    assert_eq!(listed["data"][1]["id"], session_id);
    assert!(listed["next_page"].is_null());

    let (status, updated) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}"),
        &key,
        Some(json!({
            "title": null,
            "metadata": {"b": "2", "a": null},
            "agent": {"tools": [{"type": "agent_toolset_20260401"}]}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert!(updated["title"].is_null());
    assert_eq!(updated["metadata"]["b"], "2");
    assert!(updated["metadata"].get("a").is_none());
    assert_eq!(
        updated["agent"]["tools"].as_array().expect("tools").len(),
        1
    );

    let (status, appended) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(json!({
            "events": [
                {"type": "user.message", "content": [{"type": "text", "text": "hello"}]}
            ]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{appended}");
    let (status, _locked) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}"),
        &key,
        Some(json!({"agent": {"tools": [{"type": "agent_toolset_20260401"}]}})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, threads) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{threads}");
    assert_eq!(threads["data"].as_array().expect("threads").len(), 1);
    let thread = &threads["data"][0];
    assert_eq!(thread["type"], "session_thread");
    assert!(thread["parent_thread_id"].is_null());
    assert!(thread["agent"].get("multiagent").is_none());
    let thread_id = thread["id"].as_str().expect("thread id").to_owned();
    assert!(thread_id.starts_with("sthr_"));

    let (status, thread_events) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads/{thread_id}/events"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{thread_events}");
    assert_eq!(thread_events["data"].as_array().expect("events").len(), 2);
    assert_eq!(thread_events["data"][0]["type"], "session.updated");
    assert_eq!(thread_events["data"][1]["type"], "user.message");

    let (status, primary_archive_rejected) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/threads/{thread_id}/archive"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{primary_archive_rejected}");

    let (status, archived) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/archive"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    assert!(archived["archived_at"].is_string());

    let (status, rejected_thread) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/threads/{thread_id}/archive"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{rejected_thread}");

    let (status, rejected) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(json!({"events": [{"type": "user.message", "content": [{"type": "text", "text": "x"}]}]})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");

    let (status, deleted) = send(
        &router,
        "DELETE",
        &format!("/v1/sessions/{session_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deleted}");
    assert_eq!(deleted["type"], "session_deleted");
    let (status, _missing) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn session_events_validation_dedupe_filters_and_settle_gate() {
    let (router, store, workspace, key) = setup().await;
    let (agent_id, environment_id) = create_agent_and_environment(&router, &key).await;
    let session_id = create_session(&router, &key, &agent_id, &environment_id).await;

    let (status, rejected) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(json!({"events": [{"type": "session.status_running"}]})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");

    let message = json!({
        "events": [
            {"type": "user.message", "content": [{"type": "text", "text": "hi"}]},
            {"type": "system.message", "content": [{"type": "text", "text": "ctx"}]}
        ]
    });
    let (status, sent) = send_with_headers(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(message.clone()),
        &[("idempotency-key", "batch-idem-1")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{sent}");
    assert_eq!(sent["data"].as_array().expect("data").len(), 2);
    let first_id = sent["data"][0]["id"].as_str().expect("id").to_owned();
    assert!(first_id.starts_with("sevt_"));
    assert_eq!(sent["data"][0]["type"], "user.message");
    assert!(sent["data"][0]["processed_at"].is_string());

    let (status, repeated) = send_with_headers(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(message),
        &[("idempotency-key", "batch-idem-1")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{repeated}");
    assert_eq!(repeated["data"][0]["id"], first_id);
    let (_, after_replay) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events?limit=100"),
        &key,
        None,
    )
    .await;
    let hi_count = after_replay["data"]
        .as_array()
        .expect("events")
        .iter()
        .filter(|event| {
            event["type"] == "user.message"
                && event["content"][0]["text"]
                    .as_str()
                    .is_some_and(|text| text == "hi")
        })
        .count();
    assert_eq!(hi_count, 1);

    let explicit_id = "sevt_custom_duplicate_1";
    let original = json!({"events": [
        {"id": explicit_id, "type": "user.message", "content": [{"type": "text", "text": "once"}]}
    ]});
    let (status, first) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(original.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let (status, duplicate) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(json!({"events": [
            {"id": explicit_id, "type": "user.message", "content": [{"type": "text", "text": "twice"}]}
        ]})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{duplicate}");
    let (status, identical) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(original),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{identical}");
    assert_eq!(identical["data"][0]["content"][0]["text"], "once");
    let (status, invalid_thread) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(json!({"events": [
            {"type": "user.interrupt", "session_thread_id": "thr_missing"}
        ]})),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{invalid_thread}");

    let (status, outcome) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(json!({"events": [{
            "type": "user.define_outcome",
            "description": "produce summary",
            "rubric": {"type": "text", "content": "complete"}
        }]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{outcome}");
    assert!(
        outcome["data"][0]["outcome_id"]
            .as_str()
            .expect("outcome id")
            .starts_with("outc_")
    );
    assert!(outcome["data"][0]["max_iterations"].is_null());

    let (_, session) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(
        session["outcome_evaluations"]
            .as_array()
            .expect("evaluations")
            .len(),
        1
    );

    let (status, listed) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events?order=desc&limit=2"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["data"].as_array().expect("data").len(), 2);
    assert_eq!(listed["data"][0]["type"], "user.define_outcome");
    assert!(listed["next_page"].is_string());
    let cursor = listed["next_page"].as_str().expect("cursor");
    let (status, next) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events?order=desc&limit=2&page={cursor}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{next}");
    assert!(!next["data"].as_array().expect("data").is_empty());

    let (status, filtered) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events?types[]=user.define_outcome"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{filtered}");
    assert_eq!(filtered["data"].as_array().expect("data").len(), 1);

    store
        .set_session_status(&workspace, &session_id, "running", None, "test")
        .await
        .expect("running");
    store
        .set_session_status(
            &workspace,
            &session_id,
            "idle",
            Some(json!({"type": "requires_action", "event_ids": ["sevt_x"]})),
            "test",
        )
        .await
        .expect("idle");
    let (status, blocked) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(json!({"events": [{"type": "user.message", "content": [{"type": "text", "text": "blocked"}]}]})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{blocked}");
    let (status, settled_retry) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(json!({"events": [
            {"id": explicit_id, "type": "user.message", "content": [{"type": "text", "text": "retry"}]}
        ]})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{settled_retry}");
    let (status, settled) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(json!({"events": [{"type": "user.tool_result", "tool_use_id": "sevt_x", "content": [{"type": "text", "text": "ok"}]}]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{settled}");

    store
        .set_session_status(&workspace, &session_id, "running", None, "test")
        .await
        .expect("running again");
    store
        .set_session_status(&workspace, &session_id, "idle", None, "test")
        .await
        .expect("idle end_turn");

    let mut handles = Vec::new();
    for index in 0..8 {
        let router = router.clone();
        let key = key.clone();
        let session_id = session_id.clone();
        handles.push(tokio::spawn(async move {
            let body = json!({"events": [{
                "id": format!("sevt_concurrent_{index}"),
                "type": "user.message",
                "content": [{"type": "text", "text": format!("message {index}")}]
            }]});
            let (status, response) = send(
                &router,
                "POST",
                &format!("/v1/sessions/{session_id}/events"),
                &key,
                Some(body),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{response}");
        }));
    }
    for handle in handles {
        handle.await.expect("join");
    }
    let (status, all) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events?limit=100"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{all}");
    let events = all["data"].as_array().expect("events");
    let mut concurrent = 0usize;
    for event in events {
        if event["id"]
            .as_str()
            .is_some_and(|id| id.starts_with("sevt_concurrent_"))
        {
            concurrent += 1;
        }
    }
    assert_eq!(concurrent, 8);
}

#[tokio::test]
async fn session_sse_streaming_multi_subscriber_and_resume() {
    let (router, _store, _workspace, key) = setup().await;
    let (agent_id, environment_id) = create_agent_and_environment(&router, &key).await;
    let session_id = create_session(&router, &key, &agent_id, &environment_id).await;

    let response = raw_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events/stream"),
        &key,
        None,
        &[],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "text/event-stream");
    let mut stream_a = response.into_body().into_data_stream();
    let mut buffer_a = String::new();

    let response = raw_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events/stream"),
        &key,
        None,
        &[],
    )
    .await;
    let mut stream_b = response.into_body().into_data_stream();
    let mut buffer_b = String::new();

    let (status, sent) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(json!({"events": [{"type": "user.message", "content": [{"type": "text", "text": "watched"}]}]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{sent}");
    let sent_id = sent["data"][0]["id"].as_str().expect("id").to_owned();

    let frame_a = read_sse_frame(&mut stream_a, &mut buffer_a).await;
    let frame_b = read_sse_frame(&mut stream_b, &mut buffer_b).await;
    assert_eq!(frame_a.event.as_deref(), Some("user.message"));
    assert_eq!(frame_a.data["id"], sent_id);
    assert_eq!(frame_a.id.as_deref(), Some("1"));
    assert_eq!(frame_b.data["id"], sent_id);
    assert_eq!(frame_b.id.as_deref(), Some("1"));

    let response = raw_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events/stream?replay=1"),
        &key,
        None,
        &[],
    )
    .await;
    let mut replay_stream = response.into_body().into_data_stream();
    let mut replay_buffer = String::new();
    let replay = read_sse_frame(&mut replay_stream, &mut replay_buffer).await;
    assert_eq!(replay.data["id"], sent_id);

    let response = raw_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events/stream"),
        &key,
        None,
        &[("last-event-id", "1")],
    )
    .await;
    let mut resume_stream = response.into_body().into_data_stream();
    let mut resume_buffer = String::new();
    let (status, second) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(json!({"events": [{"type": "user.message", "content": [{"type": "text", "text": "second"}]}]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{second}");
    let resumed = read_sse_frame(&mut resume_stream, &mut resume_buffer).await;
    assert_eq!(resumed.id.as_deref(), Some("2"));

    let (_, threads) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads"),
        &key,
        None,
    )
    .await;
    let thread_id = threads["data"][0]["id"]
        .as_str()
        .expect("thread")
        .to_owned();
    let response = raw_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads/{thread_id}/stream?replay=1"),
        &key,
        None,
        &[],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut thread_stream = response.into_body().into_data_stream();
    let mut thread_buffer = String::new();
    let thread_frame = read_sse_frame(&mut thread_stream, &mut thread_buffer).await;
    assert_eq!(thread_frame.data["id"], sent_id);
}

#[tokio::test]
async fn session_thread_sse_immediate_preview_is_received_without_delay() {
    let (router, store, _workspace, key) = setup().await;
    let (agent_id, environment_id) = create_agent_and_environment(&router, &key).await;
    let session_id = create_session(&router, &key, &agent_id, &environment_id).await;
    let (status, threads) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{threads}");
    let thread_id = threads["data"][0]["id"]
        .as_str()
        .expect("thread id")
        .to_owned();
    let response = raw_send(
        &router,
        "GET",
        &format!(
            "/v1/sessions/{session_id}/threads/{thread_id}/stream?event_deltas[]=agent.message"
        ),
        &key,
        None,
        &[],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.into_body().into_data_stream();
    let mut buffer = String::new();
    let message_id = "sevt_thread_immediate_preview_1";
    store
        .publish_session_preview(SessionPreview {
            session_id: session_id.clone(),
            thread_id: Some(thread_id),
            event: "event_start".to_owned(),
            data: json!({
                "type": "event_start",
                "event": {"id": message_id, "type": "agent.message"}
            }),
        })
        .await;
    let frame = read_sse_frame(&mut stream, &mut buffer).await;
    assert_eq!(frame.event.as_deref(), Some("event_start"));
    assert_eq!(frame.data["event"]["id"], message_id);
}

#[tokio::test]
async fn session_thread_sse_previews_do_not_require_database_polling() {
    let (router, store, _workspace, key) = setup().await;
    let (agent_id, environment_id) = create_agent_and_environment(&router, &key).await;
    let session_id = create_session(&router, &key, &agent_id, &environment_id).await;
    let (status, threads) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{threads}");
    let thread_id = threads["data"][0]["id"]
        .as_str()
        .expect("thread id")
        .to_owned();
    let (status, sent) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(json!({"events": [{"type": "user.message", "content": [{"type": "text", "text": "before stream"}]}]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{sent}");

    let response = raw_send(
        &router,
        "GET",
        &format!(
            "/v1/sessions/{session_id}/threads/{thread_id}/stream?replay=1&event_deltas[]=agent.message"
        ),
        &key,
        None,
        &[],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.into_body().into_data_stream();
    let mut buffer = String::new();
    let replay = read_sse_frame(&mut stream, &mut buffer).await;
    assert_eq!(replay.event.as_deref(), Some("user.message"));
    assert_eq!(replay.id.as_deref(), Some("1"));

    // The replay is drained, so the stream is now waiting for notifications and
    // previews. Closing the pool makes any per-preview database query fail and
    // terminate the stream; preview frames alone must still be delivered.
    store.pool().close().await;
    for index in 0..2 {
        store
            .publish_session_preview(SessionPreview {
                session_id: session_id.clone(),
                thread_id: Some(thread_id.clone()),
                event: "event_start".to_owned(),
                data: json!({
                    "type": "event_start",
                    "event": {
                        "id": format!("sevt_preview_no_poll_{index}"),
                        "type": "agent.message"
                    }
                }),
            })
            .await;
    }
    for index in 0..2 {
        let frame = read_sse_frame(&mut stream, &mut buffer).await;
        assert_eq!(frame.event.as_deref(), Some("event_start"));
        assert_eq!(
            frame.data["event"]["id"],
            format!("sevt_preview_no_poll_{index}")
        );
    }
}

#[tokio::test]
async fn session_sse_stream_wakes_on_notifications_before_fallback_poll() {
    let (router, _store, _workspace, key) = setup().await;
    let (agent_id, environment_id) = create_agent_and_environment(&router, &key).await;
    let session_id = create_session(&router, &key, &agent_id, &environment_id).await;
    let (status, first) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(json!({"events": [{"type": "user.message", "content": [{"type": "text", "text": "first"}]}]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{first}");

    let response = raw_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events/stream?replay=1"),
        &key,
        None,
        &[],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.into_body().into_data_stream();
    let mut buffer = String::new();
    let replay = read_sse_frame(&mut stream, &mut buffer).await;
    assert_eq!(replay.data["id"], first["data"][0]["id"]);
    assert_eq!(replay.id.as_deref(), Some("1"));

    // With the replay drained, live delivery relies on the session notification
    // channel; the fallback poll interval (5s) is longer than the read timeout.
    let (status, second) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(json!({"events": [{"type": "user.message", "content": [{"type": "text", "text": "second"}]}]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{second}");
    let frame = read_sse_frame(&mut stream, &mut buffer).await;
    assert_eq!(frame.event.as_deref(), Some("user.message"));
    assert_eq!(frame.data["id"], second["data"][0]["id"]);
    assert_eq!(frame.id.as_deref(), Some("2"));
}

#[tokio::test]
async fn session_sse_streams_canonical_backlog_larger_than_buffer() {
    let (router, _store, _workspace, key) = setup().await;
    let (agent_id, environment_id) = create_agent_and_environment(&router, &key).await;
    let session_id = create_session(&router, &key, &agent_id, &environment_id).await;

    let events: Vec<Value> = (0..20).map(|_| json!({"type": "user.interrupt"})).collect();
    let (status, sent) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(json!({"events": events})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{sent}");

    let response = raw_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events/stream?replay=1"),
        &key,
        None,
        &[],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.into_body().into_data_stream();
    let mut buffer = String::new();
    for seq in 1..=20 {
        let frame = read_sse_frame(&mut stream, &mut buffer).await;
        assert_eq!(frame.event.as_deref(), Some("user.interrupt"));
        assert_eq!(frame.id, Some(seq.to_string()));
    }
}

#[tokio::test]
async fn session_routes_are_workspace_isolated() {
    let (router, _store, _workspace, key) = setup().await;
    let (other_router, _other_store, _other_workspace, other_key) = setup().await;
    let (agent_id, environment_id) = create_agent_and_environment(&router, &key).await;
    let (status, session) = send(
        &router,
        "POST",
        "/v1/sessions",
        &key,
        Some(json!({
            "agent": agent_id,
            "environment_id": environment_id
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let (status, threads) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{threads}");
    let thread_id = threads["data"][0]["id"]
        .as_str()
        .expect("thread id")
        .to_owned();
    let (status, store) = send(
        &router,
        "POST",
        "/v1/memory_stores",
        &key,
        Some(json!({"name": "private-store"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{store}");
    let store_id = store["id"].as_str().expect("store id").to_owned();
    let (status, resource) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/resources"),
        &key,
        Some(json!({"type": "memory_store", "memory_store_id": store_id})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{resource}");

    let checks: Vec<(&str, String, Option<Value>)> = vec![
        ("GET", format!("/v1/sessions/{session_id}"), None),
        (
            "POST",
            format!("/v1/sessions/{session_id}"),
            Some(json!({"title": "hijack"})),
        ),
        ("POST", format!("/v1/sessions/{session_id}/archive"), None),
        ("DELETE", format!("/v1/sessions/{session_id}"), None),
        ("GET", format!("/v1/sessions/{session_id}/events"), None),
        (
            "POST",
            format!("/v1/sessions/{session_id}/events"),
            Some(json!({"events": [{"type": "user.interrupt"}]})),
        ),
        (
            "GET",
            format!("/v1/sessions/{session_id}/events/stream"),
            None,
        ),
        ("GET", format!("/v1/sessions/{session_id}/threads"), None),
        (
            "GET",
            format!("/v1/sessions/{session_id}/threads/{thread_id}"),
            None,
        ),
        (
            "POST",
            format!("/v1/sessions/{session_id}/threads/{thread_id}/archive"),
            None,
        ),
        (
            "GET",
            format!("/v1/sessions/{session_id}/threads/{thread_id}/events"),
            None,
        ),
        (
            "GET",
            format!("/v1/sessions/{session_id}/threads/{thread_id}/stream"),
            None,
        ),
        ("GET", format!("/v1/sessions/{session_id}/resources"), None),
        (
            "POST",
            format!("/v1/sessions/{session_id}/resources"),
            Some(json!({"type": "memory_store", "memory_store_id": store_id})),
        ),
        (
            "GET",
            format!("/v1/sessions/{session_id}/resources/{store_id}"),
            None,
        ),
        (
            "POST",
            format!("/v1/sessions/{session_id}/resources/{store_id}"),
            Some(json!({"authorization_token": "nope"})),
        ),
        (
            "DELETE",
            format!("/v1/sessions/{session_id}/resources/{store_id}"),
            None,
        ),
    ];
    for (method, uri, body) in checks {
        let (status, response) = send(&other_router, method, &uri, &other_key, body).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{method} {uri}: {response}");
    }
    let (status, listed) = send(&other_router, "GET", "/v1/sessions", &other_key, None).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["data"], json!([]));
}

#[tokio::test]
async fn session_resources_crud_and_secret_protection() {
    let (router, store, workspace, key) = setup().await;
    let (agent_id, environment_id) = create_agent_and_environment(&router, &key).await;
    let file_id = new_id(IdPrefix::File);
    store
        .create_file(
            &file_id,
            &workspace,
            "doc.txt",
            "text/plain",
            3,
            "abc",
            &format!("{workspace}/abc/{file_id}"),
            "test",
        )
        .await
        .expect("file");
    let (status, memory_store) = send(
        &router,
        "POST",
        "/v1/memory_stores",
        &key,
        Some(json!({"name": "User Preferences", "description": "prefs"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{memory_store}");
    let memory_store_id = memory_store["id"].as_str().expect("store id").to_owned();

    let (status, session) = send(
        &router,
        "POST",
        "/v1/sessions",
        &key,
        Some(json!({
            "agent": agent_id,
            "environment_id": environment_id,
            "resources": [
                {"type": "file", "file_id": file_id, "mount_path": "/uploads/doc.txt"},
                {"type": "memory_store", "memory_store_id": memory_store_id, "access": "read_only", "instructions": "use carefully"},
                {"type": "github_repository", "url": "https://github.com/acme/widgets.git", "authorization_token": "ghp_secret_token"}
            ]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    assert!(!session.to_string().contains("ghp_secret_token"));
    let resources = session["resources"].as_array().expect("resources");
    assert_eq!(resources.len(), 3);
    let file_resource = resources
        .iter()
        .find(|resource| resource["type"] == "file")
        .expect("file resource");
    assert_eq!(file_resource["mount_path"], "/uploads/doc.txt");
    let file_resource_id = file_resource["id"]
        .as_str()
        .expect("resource id")
        .to_owned();
    let memory_resource = resources
        .iter()
        .find(|resource| resource["type"] == "memory_store")
        .expect("memory resource");
    assert_eq!(memory_resource["memory_store_id"], memory_store_id);
    assert_eq!(memory_resource["access"], "read_only");
    assert!(memory_resource.get("id").is_none());
    let github_resource = resources
        .iter()
        .find(|resource| resource["type"] == "github_repository")
        .expect("github resource");
    assert_eq!(github_resource["mount_path"], "/workspace/widgets");
    assert!(github_resource.get("authorization_token").is_none());
    let github_id = github_resource["id"]
        .as_str()
        .expect("github id")
        .to_owned();
    let session_id = session["id"].as_str().expect("session id").to_owned();

    let (status, listed) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/resources"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["data"].as_array().expect("data").len(), 3);

    let (status, fetched) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/resources/{file_resource_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fetched}");
    let (status, fetched_memory) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/resources/{memory_store_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fetched_memory}");

    let (status, updated) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/resources/{github_id}"),
        &key,
        Some(json!({"authorization_token": "ghp_rotated"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert!(!updated.to_string().contains("ghp_rotated"));

    let (status, rejected) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/resources/{file_resource_id}"),
        &key,
        Some(json!({"authorization_token": "nope"})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");

    let (status, added) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/resources"),
        &key,
        Some(json!({"type": "file", "file_id": file_id})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{added}");
    assert_eq!(
        added["mount_path"],
        format!("/mnt/session/uploads/{file_id}")
    );
    let added_id = added["id"].as_str().expect("added id").to_owned();
    let (status, deleted) = send(
        &router,
        "DELETE",
        &format!("/v1/sessions/{session_id}/resources/{added_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deleted}");

    let (status, duplicate) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/resources"),
        &key,
        Some(json!({"type": "memory_store", "memory_store_id": memory_store_id})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{duplicate}");
    let (status, deleted_memory) = send(
        &router,
        "DELETE",
        &format!("/v1/sessions/{session_id}/resources/{memory_store_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deleted_memory}");

    let (_, session) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(session["resources"].as_array().expect("resources").len(), 2);
}

#[tokio::test]
async fn configured_body_limit_above_axum_default_applies() {
    let (router, _store, _workspace, key) = setup().await;
    let (agent_id, environment_id) = create_agent_and_environment(&router, &key).await;
    let session_id = create_session(&router, &key, &agent_id, &environment_id).await;
    let large_text = "x".repeat(2_300_000);
    let (status, sent) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(json!({"events": [{
            "type": "user.message",
            "content": [{"type": "text", "text": large_text}]
        }]})),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "body above 2 MiB should be accepted: {sent}"
    );

    let oversized_text = "y".repeat(4_300_000);
    let body = json!({"events": [{
        "type": "user.message",
        "content": [{"type": "text", "text": oversized_text}]
    }]})
    .to_string();
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/v1/sessions/{session_id}/events"))
                .header("x-api-key", &key)
                .header("anthropic-beta", MANAGED_AGENTS_BETA)
                .header("anthropic-version", "2023-06-01")
                .header("content-type", "application/json")
                .body(Body::from(body))
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test]
async fn authentication_precedes_body_buffering() {
    let (router, _store, _workspace, _key) = setup().await;
    let body = vec![b'x'; 4_300_000];
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/agents")
                .header("x-api-key", "ma_key_invalid")
                .header("anthropic-beta", MANAGED_AGENTS_BETA)
                .body(Body::from(body))
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn session_initial_events_preserve_explicit_ids() {
    let (router, _store, _workspace, key) = setup().await;
    let (agent_id, environment_id) = create_agent_and_environment(&router, &key).await;
    let explicit_id = "sevt_initial_explicit_1";
    let initial = json!({
        "agent": agent_id,
        "environment_id": environment_id,
        "initial_events": [{
            "id": explicit_id,
            "type": "user.message",
            "content": [{"type": "text", "text": "hello initial"}]
        }]
    });
    let (status, session) = send(&router, "POST", "/v1/sessions", &key, Some(initial)).await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let (status, events) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events?limit=100"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{events}");
    let events = events["data"].as_array().expect("events");
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0]["id"], explicit_id);
    assert_eq!(events[0]["type"], "user.message");
    assert_eq!(events[0]["content"][0]["text"], "hello initial");

    let same = json!({"events": [{
        "id": explicit_id,
        "type": "user.message",
        "content": [{"type": "text", "text": "hello initial"}]
    }]});
    let (status, replayed) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(same),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{replayed}");
    assert_eq!(replayed["data"][0]["id"], explicit_id);
    let (status, conflict) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(json!({"events": [{
            "id": explicit_id,
            "type": "user.message",
            "content": [{"type": "text", "text": "different"}]
        }]})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
}
