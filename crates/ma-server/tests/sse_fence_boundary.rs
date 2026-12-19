// SPDX-License-Identifier: Apache-2.0

//! Boundary tests for SSE claim-fence revocation and reconnect behavior.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

mod common;
#[path = "sse_fence_boundary/stream_query_contracts.rs"]
mod stream_query_contracts;
#[path = "sse_fence_boundary/thread_stream_filtering.rs"]
mod thread_stream_filtering;

use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::http::StatusCode;
use base64::Engine;
use common::{Auth, SetupOptions, TestContext};
use ma_server::{AppState, build_router};
use ma_store::Store;
use ma_store::sessions::NewSessionEvent;
use ma_store::work::SessionFence;
use serde_json::{Value, json};
use tokio_stream::StreamExt;

const FRAME_TIMEOUT: Duration = Duration::from_secs(5);
const REVOCATION_TIMEOUT: Duration = Duration::from_secs(3);

struct Harness {
    router: Router,
    state: AppState,
    store: Store,
    workspace_id: String,
    admin_key: String,
}

async fn setup() -> Harness {
    let context = TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let state = context.state();
    let router = build_router(state.clone());
    Harness {
        router,
        state,
        store: context.store,
        workspace_id: context.workspace_id,
        admin_key: context.admin_key,
    }
}

async fn send(
    router: &Router,
    method: &str,
    uri: &str,
    auth: Auth<'_>,
    body: Option<Value>,
    headers: &[(&str, &str)],
) -> (StatusCode, Value) {
    common::send(router, method, uri, auth, body, headers).await
}

async fn create_agent(router: &Router, admin_key: &str) -> String {
    let (status, agent) = send(
        router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(admin_key),
        Some(json!({"name": "sse-boundary-agent", "model": "claude-sonnet-4-6"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    agent["id"].as_str().expect("agent id").to_owned()
}

async fn create_environment(router: &Router, admin_key: &str) -> String {
    let (status, environment) = send(
        router,
        "POST",
        "/v1/environments",
        Auth::ApiKey(admin_key),
        Some(json!({"name": "sse-boundary-env", "config": {"type": "self_hosted"}})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{environment}");
    environment["id"].as_str().expect("env id").to_owned()
}

async fn create_environment_key(router: &Router, admin_key: &str, env_id: &str) -> String {
    let (status, issued) = send(
        router,
        "POST",
        &format!("/v1/runtide/admin/environments/{env_id}/keys"),
        Auth::ApiKey(admin_key),
        Some(json!({})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{issued}");
    issued["key"].as_str().expect("env key").to_owned()
}

async fn create_session(
    router: &Router,
    admin_key: &str,
    agent_id: &str,
    env_id: &str,
    initial_events: Option<Value>,
) -> String {
    let mut body = json!({"agent": agent_id, "environment_id": env_id});
    if let Some(events) = initial_events {
        body["initial_events"] = events;
    }
    let (status, session) = send(
        router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(admin_key),
        Some(body),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    session["id"].as_str().expect("session id").to_owned()
}

fn parsed_secret_token(work: &Value) -> String {
    let secret = work["secret"].as_str().expect("secret string");
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(secret)
        .expect("base64url secret");
    let parsed: Value = serde_json::from_slice(&decoded).expect("secret json");
    parsed["sessions_token"]
        .as_str()
        .expect("sessions_token")
        .to_owned()
}

struct Claim {
    work_id: String,
    token: String,
}

async fn claim_work(router: &Router, env_id: &str, env_key: &str, session_id: &str) -> Claim {
    let (status, claimed) = send(
        router,
        "GET",
        &format!("/v1/environments/{env_id}/work/poll"),
        Auth::Bearer(env_key),
        None,
        &[("anthropic-worker-id", "sse-boundary-worker")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claimed}");
    assert_eq!(claimed["data"]["id"], session_id);
    let work_id = claimed["id"].as_str().expect("work id").to_owned();
    let token = parsed_secret_token(&claimed);
    let (status, _) = send(
        router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/ack"),
        Auth::Bearer(env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    Claim { work_id, token }
}

async fn session_fence(
    store: &Store,
    workspace_id: &str,
    session_id: &str,
    work_id: &str,
    token: &str,
) -> SessionFence {
    let auth = store
        .authenticate_session_token(token)
        .await
        .expect("authenticate session token")
        .expect("session token row");
    SessionFence {
        workspace_id: workspace_id.to_owned(),
        session_id: session_id.to_owned(),
        work_id: work_id.to_owned(),
        token_id: auth.token_id,
        claim_generation: auth.claim_generation,
    }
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
    let deadline = tokio::time::Instant::now() + FRAME_TIMEOUT;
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
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let chunk = tokio::time::timeout(remaining, stream.next())
            .await
            .expect("sse chunk timeout")
            .expect("sse stream ended")
            .expect("sse chunk");
        buffer.push_str(std::str::from_utf8(&chunk).expect("utf8"));
    }
}

async fn drain_stream(
    stream: &mut (impl tokio_stream::Stream<Item = Result<Bytes, axum::Error>> + Unpin),
    buffer: String,
) -> String {
    let mut tail = buffer;
    loop {
        match tokio::time::timeout(REVOCATION_TIMEOUT, stream.next()).await {
            Ok(Some(Ok(chunk))) => {
                tail.push_str(std::str::from_utf8(&chunk).expect("utf8"));
            }
            Ok(Some(Err(error))) => panic!("stream error after revocation: {error}"),
            Ok(None) => return tail,
            Err(_) => panic!("stream did not close promptly after revocation"),
        }
    }
}

fn replay_events(count: usize) -> Vec<NewSessionEvent> {
    (0..count)
        .map(|index| {
            let id = format!("sevt_sse_boundary_{index}");
            NewSessionEvent {
                id: id.clone(),
                event_type: "user.interrupt".to_owned(),
                payload: json!({"id": id, "type": "user.interrupt"}),
                thread_id: None,
                outcome: None,
            }
        })
        .collect()
}

#[tokio::test]
async fn fence_revoked_during_multi_page_replay_stops_delivery_promptly() {
    let harness = setup().await;
    let agent_id = create_agent(&harness.router, &harness.admin_key).await;
    let env_id = create_environment(&harness.router, &harness.admin_key).await;
    let env_key = create_environment_key(&harness.router, &harness.admin_key, &env_id).await;
    let session_id = create_session(
        &harness.router,
        &harness.admin_key,
        &agent_id,
        &env_id,
        Some(json!([
            {"type": "user.message", "content": [{"type": "text", "text": "initial"}]}
        ])),
    )
    .await;
    let claim = claim_work(&harness.router, &env_id, &env_key, &session_id).await;
    let fence = session_fence(
        &harness.store,
        &harness.workspace_id,
        &session_id,
        &claim.work_id,
        &claim.token,
    )
    .await;

    let mut fence_watch = harness
        .state
        .session_fanout
        .watch_fence(&fence)
        .await
        .expect("watch fence");
    assert!(*fence_watch.borrow());

    let events = replay_events(250);
    let appended = harness
        .store
        .append_events(
            &harness.workspace_id,
            &session_id,
            &events,
            None,
            None,
            "sse-boundary-test",
        )
        .await
        .expect("append replay backlog");
    assert_eq!(appended.len(), events.len());
    let total = 1 + events.len();

    let response = common::raw_send(
        &harness.router,
        "GET",
        &format!("/v1/sessions/{session_id}/events/stream?replay=1"),
        Auth::Bearer(&claim.token),
        None,
        &[],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.into_body().into_data_stream();
    let mut buffer = String::new();
    // The first 200 rows exhaust page one; frame 201 enters the second page.
    for _ in 0..201 {
        let frame = read_sse_frame(&mut stream, &mut buffer).await;
        assert!(
            matches!(
                frame.event.as_deref(),
                Some("user.message" | "user.interrupt")
            ),
            "{frame:?}"
        );
    }

    let (status, _) = send(
        &harness.router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{}/stop", claim.work_id),
        Auth::Bearer(&env_key),
        Some(json!({"force": true})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    tokio::time::timeout(REVOCATION_TIMEOUT, fence_watch.wait_for(|alive| !*alive))
        .await
        .expect("fence monitor observes revocation")
        .expect("fence watch open");

    let tail = drain_stream(&mut stream, buffer).await;
    let total_delivered = 201 + tail.matches("event: ").count();
    assert!(
        total_delivered < total,
        "revoked fence delivered {total_delivered} of {total} replay events"
    );
}

#[tokio::test]
async fn revoked_fence_watch_is_replaced_for_new_subscribers() {
    let harness = setup().await;
    let agent_id = create_agent(&harness.router, &harness.admin_key).await;
    let env_id = create_environment(&harness.router, &harness.admin_key).await;
    let env_key = create_environment_key(&harness.router, &harness.admin_key, &env_id).await;
    let session_id = create_session(
        &harness.router,
        &harness.admin_key,
        &agent_id,
        &env_id,
        Some(json!([
            {"type": "user.message", "content": [{"type": "text", "text": "initial"}]}
        ])),
    )
    .await;
    let claim = claim_work(&harness.router, &env_id, &env_key, &session_id).await;
    let fence = session_fence(
        &harness.store,
        &harness.workspace_id,
        &session_id,
        &claim.work_id,
        &claim.token,
    )
    .await;

    let mut existing = harness
        .state
        .session_fanout
        .watch_fence(&fence)
        .await
        .expect("existing watch");
    let shared = harness
        .state
        .session_fanout
        .watch_fence(&fence)
        .await
        .expect("shared watch");
    assert!(*existing.borrow());
    assert!(*shared.borrow());

    let (status, _) = send(
        &harness.router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{}/stop", claim.work_id),
        Auth::Bearer(&env_key),
        Some(json!({"force": true})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    tokio::time::timeout(REVOCATION_TIMEOUT, existing.wait_for(|alive| !*alive))
        .await
        .expect("fence monitor observes revocation")
        .expect("existing watch open");
    assert!(!*shared.borrow());

    let replacement = harness
        .state
        .session_fanout
        .watch_fence(&fence)
        .await
        .expect("replacement watch");
    assert!(*replacement.borrow());
    assert!(!*existing.borrow());
    assert!(!*shared.borrow());
}

#[tokio::test]
async fn canonical_delivery_and_reconnect_remain_intact() {
    let harness = setup().await;
    let agent_id = create_agent(&harness.router, &harness.admin_key).await;
    let env_id = create_environment(&harness.router, &harness.admin_key).await;
    let session_id = create_session(
        &harness.router,
        &harness.admin_key,
        &agent_id,
        &env_id,
        None,
    )
    .await;

    let response = common::raw_send(
        &harness.router,
        "GET",
        &format!("/v1/sessions/{session_id}/events/stream"),
        Auth::ApiKey(&harness.admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.into_body().into_data_stream();
    let mut buffer = String::new();

    let (status, first) = send(
        &harness.router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(&harness.admin_key),
        Some(json!({"events": [{
            "type": "user.message",
            "content": [{"type": "text", "text": "first"}]
        }]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let frame = read_sse_frame(&mut stream, &mut buffer).await;
    assert_eq!(frame.event.as_deref(), Some("user.message"));
    assert_eq!(frame.id.as_deref(), Some("1"));
    assert_eq!(frame.data["id"], first["data"][0]["id"]);

    drop(stream);
    let response = common::raw_send(
        &harness.router,
        "GET",
        &format!("/v1/sessions/{session_id}/events/stream"),
        Auth::ApiKey(&harness.admin_key),
        None,
        &[("last-event-id", "1")],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut resumed = response.into_body().into_data_stream();
    let mut resumed_buffer = String::new();

    let (status, second) = send(
        &harness.router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(&harness.admin_key),
        Some(json!({"events": [{
            "type": "user.message",
            "content": [{"type": "text", "text": "second"}]
        }]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{second}");
    let frame = read_sse_frame(&mut resumed, &mut resumed_buffer).await;
    assert_eq!(frame.event.as_deref(), Some("user.message"));
    assert_eq!(frame.id.as_deref(), Some("2"));
    assert_eq!(frame.data["id"], second["data"][0]["id"]);
}
