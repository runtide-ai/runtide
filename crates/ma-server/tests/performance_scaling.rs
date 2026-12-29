// SPDX-License-Identifier: Apache-2.0

//! Multi-replica canonical SSE fan-out, reconnect/resume, and subscriber tests.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

mod common;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::http::StatusCode;
use common::{Auth, KMS_KEY, SetupOptions, TestContext, key_send};
use ma_server::AppState;
use ma_server::build_router;
use ma_server::session_fanout::SessionEventFanout;
use ma_store::Store;
use ma_store::blob::LocalBlobStore;
use ma_store::kms::LocalKms;
use serde_json::{Value, json};
use tokio_stream::StreamExt;

const FRAME_TIMEOUT: Duration = Duration::from_secs(5);
const ABSENCE_TIMEOUT: Duration = Duration::from_millis(300);

struct Replicas {
    context: TestContext,
    router_a: Router,
    router_b: Router,
    store_b: Store,
    blob_dirs: Vec<PathBuf>,
}

async fn connect_replicas() -> Replicas {
    let context = TestContext::connect(SetupOptions::new(false, 4 * 1024 * 1024)).await;
    let database_url = std::env::var("MA_DATABASE_URL")
        .expect("MA_DATABASE_URL must be set for database integration tests");
    let store_a = Store::connect(&database_url)
        .await
        .expect("connect replica A store");
    let store_b = Store::connect(&database_url)
        .await
        .expect("connect replica B store");
    let blob_dir_a = std::env::temp_dir().join(format!(
        "runtide-scaling-replica-a-{}",
        context.workspace_id
    ));
    let blob_dir_b = std::env::temp_dir().join(format!(
        "runtide-scaling-replica-b-{}",
        context.workspace_id
    ));
    let state_a = AppState {
        store: store_a.clone(),
        blob: Arc::new(LocalBlobStore::new(blob_dir_a.clone())),
        kms: Arc::new(LocalKms::new(KMS_KEY)),
        max_body_bytes: 4 * 1024 * 1024,
        request_body_timeout: Duration::from_secs(60),
        enrollment_base_url: "http://127.0.0.1:8080".to_owned(),
        session_fanout: Arc::new(SessionEventFanout::new(store_a.clone())),
        models: ma_server::default_models_client(),
        auth_limiter: Arc::new(ma_server::PreAuthLimiter::default()),
        oidc_issuer: None,
        oauth_runtime: ma_server::mcp_oauth::OAuthRuntimeConfig::default(),
        harnesses: Arc::new(ma_harness::registry::HarnessRegistry::new()),
        runtime_settings_defaults: ma_server::runtime_settings::RuntimeSettings::default(),
        isolation_guard: Arc::new(ma_runtime::isolation::IsolationGuard::default()),
        worker_launch: ma_server::config::WorkerLaunchConfig::default(),
        extensions: ma_server::config::ExtensionsConfig::default(),
    };
    let state_b = AppState {
        store: store_b.clone(),
        blob: Arc::new(LocalBlobStore::new(blob_dir_b.clone())),
        kms: Arc::new(LocalKms::new(KMS_KEY)),
        max_body_bytes: 4 * 1024 * 1024,
        request_body_timeout: Duration::from_secs(60),
        enrollment_base_url: "http://127.0.0.1:8080".to_owned(),
        session_fanout: Arc::new(SessionEventFanout::new(store_b.clone())),
        models: ma_server::default_models_client(),
        auth_limiter: Arc::new(ma_server::PreAuthLimiter::default()),
        oidc_issuer: None,
        oauth_runtime: ma_server::mcp_oauth::OAuthRuntimeConfig::default(),
        harnesses: Arc::new(ma_harness::registry::HarnessRegistry::new()),
        runtime_settings_defaults: ma_server::runtime_settings::RuntimeSettings::default(),
        isolation_guard: Arc::new(ma_runtime::isolation::IsolationGuard::default()),
        worker_launch: ma_server::config::WorkerLaunchConfig::default(),
        extensions: ma_server::config::ExtensionsConfig::default(),
    };
    Replicas {
        router_a: build_router(state_a),
        router_b: build_router(state_b),
        store_b,
        blob_dirs: vec![blob_dir_a, blob_dir_b],
        context,
    }
}

impl Replicas {
    async fn cleanup(self) {
        let _ = self.store_b.pool().close().await;
        sqlx::query("DELETE FROM workspaces WHERE id = $1")
            .bind(&self.context.workspace_id)
            .execute(self.context.store.pool())
            .await
            .expect("cleanup test workspace");
        for directory in &self.blob_dirs {
            let _ = tokio::fs::remove_dir_all(directory).await;
        }
    }
}

async fn create_session(router: &Router, key: &str) -> String {
    let (status, agent) = key_send(
        router,
        "POST",
        "/v1/agents",
        key,
        Some(json!({"name": "scaling-agent", "model": "claude-sonnet-4-6"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    let agent_id = agent["id"].as_str().expect("agent id").to_owned();

    let (status, environment) = key_send(
        router,
        "POST",
        "/v1/environments",
        key,
        Some(json!({"name": "scaling-env", "config": {"type": "self_hosted"}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{environment}");
    let environment_id = environment["id"].as_str().expect("env id").to_owned();

    let (status, session) = key_send(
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

async fn append_events(router: &Router, key: &str, session_id: &str, events: &[(&str, &str)]) {
    let body = json!({
        "events": events
            .iter()
            .map(|(id, text)| json!({
                "id": id,
                "type": "user.message",
                "content": [{"type": "text", "text": text}],
            }))
            .collect::<Vec<_>>()
    });
    let (status, response) = key_send(
        router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        key,
        Some(body),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{response}");
    let data = response["data"].as_array().expect("appended events");
    assert_eq!(data.len(), events.len(), "{response}");
    for (row, (expected_id, _)) in data.iter().zip(events) {
        assert_eq!(row["id"], *expected_id, "{response}");
    }
}

async fn open_stream(
    router: &Router,
    key: &str,
    session_id: &str,
    query: &str,
    headers: &[(&str, &str)],
) -> (
    impl tokio_stream::Stream<Item = Result<Bytes, axum::Error>> + Unpin + use<>,
    Vec<u8>,
) {
    let uri = if query.is_empty() {
        format!("/v1/sessions/{session_id}/events/stream")
    } else {
        format!("/v1/sessions/{session_id}/events/stream?{query}")
    };
    let response = common::raw_send(router, "GET", &uri, Auth::ApiKey(key), None, headers).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "text/event-stream");
    (response.into_body().into_data_stream(), Vec::new())
}

#[derive(Debug)]
struct SseFrame {
    raw: String,
    event: Option<String>,
    id: Option<String>,
    data: Value,
}

async fn read_sse_frame(
    stream: &mut (impl tokio_stream::Stream<Item = Result<Bytes, axum::Error>> + Unpin),
    buffer: &mut Vec<u8>,
) -> SseFrame {
    let deadline = tokio::time::Instant::now() + FRAME_TIMEOUT;
    loop {
        if let Some(position) = buffer.windows(2).position(|window| window == b"\n\n") {
            let raw = String::from_utf8(buffer[..position].to_vec()).expect("utf8 frame");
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
                raw,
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
        buffer.extend_from_slice(&chunk);
    }
}

async fn assert_no_extra_frame(
    stream: &mut (impl tokio_stream::Stream<Item = Result<Bytes, axum::Error>> + Unpin),
    buffer: &mut Vec<u8>,
    subscriber: &str,
) {
    if let Ok(frame) = tokio::time::timeout(ABSENCE_TIMEOUT, read_sse_frame(stream, buffer)).await {
        panic!("{subscriber} received an unexpected extra canonical frame: {frame:?}");
    }
}

fn assert_canonical_frame(frame: &SseFrame, seq: i64, event_id: &str, text: &str) {
    let expected_prefix = format!("event: user.message\nid: {seq}\ndata: ");
    assert!(
        frame.raw.starts_with(&expected_prefix),
        "non-canonical SSE frame: {:?}",
        frame.raw
    );
    assert_eq!(frame.event.as_deref(), Some("user.message"), "{frame:?}");
    assert_eq!(
        frame.id.as_deref(),
        Some(seq.to_string().as_str()),
        "{frame:?}"
    );
    assert_eq!(frame.data["id"], event_id, "{frame:?}");
    assert_eq!(frame.data["type"], "user.message", "{frame:?}");
    assert_eq!(frame.data["content"][0]["text"], text, "{frame:?}");
}

/// Regression gate for the hot append → fan-out path: 100 events through HTTP and SSE must
/// complete within a seconds-level budget. The budget is intentionally loose to catch
/// catastrophic regressions without becoming a timing-flake gate; full-scale benchmarks live in
/// `scripts/performance-benchmark.py`.
#[tokio::test]
async fn hotpath_microbench_append_and_fanout_within_seconds_budget() {
    let replicas = connect_replicas().await;
    let key = replicas.context.admin_key.clone();
    let session_id = create_session(&replicas.router_a, &key).await;
    let (mut stream, mut buffer) =
        open_stream(&replicas.router_b, &key, &session_id, "", &[]).await;

    let ids: Vec<String> = (0..100).map(|i| format!("sevt_microbench_{i}")).collect();
    let texts: Vec<String> = (0..100)
        .map(|i| format!("microbench event payload number {i}"))
        .collect();
    let events: Vec<(&str, &str)> = ids
        .iter()
        .zip(texts.iter())
        .map(|(id, text)| (id.as_str(), text.as_str()))
        .collect();

    let started = std::time::Instant::now();
    for chunk in events.chunks(25) {
        append_events(&replicas.router_b, &key, &session_id, chunk).await;
    }
    for (index, (event_id, text)) in events.iter().enumerate() {
        let seq = i64::try_from(index + 1).expect("seq");
        let frame = read_sse_frame(&mut stream, &mut buffer).await;
        assert_canonical_frame(&frame, seq, event_id, text);
    }
    let elapsed = started.elapsed();
    assert!(
        elapsed <= Duration::from_secs(5),
        "append+fanout microbenchmark exceeded 5s budget: {elapsed:?}"
    );

    drop(stream);
    drop(buffer);
    replicas.cleanup().await;
}

#[tokio::test]
async fn cross_replica_sse_delivers_canonical_events_once_to_all_subscribers() {
    let replicas = connect_replicas().await;
    let key = replicas.context.admin_key.clone();
    let session_id = create_session(&replicas.router_b, &key).await;

    let (mut stream_a1, mut buffer_a1) =
        open_stream(&replicas.router_a, &key, &session_id, "", &[]).await;
    let (mut stream_a2, mut buffer_a2) =
        open_stream(&replicas.router_a, &key, &session_id, "", &[]).await;
    let (mut stream_b1, mut buffer_b1) =
        open_stream(&replicas.router_b, &key, &session_id, "", &[]).await;

    let events = [
        ("sevt_scaling_1", "cross-replica one"),
        ("sevt_scaling_2", "cross-replica two"),
        ("sevt_scaling_3", "cross-replica three"),
        ("sevt_scaling_4", "cross-replica four"),
        ("sevt_scaling_5", "cross-replica five"),
    ];
    append_events(&replicas.router_b, &key, &session_id, &events[..3]).await;
    append_events(&replicas.router_b, &key, &session_id, &events[3..]).await;

    for (subscriber, stream, buffer) in [
        ("replica-a-subscriber-1", &mut stream_a1, &mut buffer_a1),
        ("replica-a-subscriber-2", &mut stream_a2, &mut buffer_a2),
        ("replica-b-subscriber-1", &mut stream_b1, &mut buffer_b1),
    ] {
        for (index, (event_id, text)) in events.iter().enumerate() {
            let seq = i64::try_from(index + 1).expect("seq");
            let frame = read_sse_frame(stream, buffer).await;
            assert_canonical_frame(&frame, seq, event_id, text);
        }
        assert_no_extra_frame(stream, buffer, subscriber).await;
    }

    drop(stream_a1);
    drop(stream_a2);
    drop(stream_b1);
    drop(buffer_a1);
    drop(buffer_a2);
    drop(buffer_b1);
    replicas.cleanup().await;
}

#[tokio::test]
async fn cross_replica_reconnect_resumes_without_gaps_or_duplicates() {
    let replicas = connect_replicas().await;
    let key = replicas.context.admin_key.clone();
    let session_id = create_session(&replicas.router_a, &key).await;

    let (mut initial_stream, mut initial_buffer) =
        open_stream(&replicas.router_a, &key, &session_id, "", &[]).await;

    let initial_events = [
        ("sevt_resume_1", "resume one"),
        ("sevt_resume_2", "resume two"),
        ("sevt_resume_3", "resume three"),
    ];
    append_events(&replicas.router_b, &key, &session_id, &initial_events[..2]).await;
    append_events(&replicas.router_b, &key, &session_id, &initial_events[2..]).await;

    for (index, (event_id, text)) in initial_events.iter().enumerate() {
        let seq = i64::try_from(index + 1).expect("seq");
        let frame = read_sse_frame(&mut initial_stream, &mut initial_buffer).await;
        assert_canonical_frame(&frame, seq, event_id, text);
    }
    assert_no_extra_frame(
        &mut initial_stream,
        &mut initial_buffer,
        "initial replica-a stream",
    )
    .await;
    drop(initial_stream);
    drop(initial_buffer);

    let later_events = [
        ("sevt_resume_4", "resume four"),
        ("sevt_resume_5", "resume five"),
        ("sevt_resume_6", "resume six"),
    ];
    append_events(&replicas.router_b, &key, &session_id, &later_events[..2]).await;
    append_events(&replicas.router_b, &key, &session_id, &later_events[2..]).await;

    let (mut resume_stream, mut resume_buffer) = open_stream(
        &replicas.router_a,
        &key,
        &session_id,
        "",
        &[("last-event-id", "3")],
    )
    .await;
    for (offset, (event_id, text)) in later_events.iter().enumerate() {
        let seq = i64::try_from(offset + 4).expect("seq");
        let frame = read_sse_frame(&mut resume_stream, &mut resume_buffer).await;
        assert_canonical_frame(&frame, seq, event_id, text);
    }
    assert_no_extra_frame(
        &mut resume_stream,
        &mut resume_buffer,
        "last-event-id resume stream",
    )
    .await;

    let (mut replay_stream, mut replay_buffer) =
        open_stream(&replicas.router_a, &key, &session_id, "replay=1", &[]).await;
    let all_events: Vec<(&str, &str)> = initial_events
        .iter()
        .chain(later_events.iter())
        .copied()
        .collect();
    for (index, (event_id, text)) in all_events.iter().enumerate() {
        let seq = i64::try_from(index + 1).expect("seq");
        let frame = read_sse_frame(&mut replay_stream, &mut replay_buffer).await;
        assert_canonical_frame(&frame, seq, event_id, text);
    }
    assert_no_extra_frame(&mut replay_stream, &mut replay_buffer, "replay=1 stream").await;

    drop(resume_stream);
    drop(resume_buffer);
    drop(replay_stream);
    drop(replay_buffer);
    replicas.cleanup().await;
}
