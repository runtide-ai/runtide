// SPDX-License-Identifier: Apache-2.0

//! Shared helpers and mock model support for worker runtime integration tests.

use super::common;
pub(super) use super::test_support;

pub(super) use std::collections::VecDeque;
pub(super) use std::sync::{Arc, Mutex};
pub(super) use std::time::Duration;

pub(super) use async_trait::async_trait;
pub(super) use axum::Router;
pub(super) use axum::body::Body;
pub(super) use axum::http::{HeaderMap, Request, StatusCode};
pub(super) use common::{Auth, ServedTestServer as TestServer, SetupOptions};
pub(super) use ma_api::MANAGED_AGENTS_BETA;
pub(super) use ma_api::ids::{IdPrefix, new_id};
pub(super) use ma_harness::model::{
    FinishDetails, FinishEvent, FinishReason, ModelEventStream as EventStream,
    ModelStreamEvent as StreamEvent, ModelUsage as Usage, TextDeltaEvent, TextEndEvent,
    TextStartEvent, ToolCallEvent,
};
pub(super) use ma_harness::provider::{
    ModelProviderRoute, ModelRequest, ModelRouteResolver, ProviderFailure,
};
pub(super) use ma_server::harness::HarnessRuntime;
pub(super) use ma_store::Store;
pub(super) use ma_store::kms::LocalKms;
pub(super) use ma_store::sessions::NewSessionEvent;
pub(super) use ma_worker::{DeploymentProfile, Worker, WorkerConfig};
pub(super) use secrecy::ExposeSecret;
pub(super) use serde_json::{Value, json};
pub(super) use tokio::sync::watch;
pub(super) use tower::ServiceExt;

pub(super) async fn setup() -> TestServer {
    TestServer::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await
}

pub(super) async fn send(
    router: &Router,
    method: &str,
    uri: &str,
    auth: Auth<'_>,
    body: Option<Value>,
    headers: &[(&str, &str)],
) -> (StatusCode, Value) {
    common::send(router, method, uri, auth, body, headers).await
}

pub(super) async fn send_with_headers(
    router: &Router,
    method: &str,
    uri: &str,
    auth: Auth<'_>,
    body: Option<Value>,
    headers: &[(&str, &str)],
) -> (StatusCode, HeaderMap, Value) {
    common::send_with_headers(router, method, uri, auth, body, headers).await
}

pub(super) fn multipart_request(
    uri: &str,
    key: &str,
    boundary: &str,
    parts: &[(&str, Option<&str>, &str, &[u8])],
) -> Request<Body> {
    let mut body = Vec::new();
    for (name, filename, content_type, bytes) in parts {
        body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
        match filename {
            Some(filename) => body.extend_from_slice(
                format!(
                    "Content-Disposition: form-data; name=\"{name}\"; filename=\"{filename}\"\r\n"
                )
                .as_bytes(),
            ),
            None => body.extend_from_slice(
                format!("Content-Disposition: form-data; name=\"{name}\"\r\n").as_bytes(),
            ),
        }
        body.extend_from_slice(format!("Content-Type: {content_type}\r\n\r\n").as_bytes());
        body.extend_from_slice(bytes);
        body.extend_from_slice(b"\r\n");
    }
    body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
    Request::builder()
        .method("POST")
        .uri(uri)
        .header("x-api-key", key)
        .header("anthropic-beta", MANAGED_AGENTS_BETA)
        .header(
            "content-type",
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(Body::from(body))
        .expect("request")
}

pub(super) async fn upload_file(
    router: &Router,
    key: &str,
    filename: &str,
    bytes: &[u8],
) -> String {
    let boundary = "p4bfileboundary";
    let response = router
        .clone()
        .oneshot(multipart_request(
            "/v1/files",
            key,
            boundary,
            &[("file", Some(filename), "text/plain", bytes)],
        ))
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    let file: Value = serde_json::from_slice(&body).expect("json");
    file["id"].as_str().expect("file id").to_owned()
}

pub(super) async fn upload_skill(router: &Router, key: &str, directory: &str) -> String {
    let boundary = "p4bskillboundary";
    let filename = format!("{directory}/SKILL.md");
    let response = router
        .clone()
        .oneshot(multipart_request(
            "/v1/skills",
            key,
            boundary,
            &[
                (
                    "files",
                    Some(filename.as_str()),
                    "text/markdown",
                    b"# Demo Skill\nskill-body\n",
                ),
                ("display_title", None, "text/plain", b"Demo Skill"),
            ],
        ))
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    let skill: Value = serde_json::from_slice(&body).expect("json");
    skill["id"].as_str().expect("skill id").to_owned()
}

pub(super) async fn create_agent(
    router: &Router,
    key: &str,
    tools: Value,
    skills: Value,
) -> String {
    let (status, agent) = send(
        router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(key),
        Some(json!({
            "name": "p4b-agent",
            "model": "claude-sonnet-4-6",
            "tools": tools,
            "skills": skills,
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    agent["id"].as_str().expect("agent id").to_owned()
}

pub(super) async fn create_environment(router: &Router, key: &str) -> String {
    let (status, environment) = send(
        router,
        "POST",
        "/v1/environments",
        Auth::ApiKey(key),
        Some(json!({"name": format!("env-{}", new_id(IdPrefix::Environment)), "config": {"type": "self_hosted"}})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{environment}");
    environment["id"].as_str().expect("env id").to_owned()
}

pub(super) async fn create_env_key(router: &Router, key: &str, env_id: &str) -> String {
    let (status, issued) = send(
        router,
        "POST",
        &format!("/v1/runtide/admin/environments/{env_id}/keys"),
        Auth::ApiKey(key),
        Some(json!({})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{issued}");
    issued["key"].as_str().expect("key").to_owned()
}

pub(super) async fn create_session(router: &Router, key: &str, body: Value) -> String {
    let (status, session) = send(
        router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(key),
        Some(body),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    session["id"].as_str().expect("session id").to_owned()
}

pub(super) async fn events(router: &Router, key: &str, session_id: &str) -> Vec<Value> {
    let (status, listing) = send(
        router,
        "GET",
        &format!("/v1/sessions/{session_id}/events?limit=100"),
        Auth::ApiKey(key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listing}");
    listing["data"].as_array().expect("data").clone()
}

pub(super) async fn wait_for_event(
    router: &Router,
    key: &str,
    session_id: &str,
    event_type: &str,
) -> Value {
    let observed = test_support::wait::wait_for_value(Duration::from_secs(8), || async {
        events(router, key, session_id)
            .await
            .into_iter()
            .find(|event| event["type"] == event_type)
    })
    .await;
    match observed {
        Some(event) => event,
        None => {
            let listing = events(router, key, session_id).await;
            panic!("timed out waiting for {event_type}: {listing:?}");
        }
    }
}

#[derive(Debug, Clone)]
pub(super) enum MockReply {
    Text(String),
    Tool { name: String, input: Value },
}

#[derive(Debug, Default)]
pub(super) struct MockState {
    replies: VecDeque<MockReply>,
}

#[derive(Debug)]
pub(super) struct MockRoute {
    state: Mutex<MockState>,
}

impl MockRoute {
    pub(super) fn new(replies: Vec<MockReply>) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(MockState {
                replies: replies.into(),
            }),
        })
    }
}

pub(super) fn finish_event(reason: FinishReason) -> Result<StreamEvent, ProviderFailure> {
    Ok(StreamEvent::Finish(FinishEvent {
        finish: FinishDetails::new(reason),
        usage: Some(Usage {
            input_tokens: Some(10),
            output_tokens: Some(5),
            ..Default::default()
        }),
        message: None,
        native: None,
    }))
}

#[async_trait]
impl ModelProviderRoute for MockRoute {
    fn provider_id(&self) -> &str {
        "mock"
    }

    fn route(&self) -> &str {
        "mock://local"
    }

    fn wire_model(&self) -> &str {
        "mock-model"
    }

    async fn stream(&self, _request: Arc<ModelRequest>) -> Result<EventStream, ProviderFailure> {
        let reply = {
            let mut state = self.state.lock().unwrap();
            state.replies.pop_front()
        };
        let Some(reply) = reply else {
            return Err(ProviderFailure {
                message: "no recorded mock response".to_owned(),
                retryable: false,
                retry_after: None,
                error_type: "model_request_failed_error".to_owned(),
                context_overflow: false,
            });
        };
        let mut events: Vec<Result<StreamEvent, ProviderFailure>> = Vec::new();
        match reply {
            MockReply::Text(text) => {
                events.push(Ok(StreamEvent::TextStart(TextStartEvent {
                    id: "text_1".to_owned(),
                    native: None,
                })));
                events.push(Ok(StreamEvent::TextDelta(TextDeltaEvent {
                    id: "text_1".to_owned(),
                    text,
                    native: None,
                })));
                events.push(Ok(StreamEvent::TextEnd(TextEndEvent {
                    id: "text_1".to_owned(),
                    text: None,
                    native: None,
                })));
                events.push(finish_event(FinishReason::Stop));
            }
            MockReply::Tool { name, input } => {
                events.push(Ok(StreamEvent::ToolCall(ToolCallEvent {
                    id: "toolu_mock".to_owned(),
                    name,
                    namespace: None,
                    input,
                    provider_executed: None,
                    native: None,
                })));
                events.push(finish_event(FinishReason::ToolCalls));
            }
        }
        Ok(EventStream::new(tokio_stream::iter(events)))
    }
}

pub(super) struct MockResolver(Arc<MockRoute>);

impl ModelRouteResolver for MockResolver {
    fn resolve(&self, _model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        Ok(self.0.clone())
    }
}

pub(super) fn harness_runtime(store: &Store, route: &Arc<MockRoute>) -> HarnessRuntime {
    HarnessRuntime::new(
        store.clone(),
        Arc::new(MockResolver(route.clone())),
        "p4b-harness".to_owned(),
        30,
        3,
        10,
    )
}

pub(super) fn worker_config(server: &TestServer, env_id: &str, env_key: &str) -> WorkerConfig {
    let mut config = WorkerConfig::new(
        server.base_url.clone(),
        env_id.to_owned(),
        env_key.to_owned(),
    );
    config.worker_id = format!("p4b-worker-{}", new_id(IdPrefix::Event));
    config.work_root = std::env::temp_dir().join(format!(
        "runtide-p4b-worker-{}-{}",
        server.workspace_id,
        new_id(IdPrefix::Event)
    ));
    config.deployment_profile = DeploymentProfile::Development;
    config.poll_block_ms = 100;
    config.heartbeat_ttl_seconds = 10;
    config.heartbeat_interval_seconds = 1;
    config
}

pub(super) fn assert_no_workdirs(root: &std::path::Path) {
    if !root.exists() {
        return;
    }
    let entries: Vec<_> = std::fs::read_dir(root).expect("read worker root").collect();
    assert!(
        entries.is_empty(),
        "worker should clean up sandboxes: {entries:?}"
    );
}

pub(super) async fn stop_worker(tx: watch::Sender<bool>, task: tokio::task::JoinHandle<()>) {
    let _ = tx.send(true);
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("worker stop timeout")
        .expect("worker join");
}

pub(super) async fn wait_for_workdir_file(root: &std::path::Path, file: &str) {
    let observed = test_support::wait::wait_until(Duration::from_secs(5), || async {
        has_workdir_file(root, file)
    })
    .await;
    assert!(observed, "timed out waiting for sandbox file {file}");
}

pub(super) fn workdirs(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let Ok(entries) = std::fs::read_dir(root) else {
        return Vec::new();
    };
    entries
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| path.is_dir())
        .collect()
}

pub(super) async fn wait_for_work_state(
    store: &Store,
    workspace_id: &str,
    env_id: &str,
    work_id: &str,
    expected: &str,
) {
    let reached = test_support::wait::wait_until(Duration::from_secs(6), || async {
        store
            .get_environment_work(workspace_id, env_id, work_id)
            .await
            .expect("work")
            .state
            == expected
    })
    .await;
    if !reached {
        let work = store
            .get_environment_work(workspace_id, env_id, work_id)
            .await
            .expect("work");
        panic!("work did not reach {expected}: {}", work.state);
    }
}

pub(super) fn has_workdir_file(root: &std::path::Path, file: &str) -> bool {
    let Ok(entries) = std::fs::read_dir(root) else {
        return false;
    };
    entries
        .flatten()
        .any(|entry| entry.path().join(file).exists())
}

pub(super) async fn wait_for_workdir_file_absent(root: &std::path::Path, file: &str) {
    let absent = test_support::wait::wait_until(Duration::from_secs(5), || async {
        !has_workdir_file(root, file)
    })
    .await;
    assert!(absent, "sandbox file {file} was not cleaned up");
}

pub(super) async fn wait_for_no_workdirs(root: &std::path::Path) {
    let absent = test_support::wait::wait_until(Duration::from_secs(5), || async {
        workdirs(root).is_empty()
    })
    .await;
    assert!(
        absent,
        "sandboxes were not cleaned up: {:?}",
        workdirs(root)
    );
}

pub(super) async fn wait_for_work_claimed(
    store: &Store,
    workspace_id: &str,
    env_id: &str,
    work_id: &str,
) {
    let claimed = test_support::wait::wait_until(Duration::from_secs(6), || async {
        store
            .get_environment_work(workspace_id, env_id, work_id)
            .await
            .expect("work")
            .state
            != "queued"
    })
    .await;
    assert!(claimed, "work was not claimed");
}

pub(super) async fn spawn_sleeping_bash_worker(
    server: &TestServer,
    work_root: &std::path::Path,
    marker: &str,
) -> (watch::Sender<bool>, tokio::task::JoinHandle<()>) {
    let agent_id = create_agent(
        &server.router,
        &server.admin_key,
        json!([{"type": "agent_toolset_20260401"}]),
        json!([]),
    )
    .await;
    let env_id = create_environment(&server.router, &server.admin_key).await;
    let env_key = create_env_key(&server.router, &server.admin_key, &env_id).await;
    let _session_id = create_session(
        &server.router,
        &server.admin_key,
        json!({
            "agent": agent_id,
            "environment_id": env_id,
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "wait"}]}],
        }),
    )
    .await;
    let route = MockRoute::new(vec![
        MockReply::Tool {
            name: "bash".to_owned(),
            input: json!({
                "command": format!("touch {marker}; sleep 30"),
                "timeout_ms": 60_000
            }),
        },
        MockReply::Text("unused".to_owned()),
    ]);
    let runtime = harness_runtime(&server.store, &route);
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let mut config = worker_config(server, &env_id, &env_key);
    config.work_root = work_root.to_path_buf();
    let worker = Worker::new(config).expect("worker");
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(async move {
        worker.run(shutdown_rx).await.expect("worker run");
    });
    (shutdown_tx, task)
}

pub(super) async fn wait_for_workdir_with_file_content(
    root: &std::path::Path,
    file: &str,
    expected: &str,
) -> std::path::PathBuf {
    let found = test_support::wait::wait_for_value(Duration::from_secs(5), || async {
        for dir in workdirs(root) {
            if let Ok(content) = tokio::fs::read_to_string(dir.join(file)).await
                && content == expected
            {
                return Some(dir);
            }
        }
        None
    })
    .await;
    found.unwrap_or_else(|| panic!("timed out waiting for {file} to equal {expected:?}"))
}

pub(super) async fn wait_for_memory_content(
    server: &TestServer,
    store_id: &str,
    path: &str,
    expected: &str,
) {
    let observed = test_support::wait::wait_until(Duration::from_secs(8), || async {
        server
            .store
            .list_memories(&server.workspace_id, store_id, None, None, 100)
            .await
            .is_ok_and(|memories| {
                memories
                    .iter()
                    .any(|memory| memory.path == path && memory.content == expected)
            })
    })
    .await;
    if !observed {
        let memories = server
            .store
            .list_memories(&server.workspace_id, store_id, None, None, 100)
            .await;
        panic!("timed out waiting for memory {path} to equal {expected:?}: {memories:?}");
    }
}
