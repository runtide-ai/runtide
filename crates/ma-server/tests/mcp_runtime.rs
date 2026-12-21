// SPDX-License-Identifier: Apache-2.0

//! MCP runtime integration and regression tests.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

mod common;

#[path = "../../../tests/support/mod.rs"]
mod support;

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use axum::http::StatusCode;
use common::{Auth, KMS_KEY, ServedTestServer as TestServer, SetupOptions};
use ma_api::ids::{IdPrefix, new_id};
use ma_harness::model::{
    FinishDetails, FinishEvent, FinishReason, ModelEventStream as EventStream,
    ModelStreamEvent as StreamEvent, ModelUsage as Usage, TextDeltaEvent, TextEndEvent,
    TextStartEvent, ToolCallEvent,
};
use ma_harness::provider::{ModelProviderRoute, ModelRequest, ModelRouteResolver, ProviderFailure};
use ma_server::harness::HarnessRuntime;
use ma_server::harness::mcp_runtime::McpRuntime;
use ma_store::Store;
use ma_store::kms::LocalKms;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

async fn setup() -> TestServer {
    TestServer::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await
}

async fn send(
    router: &Router,
    method: &str,
    uri: &str,
    api_key: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    common::send(router, method, uri, Auth::ApiKey(api_key), body, &[]).await
}

async fn create_agent(server: &TestServer, name: &str, mcp_url: &str, tools: Value) -> String {
    let (status, agent) = send(
        &server.router,
        "POST",
        "/v1/agents",
        &server.admin_key,
        Some(json!({
            "name": name,
            "model": "claude-sonnet-4-6",
            "mcp_servers": [{
                "type": "url",
                "name": "docs",
                "url": mcp_url
            }],
            "tools": tools
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    agent["id"].as_str().expect("agent id").to_owned()
}

async fn create_environment(server: &TestServer) -> String {
    let (status, environment) = send(
        &server.router,
        "POST",
        "/v1/environments",
        &server.admin_key,
        Some(json!({
            "name": format!("env-{}", new_id(IdPrefix::Environment)),
            "config": {"type": "self_hosted"}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{environment}");
    environment["id"].as_str().expect("env id").to_owned()
}

async fn create_vault_with_credential(
    server: &TestServer,
    display_name: &str,
    token: &str,
    mcp_server_url: &str,
) -> String {
    let (status, vault) = send(
        &server.router,
        "POST",
        "/v1/vaults",
        &server.admin_key,
        Some(json!({"display_name": display_name})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{vault}");
    let vault_id = vault["id"].as_str().expect("vault id").to_owned();
    let (status, credential) = send(
        &server.router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials"),
        &server.admin_key,
        Some(json!({
            "display_name": format!("{display_name}-credential"),
            "auth": {
                "type": "static_bearer",
                "token": token,
                "mcp_server_url": mcp_server_url
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{credential}");
    vault_id
}

async fn create_session(
    server: &TestServer,
    agent_id: &str,
    env_id: &str,
    vault_ids: Vec<String>,
) -> String {
    let (status, session) = send(
        &server.router,
        "POST",
        "/v1/sessions",
        &server.admin_key,
        Some(json!({
            "agent": agent_id,
            "environment_id": env_id,
            "vault_ids": vault_ids,
            "initial_events": [{
                "type": "user.message",
                "content": [{"type": "text", "text": "go"}]
            }]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    session["id"].as_str().expect("session id").to_owned()
}

async fn events(server: &TestServer, session_id: &str) -> Vec<Value> {
    let (status, listing) = send(
        &server.router,
        "GET",
        &format!("/v1/sessions/{session_id}/events?limit=100"),
        &server.admin_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listing}");
    listing["data"].as_array().expect("data").clone()
}

async fn send_event(server: &TestServer, session_id: &str, event: Value) {
    let (status, response) = send(
        &server.router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &server.admin_key,
        Some(json!({"events": [event]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{response}");
}

async fn update_session_snapshot(server: &TestServer, session_id: &str, snapshot: &Value) {
    sqlx::query("UPDATE sessions SET agent_snapshot = $3 WHERE workspace_id = $1 AND id = $2")
        .bind(&server.workspace_id)
        .bind(session_id)
        .bind(snapshot)
        .execute(server.store.pool())
        .await
        .expect("update session snapshot");
    sqlx::query(
        "UPDATE session_threads SET agent_snapshot = $3 \
         WHERE workspace_id = $1 AND session_id = $2 AND parent_thread_id IS NULL",
    )
    .bind(&server.workspace_id)
    .bind(session_id)
    .bind(snapshot)
    .execute(server.store.pool())
    .await
    .expect("update thread snapshot");
}

#[derive(Debug, Clone)]
enum MockReply {
    Text(String),
    Tool { name: String, input: Value },
}

#[derive(Debug, Default)]
struct MockState {
    replies: VecDeque<MockReply>,
}

#[derive(Debug)]
struct MockRoute {
    state: Mutex<MockState>,
}

impl MockRoute {
    fn new(replies: Vec<MockReply>) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(MockState {
                replies: replies.into(),
            }),
        })
    }
}

fn finish_event(reason: FinishReason) -> Result<StreamEvent, ProviderFailure> {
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

struct MockResolver(Arc<MockRoute>);

impl ModelRouteResolver for MockResolver {
    fn resolve(&self, _model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        Ok(self.0.clone())
    }
}

fn make_runtime(
    store: &Store,
    route: &Arc<MockRoute>,
    owner_id: &str,
    lease_ttl_seconds: i64,
) -> HarnessRuntime {
    make_runtime_with_mcp_timeout(
        store,
        route,
        owner_id,
        lease_ttl_seconds,
        Duration::from_secs(10),
    )
}

fn make_runtime_with_mcp_timeout(
    store: &Store,
    route: &Arc<MockRoute>,
    owner_id: &str,
    lease_ttl_seconds: i64,
    mcp_timeout: Duration,
) -> HarnessRuntime {
    HarnessRuntime::new(
        store.clone(),
        Arc::new(MockResolver(route.clone())),
        owner_id.to_owned(),
        lease_ttl_seconds,
        3,
        20,
    )
    .with_mcp(Arc::new(
        McpRuntime::new(
            store.clone(),
            Arc::new(LocalKms::new(KMS_KEY)),
            false,
            Vec::new(),
            mcp_timeout,
        )
        .with_discovery_timeout(mcp_timeout),
    ))
}
#[derive(Debug)]
struct MockMcp {
    required_bearer: Option<String>,
    /// Holds `tools/list` responses until [`MockMcp::release`] is called.
    hold_list: bool,
    /// Holds `tools/call` responses until [`MockMcp::release`] is called.
    hold_call: bool,
    /// Optional HTTP status returned for `tools/call` requests.
    call_status: Option<u16>,
    release: watch::Sender<bool>,
    total_requests: AtomicUsize,
    list_calls: AtomicUsize,
    call_calls: AtomicUsize,
    auth_failures: AtomicUsize,
}

impl MockMcp {
    async fn start(
        required_bearer: Option<&str>,
        hold_call: bool,
    ) -> (SocketAddr, Arc<Self>, tokio::task::JoinHandle<()>) {
        Self::start_with_holds(required_bearer, false, hold_call).await
    }

    async fn start_with_holds(
        required_bearer: Option<&str>,
        hold_list: bool,
        hold_call: bool,
    ) -> (SocketAddr, Arc<Self>, tokio::task::JoinHandle<()>) {
        Self::start_full(required_bearer, hold_list, hold_call, None).await
    }

    async fn start_with_call_status(
        required_bearer: Option<&str>,
        call_status: u16,
    ) -> (SocketAddr, Arc<Self>, tokio::task::JoinHandle<()>) {
        Self::start_full(required_bearer, false, false, Some(call_status)).await
    }

    async fn start_full(
        required_bearer: Option<&str>,
        hold_list: bool,
        hold_call: bool,
        call_status: Option<u16>,
    ) -> (SocketAddr, Arc<Self>, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind mcp");
        let addr = listener.local_addr().expect("mcp addr");
        let (release, _) = watch::channel(false);
        let state = Arc::new(Self {
            required_bearer: required_bearer.map(str::to_owned),
            hold_list,
            hold_call,
            call_status,
            release,
            total_requests: AtomicUsize::new(0),
            list_calls: AtomicUsize::new(0),
            call_calls: AtomicUsize::new(0),
            auth_failures: AtomicUsize::new(0),
        });
        let accept_state = Arc::clone(&state);
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let state = Arc::clone(&accept_state);
                tokio::spawn(async move {
                    handle_mcp_connection(stream, state).await;
                });
            }
        });
        (addr, state, task)
    }

    /// Releases any held `tools/list` or `tools/call` responses.
    fn release(&self) {
        let _ = self.release.send(true);
    }

    async fn await_release(&self) {
        let mut release = self.release.subscribe();
        let _ = release.wait_for(|released| *released).await;
    }
}
async fn handle_mcp_connection(mut stream: TcpStream, state: Arc<MockMcp>) {
    let mut buffer = Vec::new();
    let mut header_end = None;
    let mut chunk = [0u8; 4096];
    while header_end.is_none() {
        let Ok(read) = stream.read(&mut chunk).await else {
            return;
        };
        if read == 0 {
            return;
        }
        buffer.extend_from_slice(&chunk[..read]);
        header_end = buffer.windows(4).position(|window| window == b"\r\n\r\n");
    }
    let Some(header_end) = header_end else {
        return;
    };
    let head = String::from_utf8_lossy(&buffer[..header_end]).to_string();
    let content_length = head
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().ok())
                .flatten()
        })
        .unwrap_or(0);
    let body_start = header_end + 4;
    while buffer.len() < body_start + content_length {
        let Ok(read) = stream.read(&mut chunk).await else {
            return;
        };
        if read == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
    state.total_requests.fetch_add(1, Ordering::SeqCst);
    let head_lower = head.to_ascii_lowercase();
    if let Some(token) = &state.required_bearer {
        let expected = format!("authorization: bearer {}", token.to_ascii_lowercase());
        if !head_lower.lines().any(|line| line.trim() == expected) {
            state.auth_failures.fetch_add(1, Ordering::SeqCst);
            let response =
                "HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            let _ = stream.write_all(response.as_bytes()).await;
            let _ = stream.shutdown().await;
            return;
        }
    }
    let body = &buffer[body_start..(body_start + content_length).min(buffer.len())];
    let request: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
    let method = request.get("method").and_then(Value::as_str).unwrap_or("");
    let is_get = head.starts_with("GET ");
    if method == "tools/call" && state.call_status.is_some() {
        state.call_calls.fetch_add(1, Ordering::SeqCst);
        let status = state.call_status.unwrap_or(403);
        let body = format!("{{\"error\":\"status {status}\"}}");
        let response = format!(
            "HTTP/1.1 {status} MCP Error\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = stream.write_all(response.as_bytes()).await;
        let _ = stream.shutdown().await;
        return;
    }
    let response_body = if is_get {
        None
    } else if method == "initialize" {
        let protocol = request
            .pointer("/params/protocolVersion")
            .and_then(Value::as_str)
            .unwrap_or("2025-11-25");
        Some(json!({
            "jsonrpc": "2.0",
            "id": request.get("id").cloned().unwrap_or(Value::Null),
            "result": {
                "protocolVersion": protocol,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "mock-mcp", "version": "1.0"}
            }
        }))
    } else if method == "tools/list" {
        state.list_calls.fetch_add(1, Ordering::SeqCst);
        if state.hold_list {
            state.await_release().await;
        }
        Some(json!({
            "jsonrpc": "2.0",
            "id": request.get("id").cloned().unwrap_or(Value::Null),
            "result": {
                "tools": [{
                    "name": "echo",
                    "description": "Echo text",
                    "inputSchema": {"type": "object", "properties": {"text": {"type": "string"}}}
                }]
            }
        }))
    } else if method == "tools/call" {
        state.call_calls.fetch_add(1, Ordering::SeqCst);
        if state.hold_call {
            state.await_release().await;
        }
        let text = request
            .pointer("/params/arguments/text")
            .and_then(Value::as_str)
            .unwrap_or("");
        Some(json!({
            "jsonrpc": "2.0",
            "id": request.get("id").cloned().unwrap_or(Value::Null),
            "result": {
                "content": [{"type": "text", "text": format!("mcp:{text}")}],
                "isError": false
            }
        }))
    } else {
        None
    };
    let response = if let Some(response_body) = response_body {
        let body = response_body.to_string();
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
    } else if is_get {
        "HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            .to_owned()
    } else {
        "HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_owned()
    };
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.shutdown().await;
}
async fn wait_for_call_calls(state: &MockMcp, expected: usize) {
    let observed = support::wait::wait_until(Duration::from_secs(8), || async {
        state.call_calls.load(Ordering::SeqCst) >= expected
    })
    .await;
    assert!(observed, "timed out waiting for MCP call");
}

fn auto_ask_toolset(policy: &str) -> Value {
    json!([{
        "type": "mcp_toolset",
        "mcp_server_name": "docs",
        "default_config": {
            "enabled": true,
            "permission_policy": {"type": policy}
        },
        "configs": []
    }])
}

#[tokio::test]
async fn disabled_mcp_toolset_is_skipped_without_discovery() {
    let (addr, state, mcp_task) = MockMcp::start(None, false).await;
    let server = setup().await;
    let agent_id = create_agent(
        &server,
        "p5-disabled-toolset",
        &format!("http://{addr}/mcp"),
        json!([{
            "type": "mcp_toolset",
            "mcp_server_name": "docs",
            "default_config": {"enabled": false},
            "configs": [{"name": "echo", "enabled": false}]
        }]),
    )
    .await;
    let env_id = create_environment(&server).await;
    let session_id = create_session(&server, &agent_id, &env_id, Vec::new()).await;
    let route = MockRoute::new(vec![MockReply::Text("disabled skipped".to_owned())]);
    let runtime = make_runtime(&server.store, &route, "p5-disabled", 30);
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let listing = events(&server, &session_id).await;
    assert!(
        listing.iter().any(|event| event["type"] == "agent.message"
            && event["content"][0]["text"] == "disabled skipped"),
        "{listing:?}"
    );
    assert!(
        !listing.iter().any(|event| event["type"] == "session.error"),
        "disabled toolset must not fail the session: {listing:?}"
    );
    assert_eq!(
        state.total_requests.load(Ordering::SeqCst),
        0,
        "disabled toolset must not authenticate or contact the server"
    );
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn credential_url_variants_match_and_malformed_url_fails_closed() {
    let (addr, state, mcp_task) = MockMcp::start(Some("mcp-secret"), false).await;
    let server = setup().await;
    let agent_id = create_agent(
        &server,
        "p5-credential-url",
        &format!("http://127.0.0.1:{}/mcp", addr.port()),
        auto_ask_toolset("always_allow"),
    )
    .await;
    let env_id = create_environment(&server).await;
    let vault_id = create_vault_with_credential(
        &server,
        "mcp-vault",
        "mcp-secret",
        &format!("HTTP://127.0.0.1:{}/mcp/", addr.port()),
    )
    .await;
    let session_id = create_session(&server, &agent_id, &env_id, vec![vault_id]).await;
    let route = MockRoute::new(vec![
        MockReply::Tool {
            name: "docs_echo".to_owned(),
            input: json!({"text": "hello"}),
        },
        MockReply::Text("credential matched".to_owned()),
    ]);
    let runtime = make_runtime(&server.store, &route, "p5-credential", 30);
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let listing = events(&server, &session_id).await;
    let result = listing
        .iter()
        .find(|event| event["type"] == "agent.mcp_tool_result")
        .expect("mcp result");
    assert_eq!(result["content"][0]["text"], "mcp:hello");
    assert_eq!(state.call_calls.load(Ordering::SeqCst), 1);
    assert!(listing.iter().any(|event| event["type"] == "agent.message"
        && event["content"][0]["text"] == "credential matched"));
    assert!(
        !serde_json::to_string(&listing)
            .expect("events json")
            .contains("mcp-secret"),
        "credential must not appear in events"
    );

    let before = state.total_requests.load(Ordering::SeqCst);
    let bad_vault =
        create_vault_with_credential(&server, "bad-mcp-vault", "mcp-secret", "not a valid url")
            .await;
    let bad_session = create_session(&server, &agent_id, &env_id, vec![bad_vault]).await;
    let bad_route = MockRoute::new(vec![]);
    let bad_runtime = make_runtime(&server.store, &bad_route, "p5-bad-credential", 30);
    assert!(
        bad_runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let bad_listing = events(&server, &bad_session).await;
    let error = bad_listing
        .iter()
        .find(|event| event["type"] == "session.error")
        .expect("mcp credential error");
    assert_eq!(error["error"]["type"], "mcp_connection_failed_error");
    assert_eq!(
        state.total_requests.load(Ordering::SeqCst),
        before,
        "malformed credential URL must fail before contacting the server"
    );
    assert!(
        !serde_json::to_string(&bad_listing)
            .expect("events json")
            .contains("mcp-secret"),
        "credential must not appear in failure events"
    );
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn mcp_authentication_failure_is_typed_and_redacts_token() {
    let (addr, state, mcp_task) = MockMcp::start(Some("expected-secret"), false).await;
    let server = setup().await;
    let agent_id = create_agent(
        &server,
        "p5-auth",
        &format!("http://{addr}/mcp"),
        auto_ask_toolset("always_allow"),
    )
    .await;
    let env_id = create_environment(&server).await;
    let vault_id = create_vault_with_credential(
        &server,
        "wrong-mcp-vault",
        "wrong-secret-token",
        &format!("http://{addr}/mcp"),
    )
    .await;
    let session_id = create_session(&server, &agent_id, &env_id, vec![vault_id]).await;
    let route = MockRoute::new(vec![]);
    let runtime = make_runtime(&server.store, &route, "p5-auth", 30);
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let listing = events(&server, &session_id).await;
    let error = listing
        .iter()
        .find(|event| event["type"] == "session.error")
        .expect("mcp auth error");
    assert_eq!(
        error["error"]["type"], "mcp_authentication_failed_error",
        "{error}"
    );
    assert!(
        listing
            .iter()
            .any(|event| event["type"] == "session.status_terminated"),
        "{listing:?}"
    );
    let serialized = serde_json::to_string(&listing).expect("events json");
    assert!(!serialized.contains("wrong-secret-token"));
    assert!(!serialized.contains("expected-secret"));
    assert_eq!(state.list_calls.load(Ordering::SeqCst), 0);
    assert!(state.total_requests.load(Ordering::SeqCst) >= 1);
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn disabled_mcp_tool_denies_model_call_without_execution() {
    let (addr, state, mcp_task) = MockMcp::start(None, false).await;
    let server = setup().await;
    let agent_id = create_agent(
        &server,
        "p5-deny",
        &format!("http://{addr}/mcp"),
        json!([{
            "type": "mcp_toolset",
            "mcp_server_name": "docs",
            "default_config": {
                "enabled": true,
                "permission_policy": {"type": "always_allow"}
            },
            "configs": [{"name": "echo", "enabled": false}]
        }]),
    )
    .await;
    let env_id = create_environment(&server).await;
    let session_id = create_session(&server, &agent_id, &env_id, Vec::new()).await;
    let route = MockRoute::new(vec![
        MockReply::Tool {
            name: "docs_echo".to_owned(),
            input: json!({"text": "should-not-run"}),
        },
        MockReply::Text("denied handled".to_owned()),
    ]);
    let runtime = make_runtime(&server.store, &route, "p5-deny", 30);
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let listing = events(&server, &session_id).await;
    let result = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_result")
        .expect("denied tool result");
    assert_eq!(result["is_error"], true, "{result}");
    assert!(
        result["content"][0]["text"]
            .as_str()
            .is_some_and(|text| text.contains("not enabled")),
        "{result}"
    );
    assert!(
        !listing
            .iter()
            .any(|event| event["type"] == "agent.mcp_tool_use"
                || event["type"] == "agent.mcp_tool_result"),
        "disabled MCP tool must not emit MCP execution events: {listing:?}"
    );
    assert_eq!(state.call_calls.load(Ordering::SeqCst), 0);
    assert!(state.list_calls.load(Ordering::SeqCst) >= 1);
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn mcp_call_timeout_returns_error_result() {
    let (addr, state, mcp_task) = MockMcp::start(None, true).await;
    let server = setup().await;
    let agent_id = create_agent(
        &server,
        "p5-call-timeout",
        &format!("http://{addr}/mcp"),
        auto_ask_toolset("always_allow"),
    )
    .await;
    let env_id = create_environment(&server).await;
    let session_id = create_session(&server, &agent_id, &env_id, Vec::new()).await;
    let route = MockRoute::new(vec![
        MockReply::Tool {
            name: "docs_echo".to_owned(),
            input: json!({"text": "slow"}),
        },
        MockReply::Text("timeout handled".to_owned()),
    ]);
    let runtime = make_runtime_with_mcp_timeout(
        &server.store,
        &route,
        "p5-call-timeout",
        30,
        Duration::from_millis(500),
    );
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let listing = events(&server, &session_id).await;
    let result = listing
        .iter()
        .find(|event| event["type"] == "agent.mcp_tool_result")
        .expect("timed-out mcp result");
    assert_eq!(result["is_error"], true, "{result}");
    assert!(
        result["content"][0]["text"]
            .as_str()
            .is_some_and(|text| text.contains("timed out")),
        "{result}"
    );
    assert_eq!(state.call_calls.load(Ordering::SeqCst), 1);
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn mcp_discovery_timeout_is_reported_as_connection_failure() {
    let (addr, state, mcp_task) = MockMcp::start_with_holds(None, true, false).await;
    let server = setup().await;
    let agent_id = create_agent(
        &server,
        "p5-discovery-timeout",
        &format!("http://{addr}/mcp"),
        auto_ask_toolset("always_allow"),
    )
    .await;
    let env_id = create_environment(&server).await;
    let session_id = create_session(&server, &agent_id, &env_id, Vec::new()).await;
    let route = MockRoute::new(vec![]);
    let runtime = make_runtime_with_mcp_timeout(
        &server.store,
        &route,
        "p5-discovery-timeout",
        30,
        Duration::from_millis(500),
    );
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let listing = events(&server, &session_id).await;
    let error = listing
        .iter()
        .find(|event| event["type"] == "session.error")
        .expect("discovery timeout error");
    assert_eq!(
        error["error"]["type"], "mcp_connection_failed_error",
        "{error}"
    );
    assert!(
        error["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("timed out")),
        "{error}"
    );
    assert_eq!(state.list_calls.load(Ordering::SeqCst), 1);
    assert_eq!(state.call_calls.load(Ordering::SeqCst), 0);
    mcp_task.abort();
    server.stop().await;
}

async fn pending_mcp_ask(
    server: &TestServer,
    mcp_url: &str,
    name: &str,
) -> (String, String, Arc<MockRoute>) {
    let agent_id = create_agent(server, name, mcp_url, auto_ask_toolset("always_ask")).await;
    let env_id = create_environment(server).await;
    let session_id = create_session(server, &agent_id, &env_id, Vec::new()).await;
    let route = MockRoute::new(vec![
        MockReply::Tool {
            name: "docs_echo".to_owned(),
            input: json!({"text": "hello"}),
        },
        MockReply::Text("after confirmation".to_owned()),
    ]);
    let runtime = make_runtime(
        &server.store,
        &route,
        &format!("p5-pending-{}", new_id(IdPrefix::Event)),
        30,
    );
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let listing = events(server, &session_id).await;
    let tool_use = listing
        .iter()
        .find(|event| event["type"] == "agent.mcp_tool_use")
        .expect("mcp tool use");
    assert_eq!(tool_use["evaluated_permission"], "ask");
    let tool_id = tool_use["id"].as_str().expect("tool id").to_owned();
    (session_id, tool_id, route)
}

#[tokio::test]
async fn confirmed_mcp_call_fails_closed_when_disabled_or_snapshot_changed() {
    let (addr, state, mcp_task) = MockMcp::start(None, false).await;
    let server = setup().await;
    let mcp_url = format!("http://{addr}/mcp");

    // Disabled tool after confirmation is requested.
    let (session_id, tool_id, _route) =
        pending_mcp_ask(&server, &mcp_url, "p5-confirm-disabled").await;
    let session = server
        .store
        .get_session(&server.workspace_id, &session_id)
        .await
        .expect("session");
    let mut snapshot = session.agent_snapshot.clone();
    snapshot["tools"][0]["configs"] = json!([{"name": "echo", "enabled": false}]);
    update_session_snapshot(&server, &session_id, &snapshot).await;
    send_event(
        &server,
        &session_id,
        json!({
            "type": "user.tool_confirmation",
            "tool_use_id": tool_id,
            "result": "allow"
        }),
    )
    .await;
    let route = MockRoute::new(vec![MockReply::Text("after disabled".to_owned())]);
    let runtime = make_runtime(&server.store, &route, "p5-confirm-disabled-run", 30);
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let listing = events(&server, &session_id).await;
    let result = listing
        .iter()
        .find(|event| event["type"] == "agent.mcp_tool_result")
        .expect("mcp result");
    assert_eq!(result["is_error"], true, "{result}");
    assert_eq!(
        state.call_calls.load(Ordering::SeqCst),
        0,
        "disabled confirmed tool must not execute"
    );

    // Server URL changed in the snapshot while the confirmation was pending.
    let (changed_session, changed_tool, _route) =
        pending_mcp_ask(&server, &mcp_url, "p5-confirm-changed").await;
    let session = server
        .store
        .get_session(&server.workspace_id, &changed_session)
        .await
        .expect("session");
    let mut snapshot = session.agent_snapshot.clone();
    snapshot["mcp_servers"][0]["url"] = json!(format!("{mcp_url}/changed"));
    update_session_snapshot(&server, &changed_session, &snapshot).await;
    send_event(
        &server,
        &changed_session,
        json!({
            "type": "user.tool_confirmation",
            "tool_use_id": changed_tool,
            "result": "allow"
        }),
    )
    .await;
    let route = MockRoute::new(vec![MockReply::Text("after changed".to_owned())]);
    let runtime = make_runtime(&server.store, &route, "p5-confirm-changed-run", 30);
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let listing = events(&server, &changed_session).await;
    let result = listing
        .iter()
        .find(|event| event["type"] == "agent.mcp_tool_result")
        .expect("mcp result");
    assert_eq!(result["is_error"], true, "{result}");
    assert_eq!(
        state.call_calls.load(Ordering::SeqCst),
        0,
        "changed snapshot confirmed tool must not execute"
    );

    // Unchanged snapshot and confirmation executes exactly once.
    let (ok_session, ok_tool, _route) = pending_mcp_ask(&server, &mcp_url, "p5-confirm-ok").await;
    send_event(
        &server,
        &ok_session,
        json!({
            "type": "user.tool_confirmation",
            "tool_use_id": ok_tool,
            "result": "allow"
        }),
    )
    .await;
    let route = MockRoute::new(vec![MockReply::Text("after allowed".to_owned())]);
    let runtime = make_runtime(&server.store, &route, "p5-confirm-ok-run", 30);
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let listing = events(&server, &ok_session).await;
    let result = listing
        .iter()
        .find(|event| event["type"] == "agent.mcp_tool_result")
        .expect("mcp result");
    assert_eq!(result["content"][0]["text"], "mcp:hello", "{result}");
    assert_eq!(state.call_calls.load(Ordering::SeqCst), 1);
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn recovery_after_dispatched_mcp_call_closes_unknown_without_reexecution() {
    let (addr, state, mcp_task) = MockMcp::start(None, true).await;
    let server = setup().await;
    let agent_id = create_agent(
        &server,
        "p5-recovery",
        &format!("http://{addr}/mcp"),
        auto_ask_toolset("always_allow"),
    )
    .await;
    let env_id = create_environment(&server).await;
    let session_id = create_session(&server, &agent_id, &env_id, Vec::new()).await;
    let route = MockRoute::new(vec![
        MockReply::Tool {
            name: "docs_echo".to_owned(),
            input: json!({"text": "once"}),
        },
        MockReply::Text("recovered".to_owned()),
    ]);
    let first = make_runtime(&server.store, &route, "p5-recovery-1", 30);
    let run_task = tokio::spawn({
        let first = first.clone();
        let workspace_id = server.workspace_id.clone();
        async move { first.run_once(Some(&workspace_id)).await }
    });
    wait_for_call_calls(&state, 1).await;
    run_task.abort();
    let _ = run_task.await;
    sqlx::query(
        "UPDATE harness_runs SET lease_expires_at = now() - interval '1 second' \
         WHERE workspace_id = $1 AND lease_owner = 'p5-recovery-1'",
    )
    .bind(&server.workspace_id)
    .execute(server.store.pool())
    .await
    .expect("expire run lease");
    let second = make_runtime(&server.store, &route, "p5-recovery-2", 30);
    assert!(
        second
            .run_once(Some(&server.workspace_id))
            .await
            .expect("recovery run")
    );
    let listing = events(&server, &session_id).await;
    let result = listing
        .iter()
        .find(|event| event["type"] == "agent.mcp_tool_result")
        .expect("mcp result");
    assert_eq!(result["is_error"], true, "{result}");
    assert!(
        result["content"][0]["text"]
            .as_str()
            .is_some_and(|text| text.starts_with("Tool outcome unknown")),
        "{result}"
    );
    assert_eq!(
        state.call_calls.load(Ordering::SeqCst),
        1,
        "recovery must never re-execute a dispatched MCP call"
    );
    assert!(
        listing
            .iter()
            .any(|event| event["type"] == "agent.message"
                && event["content"][0]["text"] == "recovered"),
        "{listing:?}"
    );
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn interrupt_during_slow_mcp_call_closes_interrupted_result() {
    let (addr, state, mcp_task) = MockMcp::start(None, true).await;
    let server = setup().await;
    let agent_id = create_agent(
        &server,
        "p5-interrupt",
        &format!("http://{addr}/mcp"),
        auto_ask_toolset("always_allow"),
    )
    .await;
    let env_id = create_environment(&server).await;
    let session_id = create_session(&server, &agent_id, &env_id, Vec::new()).await;
    let route = MockRoute::new(vec![MockReply::Tool {
        name: "docs_echo".to_owned(),
        input: json!({"text": "slow"}),
    }]);
    let runtime = make_runtime(&server.store, &route, "p5-interrupt-run", 30);
    let run_task = tokio::spawn({
        let runtime = runtime.clone();
        let workspace_id = server.workspace_id.clone();
        async move { runtime.run_once(Some(&workspace_id)).await }
    });
    wait_for_call_calls(&state, 1).await;
    send_event(&server, &session_id, json!({"type": "user.interrupt"})).await;
    tokio::time::timeout(Duration::from_secs(4), run_task)
        .await
        .expect("interrupt must abort the MCP call promptly")
        .expect("join")
        .expect("run");
    let listing = events(&server, &session_id).await;
    let result = listing
        .iter()
        .find(|event| event["type"] == "agent.mcp_tool_result")
        .expect("interrupted mcp result");
    assert_eq!(result["is_error"], true, "{result}");
    assert!(
        result["content"][0]["text"]
            .as_str()
            .is_some_and(|text| text.contains("interrupted")),
        "{result}"
    );
    assert_eq!(state.call_calls.load(Ordering::SeqCst), 1);
    assert!(
        listing
            .iter()
            .any(|event| event["type"] == "session.status_idle"),
        "{listing:?}"
    );
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn slow_mcp_call_renews_harness_lease() {
    let (addr, state, mcp_task) = MockMcp::start(None, true).await;
    let server = setup().await;
    let agent_id = create_agent(
        &server,
        "p5-lease-renew",
        &format!("http://{addr}/mcp"),
        auto_ask_toolset("always_allow"),
    )
    .await;
    let env_id = create_environment(&server).await;
    let session_id = create_session(&server, &agent_id, &env_id, Vec::new()).await;
    let route = MockRoute::new(vec![
        MockReply::Tool {
            name: "docs_echo".to_owned(),
            input: json!({"text": "renew"}),
        },
        MockReply::Text("renewed".to_owned()),
    ]);
    let runtime = make_runtime(&server.store, &route, "p5-lease-renew", 2);
    let run_task = tokio::spawn({
        let runtime = runtime.clone();
        let workspace_id = server.workspace_id.clone();
        async move { runtime.run_once(Some(&workspace_id)).await }
    });
    wait_for_call_calls(&state, 1).await;
    let initial_expiry: time::OffsetDateTime = sqlx::query_scalar(
        "SELECT lease_expires_at FROM harness_runs \
         WHERE workspace_id = $1 AND lease_owner = 'p5-lease-renew'",
    )
    .bind(&server.workspace_id)
    .fetch_one(server.store.pool())
    .await
    .expect("initial lease expiry");
    // The mock holds the tool call open until the harness renews its 2s lease
    // while waiting on the slow MCP response.
    let renewed = support::wait::wait_until(Duration::from_secs(10), || async {
        sqlx::query_scalar::<_, bool>(
            "SELECT lease_expires_at > $2 + interval '250 milliseconds' \
             FROM harness_runs WHERE workspace_id = $1 AND lease_owner = 'p5-lease-renew'",
        )
        .bind(&server.workspace_id)
        .bind(initial_expiry)
        .fetch_optional(server.store.pool())
        .await
        .expect("lease renewal")
        .unwrap_or(false)
    })
    .await;
    state.release();
    assert!(
        renewed,
        "harness lease was not renewed while the MCP call was in flight"
    );
    let completed = tokio::time::timeout(Duration::from_secs(10), run_task)
        .await
        .expect("slow MCP call did not finish")
        .expect("join")
        .expect("run");
    assert!(completed);
    let listing = events(&server, &session_id).await;
    let result = listing
        .iter()
        .find(|event| event["type"] == "agent.mcp_tool_result")
        .expect("mcp result");
    assert_eq!(result["content"][0]["text"], "mcp:renew", "{result}");
    assert!(
        listing
            .iter()
            .any(|event| event["type"] == "agent.message"
                && event["content"][0]["text"] == "renewed"),
        "{listing:?}"
    );
    assert_eq!(state.call_calls.load(Ordering::SeqCst), 1);
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn lease_loss_during_mcp_call_aborts_without_result() {
    let (addr, state, mcp_task) = MockMcp::start(None, true).await;
    let server = setup().await;
    let agent_id = create_agent(
        &server,
        "p5-lease-lost",
        &format!("http://{addr}/mcp"),
        auto_ask_toolset("always_allow"),
    )
    .await;
    let env_id = create_environment(&server).await;
    let session_id = create_session(&server, &agent_id, &env_id, Vec::new()).await;
    let route = MockRoute::new(vec![MockReply::Tool {
        name: "docs_echo".to_owned(),
        input: json!({"text": "lost"}),
    }]);
    let runtime = make_runtime(&server.store, &route, "p5-lease-lost", 2);
    let run_task = tokio::spawn({
        let runtime = runtime.clone();
        let workspace_id = server.workspace_id.clone();
        async move { runtime.run_once(Some(&workspace_id)).await }
    });
    wait_for_call_calls(&state, 1).await;
    sqlx::query(
        "UPDATE harness_runs SET lease_expires_at = now() - interval '1 second' \
         WHERE workspace_id = $1 AND lease_owner = 'p5-lease-lost'",
    )
    .bind(&server.workspace_id)
    .execute(server.store.pool())
    .await
    .expect("expire lease");
    tokio::time::timeout(Duration::from_secs(4), run_task)
        .await
        .expect("lease loss must abort the MCP call")
        .expect("join")
        .expect("run");
    let listing = events(&server, &session_id).await;
    assert!(
        !listing
            .iter()
            .any(|event| event["type"] == "agent.mcp_tool_result"),
        "lost lease must not commit a result: {listing:?}"
    );
    let states: Vec<String> = sqlx::query_scalar(
        "SELECT state FROM harness_tool_calls \
         WHERE workspace_id = $1 AND session_id = $2 AND family = 'mcp'",
    )
    .bind(&server.workspace_id)
    .bind(&session_id)
    .fetch_all(server.store.pool())
    .await
    .expect("tool call states");
    assert_eq!(states, vec!["dispatched".to_owned()]);
    assert_eq!(state.call_calls.load(Ordering::SeqCst), 1);
    mcp_task.abort();
    server.stop().await;
}

#[path = "mcp_runtime/oauth.rs"]
mod oauth;
#[path = "mcp_runtime/tool_results.rs"]
mod tool_results;
