// SPDX-License-Identifier: Apache-2.0

//! End-to-end integration tests for standard Zed ACP v1 drivers.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};
use ma_api::ids::{IdPrefix, new_id};
use ma_harness::acp::{
    AcpBridgeConfig, AcpBridgeDriver, AcpPermissionMode, AcpTransportConfig, HttpAcpConfig,
    StdioAcpConfig,
};
use ma_harness::driver::HarnessCapabilities;
use ma_harness::registry::HarnessRegistry;
use ma_server::harness::HarnessRuntime;
use ma_store::sessions::NewSessionEvent;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

use super::common::{self, Auth, SetupOptions};
use super::{ScriptedResolver, ScriptedRoute, create_environment, events, send};

const STDIO_MOCK: &str = r#"
import json, sys
args = sys.argv[1:]
mode = args[0] if args else "multi"
prompt_marker = ""
cancel_marker = ""
for index, value in enumerate(args):
    if value == "--prompt-marker" and index + 1 < len(args):
        prompt_marker = args[index + 1]
    elif value == "--cancel-marker" and index + 1 < len(args):
        cancel_marker = args[index + 1]
def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()
def recv():
    line = sys.stdin.readline()
    if not line:
        sys.exit(0)
    return json.loads(line)
init = recv()
if mode == "exit":
    sys.exit(2)
send({"jsonrpc": "2.0", "id": init["id"], "result": {"protocolVersion": 1}})
sessions = 0
seen = {}
while True:
    frame = recv()
    method = frame.get("method")
    if method == "session/new":
        if mode == "exit_new":
            sys.exit(2)
        sessions += 1
        send({"jsonrpc": "2.0", "id": frame["id"], "result": {"sessionId": "acp_sess_%d" % sessions}})
    elif method == "session/cancel":
        if cancel_marker:
            open(cancel_marker, "w").write(str(frame.get("params", {}).get("sessionId", "")))
    elif method == "session/prompt":
        sid = frame["params"]["sessionId"]
        if prompt_marker:
            open(prompt_marker, "w").write(sid)
        if mode == "interrupt":
            line = sys.stdin.readline()
            if line:
                pending = json.loads(line)
                if pending.get("method") == "session/cancel" and cancel_marker:
                    open(cancel_marker, "w").write(str(pending.get("params", {}).get("sessionId", "")))
            sys.exit(0)
        if mode == "malformed":
            sys.stdout.write("not-json\n")
            sys.stdout.flush()
            sys.exit(0)
        if mode == "hang":
            for line in sys.stdin:
                pass
            sys.exit(0)
        def update(payload):
            send({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": sid, "update": payload}})
        if mode == "permission":
            update({"sessionUpdate": "agent_thought_chunk", "content": {"type": "text", "text": "checking"}})
            send({"jsonrpc": "2.0", "id": 10, "method": "session/request_permission", "params": {"sessionId": sid, "toolCall": {"toolCallId": "call_1", "title": "run"}, "options": [{"optionId": "allow_1", "name": "Allow", "kind": "allow_once"}, {"optionId": "reject_1", "name": "Reject", "kind": "reject_once"}]}})
            permission = recv()
            outcome = permission["result"]["outcome"]
            selected = outcome.get("optionId") if outcome.get("outcome") == "selected" else outcome.get("outcome")
            send({"jsonrpc": "2.0", "id": 11, "method": "fs/read_text_file", "params": {"sessionId": sid, "path": "/tmp/x"}})
            unsupported = recv()
            code = unsupported.get("error", {}).get("code")
            update({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "selected=%s;fs=%s" % (selected, code)}})
        else:
            text = json.dumps(frame["params"].get("prompt", []))
            update({"sessionUpdate": "agent_thought_chunk", "content": {"type": "text", "text": "thinking"}})
            update({"sessionUpdate": "plan", "entries": []})
            update({"sessionUpdate": "tool_call", "toolCallId": "internal_1", "title": "internal", "status": "in_progress"})
            update({"sessionUpdate": "tool_call_update", "toolCallId": "internal_1", "status": "completed"})
            if mode == "multi":
                replay_history = "turn-one" in text or "answer-one" in text
                if "turn-two" in text and (replay_history or "turn-one" in seen.get(sid, "")):
                    answer = "answer-two"
                elif "turn-one" in text:
                    answer = "answer-one"
                else:
                    answer = "missing-history"
            else:
                answer = "ok"
            seen[sid] = seen.get(sid, "") + text
            update({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": answer}})
        send({"jsonrpc": "2.0", "id": frame["id"], "result": {"stopReason": "end_turn", "usage": {"inputTokens": 10, "outputTokens": 2, "cachedReadTokens": 1, "cachedWriteTokens": 3, "totalTokens": 16}}})
    elif method is not None and "id" in frame:
        send({"jsonrpc": "2.0", "id": frame["id"], "error": {"code": -32601, "message": "unsupported %s" % method}})
"#;

#[derive(Default)]
struct HttpMockState {
    seen: Mutex<Vec<String>>,
    prompts: Mutex<Vec<String>>,
    cancels: Mutex<Vec<String>>,
}

async fn http_mock_handler(
    State(state): State<Arc<HttpMockState>>,
    Json(frame): Json<Value>,
) -> Json<Value> {
    let id = frame.get("id").cloned().unwrap_or(Value::Null);
    let method = frame.get("method").and_then(Value::as_str).unwrap_or("");
    state.seen.lock().expect("seen").push(method.to_owned());
    match method {
        "initialize" => {
            assert_eq!(frame["params"]["protocolVersion"], 1);
            Json(json!({"jsonrpc": "2.0", "id": id, "result": {"protocolVersion": 1}}))
        }
        "session/new" => {
            assert!(
                frame["params"]["cwd"]
                    .as_str()
                    .is_some_and(|cwd| cwd.starts_with('/'))
            );
            assert_eq!(frame["params"]["mcpServers"], json!([]));
            Json(json!({"jsonrpc": "2.0", "id": id, "result": {"sessionId": "acp_sess_1"}}))
        }
        "session/prompt" => {
            assert_eq!(frame["params"]["sessionId"], "acp_sess_1");
            let text = frame["params"]["prompt"]
                .as_array()
                .and_then(|blocks| blocks.first())
                .and_then(|block| block.get("text"))
                .and_then(Value::as_str)
                .unwrap_or("");
            state.prompts.lock().expect("prompts").push(text.to_owned());
            let answer = if text.contains("turn-two") {
                if text.contains("turn-one") && text.contains("answer-one") {
                    "answer-two"
                } else {
                    "missing-history"
                }
            } else if text.contains("turn-one") {
                "answer-one"
            } else {
                "ok"
            };
            Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "stopReason": "end_turn",
                    "usage": {"inputTokens": 10, "outputTokens": 2, "cachedReadTokens": 1, "cachedWriteTokens": 3, "totalTokens": 16},
                    "updates": [
                        {"sessionUpdate": "agent_thought_chunk", "content": {"type": "text", "text": "thinking"}},
                        {"sessionUpdate": "plan", "entries": []},
                        {"sessionUpdate": "tool_call", "toolCallId": "internal_1", "title": "internal", "status": "in_progress"},
                        {"sessionUpdate": "tool_call_update", "toolCallId": "internal_1", "status": "completed"},
                        {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": answer}}
                    ]
                }
            }))
        }
        "session/cancel" => {
            state.cancels.lock().expect("cancels").push(
                frame["params"]["sessionId"]
                    .as_str()
                    .unwrap_or("")
                    .to_owned(),
            );
            Json(json!({"jsonrpc": "2.0", "id": 0, "result": {}}))
        }
        other => Json(json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {"code": -32601, "message": format!("unsupported {other}")},
        })),
    }
}

async fn start_http_mock() -> (String, Arc<HttpMockState>, JoinHandle<()>) {
    let state = Arc::new(HttpMockState::default());
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind mock");
    let address = listener.local_addr().expect("mock address");
    let app = Router::new()
        .route("/rpc", post(http_mock_handler))
        .with_state(Arc::clone(&state));
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{address}/rpc"), state, task)
}

fn acp_registry(
    id: &str,
    transport: AcpTransportConfig,
    capabilities: HarnessCapabilities,
) -> Arc<HarnessRegistry> {
    let config = AcpBridgeConfig::new(id, 1, "ACP integration driver", transport, capabilities);
    let driver = AcpBridgeDriver::new(config).expect("ACP driver");
    let mut registry = HarnessRegistry::new();
    registry.register(Arc::new(driver)).expect("register ACP");
    Arc::new(registry)
}

fn http_registry(id: &str, url: &str) -> Arc<HarnessRegistry> {
    acp_registry(
        id,
        AcpTransportConfig::Http(HttpAcpConfig {
            url: url.to_owned(),
            bearer_token: None,
            production: false,
            allowed_hosts: Vec::new(),
            cwd: "/tmp".to_owned(),
            permission_mode: AcpPermissionMode::Deny,
        }),
        AcpBridgeConfig::default_capabilities(),
    )
}

fn stdio_registry(
    id: &str,
    mode: &str,
    permission_mode: AcpPermissionMode,
    prompt_marker: Option<&Path>,
    cancel_marker: Option<&Path>,
) -> Arc<HarnessRegistry> {
    let mut args = vec!["-c".to_owned(), STDIO_MOCK.to_owned(), mode.to_owned()];
    if let Some(path) = prompt_marker {
        args.push("--prompt-marker".to_owned());
        args.push(path.to_string_lossy().into_owned());
    }
    if let Some(path) = cancel_marker {
        args.push("--cancel-marker".to_owned());
        args.push(path.to_string_lossy().into_owned());
    }
    acp_registry(
        id,
        AcpTransportConfig::Stdio(StdioAcpConfig {
            command: common::python3(),
            args,
            env: BTreeMap::new(),
            cwd: "/tmp".to_owned(),
            permission_mode,
            max_processes: 1,
            max_sessions_per_process: 16,
            idle_ttl_seconds: 300,
            ephemeral: false,
            shared_trusted_execution_domain: false,
        }),
        AcpBridgeConfig::default_capabilities(),
    )
}

async fn create_agent(router: &Router, key: &str, name: &str, tools: Value) -> String {
    let (status, body) = send(
        router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(key),
        Some(json!({"name": name, "model": "claude-sonnet-4-6", "tools": tools})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body["id"].as_str().expect("agent id").to_owned()
}

async fn bind_harness(router: &Router, key: &str, agent_id: &str, harness_id: &str) -> StatusCode {
    let (status, _) = send(
        router,
        "PUT",
        &format!("/v1/runtide/admin/agents/{agent_id}/harness"),
        Auth::ApiKey(key),
        Some(json!({"harness_id": harness_id, "harness_version": 1})),
        &[],
    )
    .await;
    status
}

async fn create_session(
    router: &Router,
    key: &str,
    agent_id: &str,
    env_id: &str,
    text: &str,
) -> String {
    let (status, session) = send(
        router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(key),
        Some(json!({
            "agent": agent_id,
            "environment_id": env_id,
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": text}]}],
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    session["id"].as_str().expect("session id").to_owned()
}

fn acp_runtime(
    ctx: &common::TestContext,
    registry: Arc<HarnessRegistry>,
    session_id: &str,
    timeout: Duration,
) -> HarnessRuntime {
    let route = ScriptedRoute::new(&ctx.store, &ctx.workspace_id, session_id, vec![], None);
    HarnessRuntime::new(
        ctx.store.clone(),
        Arc::new(ScriptedResolver(route)),
        "acp-bridge-test".to_owned(),
        30,
        1,
        10,
    )
    .with_model_timeout(timeout)
    .with_registry(registry)
}

async fn final_message(router: &Router, key: &str, session_id: &str) -> Value {
    let listing = events(router, key, session_id).await;
    let message = listing
        .iter()
        .rfind(|event| event["type"] == "agent.message")
        .expect("agent message");
    message["content"][0]["text"].clone()
}

async fn append_user(router: &Router, key: &str, session_id: &str, text: &str) {
    let (status, body) = send(
        router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(key),
        Some(json!({"events": [{"type": "user.message", "content": [{"type": "text", "text": text}]}]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[tokio::test]
async fn zed_acp_http_and_stdio_multi_round_preserve_history() {
    let ctx = common::TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let (url, http_state, mock_task) = start_http_mock().await;
    let registry = http_registry("acp-http", &url);
    let mut state = ctx.state();
    state.harnesses = Arc::clone(&registry);
    let router = ma_server::build_router(state);
    let agent = create_agent(&router, &ctx.admin_key, "http-agent", json!([])).await;
    assert_eq!(
        bind_harness(&router, &ctx.admin_key, &agent, "acp-http").await,
        StatusCode::OK
    );
    let env = create_environment(&router, &ctx.admin_key).await;
    let session = create_session(&router, &ctx.admin_key, &agent, &env, "turn-one").await;
    let runtime = acp_runtime(&ctx, registry, &session, Duration::from_secs(5));
    assert!(
        runtime
            .run_once(Some(&ctx.workspace_id))
            .await
            .expect("run")
    );
    assert_eq!(
        final_message(&router, &ctx.admin_key, &session).await,
        "answer-one"
    );
    append_user(&router, &ctx.admin_key, &session, "turn-two").await;
    assert!(
        runtime
            .run_once(Some(&ctx.workspace_id))
            .await
            .expect("run")
    );
    assert_eq!(
        final_message(&router, &ctx.admin_key, &session).await,
        "answer-two"
    );
    let (status, session_json) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session}"),
        Auth::ApiKey(&ctx.admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(session_json["usage"]["input_tokens"], 12);
    assert_eq!(session_json["usage"]["output_tokens"], 4);
    assert_eq!(session_json["usage"]["cache_read_input_tokens"], 2);
    assert_eq!(
        session_json["usage"]["cache_creation"]["ephemeral_5m_input_tokens"],
        6
    );
    {
        let prompts = http_state.prompts.lock().expect("prompts");
        assert!(prompts.len() >= 2);
        assert!(
            prompts[1].contains("turn-one")
                && prompts[1].contains("answer-one")
                && prompts[1].contains("turn-two")
        );
        assert!(http_state.cancels.lock().expect("cancels").is_empty());
        let seen = http_state.seen.lock().expect("seen");
        assert!(!seen.iter().any(|method| method == "session/cancel"));
    }
    mock_task.abort();

    let registry = stdio_registry("acp-stdio", "multi", AcpPermissionMode::Deny, None, None);
    let mut state = ctx.state();
    state.harnesses = Arc::clone(&registry);
    let router = ma_server::build_router(state);
    let agent = create_agent(&router, &ctx.admin_key, "stdio-agent", json!([])).await;
    assert_eq!(
        bind_harness(&router, &ctx.admin_key, &agent, "acp-stdio").await,
        StatusCode::OK
    );
    let env = create_environment(&router, &ctx.admin_key).await;
    let session = create_session(&router, &ctx.admin_key, &agent, &env, "turn-one").await;
    let runtime = acp_runtime(&ctx, registry, &session, Duration::from_secs(5));
    assert!(
        runtime
            .run_once(Some(&ctx.workspace_id))
            .await
            .expect("run")
    );
    assert_eq!(
        final_message(&router, &ctx.admin_key, &session).await,
        "answer-one"
    );
    append_user(&router, &ctx.admin_key, &session, "turn-two").await;
    assert!(
        runtime
            .run_once(Some(&ctx.workspace_id))
            .await
            .expect("run")
    );
    assert_eq!(
        final_message(&router, &ctx.admin_key, &session).await,
        "answer-two"
    );
    let (status, session_json) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session}"),
        Auth::ApiKey(&ctx.admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(session_json["usage"]["input_tokens"], 12);
    assert_eq!(session_json["usage"]["output_tokens"], 4);
    assert_eq!(session_json["usage"]["cache_read_input_tokens"], 2);
    assert_eq!(
        session_json["usage"]["cache_creation"]["ephemeral_5m_input_tokens"],
        6
    );
}

#[tokio::test]
async fn zed_acp_default_capabilities_admission_is_fail_closed() {
    let ctx = common::TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let (url, _state, mock_task) = start_http_mock().await;
    let registry = http_registry("acp-http", &url);
    let mut state = ctx.state();
    state.harnesses = Arc::clone(&registry);
    let router = ma_server::build_router(state);

    let builtin_agent = create_agent(
        &router,
        &ctx.admin_key,
        "builtin-agent",
        json!([{"type": "agent_toolset_20260401"}]),
    )
    .await;
    assert_eq!(
        bind_harness(&router, &ctx.admin_key, &builtin_agent, "acp-http").await,
        StatusCode::BAD_REQUEST
    );

    let (status, _) = send(
        &router,
        "PUT",
        "/v1/runtide/admin/workspaces/harness",
        Auth::ApiKey(&ctx.admin_key),
        Some(json!({"harness_id": "acp-http", "harness_version": 1})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    for (name, body) in [
        (
            "builtin",
            json!({"name": "a", "model": "claude-sonnet-4-6", "tools": [{"type": "agent_toolset_20260401"}]}),
        ),
        (
            "ask",
            json!({"name": "a", "model": "claude-sonnet-4-6", "tools": [{"type": "agent_toolset_20260401", "default_config": {"permission_policy": {"type": "always_ask"}}}]}),
        ),
        (
            "custom",
            json!({"name": "a", "model": "claude-sonnet-4-6", "tools": [{"type": "custom", "name": "lookup", "description": "x", "input_schema": {"type": "object"}}]}),
        ),
        (
            "mcp",
            json!({"name": "a", "model": "claude-sonnet-4-6", "tools": [{"type": "mcp_toolset", "mcp_server_name": "docs"}], "mcp_servers": [{"type": "url", "name": "docs", "url": "https://mcp.example.com"}]}),
        ),
    ] {
        let (status, response) = send(
            &router,
            "POST",
            "/v1/agents",
            Auth::ApiKey(&ctx.admin_key),
            Some(body),
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{name}: {response}");
    }
    let (status, multiagent) = send(
        &router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&ctx.admin_key),
        Some(json!({
            "name": "acp-multiagent",
            "model": "claude-sonnet-4-6",
            "multiagent": {"type": "multiagent_20261001", "subagents": {"type": "enabled", "predefined_agents": [{"type": "self"}]}, "workflows": {"type": "disabled"}}
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{multiagent}");
    let multiagent_id = multiagent["id"]
        .as_str()
        .expect("multiagent agent id")
        .to_owned();
    let env = create_environment(&router, &ctx.admin_key).await;
    let (status, rejected) = send(
        &router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(&ctx.admin_key),
        Some(json!({
            "agent": multiagent_id,
            "environment_id": env
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
    assert!(
        rejected["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("multiagent/subagent")),
        "{rejected}"
    );

    let agent = create_agent(&router, &ctx.admin_key, "text-agent", json!([])).await;
    let session = create_session(&router, &ctx.admin_key, &agent, &env, "run").await;
    let runtime = acp_runtime(&ctx, registry, &session, Duration::from_secs(5));
    assert!(
        runtime
            .run_once(Some(&ctx.workspace_id))
            .await
            .expect("run")
    );
    assert_eq!(final_message(&router, &ctx.admin_key, &session).await, "ok");
    mock_task.abort();
}

#[tokio::test]
async fn zed_acp_bidirectional_permission_and_unknown_reverse_methods() {
    let ctx = common::TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    for (id, mode, expected) in [
        (
            "acp-deny",
            AcpPermissionMode::Deny,
            "selected=reject_1;fs=-32601",
        ),
        (
            "acp-allow",
            AcpPermissionMode::AllowOnce,
            "selected=allow_1;fs=-32601",
        ),
    ] {
        let registry = stdio_registry(id, "permission", mode, None, None);
        let mut state = ctx.state();
        state.harnesses = Arc::clone(&registry);
        let router = ma_server::build_router(state);
        let agent = create_agent(&router, &ctx.admin_key, id, json!([])).await;
        assert_eq!(
            bind_harness(&router, &ctx.admin_key, &agent, id).await,
            StatusCode::OK
        );
        let env = create_environment(&router, &ctx.admin_key).await;
        let session = create_session(&router, &ctx.admin_key, &agent, &env, "permission").await;
        let runtime = acp_runtime(&ctx, registry, &session, Duration::from_secs(5));
        assert!(
            runtime
                .run_once(Some(&ctx.workspace_id))
                .await
                .expect("run")
        );
        assert_eq!(
            final_message(&router, &ctx.admin_key, &session).await,
            expected
        );
        let listing = events(&router, &ctx.admin_key, &session).await;
        assert!(
            listing
                .iter()
                .any(|event| event["type"] == "agent.thinking"),
            "{listing:?}"
        );
        assert!(
            listing
                .iter()
                .any(|event| event["type"] == "session.status_idle"),
            "{listing:?}"
        );
    }
}

#[tokio::test]
async fn zed_acp_malformed_exit_timeout_and_interrupt_are_bounded() {
    let ctx = common::TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    for (id, mode, timeout_ms) in [
        ("acp-malformed", "malformed", 5_000_u64),
        ("acp-exit", "exit", 5_000_u64),
        ("acp-hang", "hang", 100_u64),
    ] {
        let registry = stdio_registry(id, mode, AcpPermissionMode::Deny, None, None);
        let mut state = ctx.state();
        state.harnesses = Arc::clone(&registry);
        let router = ma_server::build_router(state);
        let agent = create_agent(&router, &ctx.admin_key, id, json!([])).await;
        assert_eq!(
            bind_harness(&router, &ctx.admin_key, &agent, id).await,
            StatusCode::OK
        );
        let env = create_environment(&router, &ctx.admin_key).await;
        let session = create_session(&router, &ctx.admin_key, &agent, &env, "run").await;
        let runtime = acp_runtime(&ctx, registry, &session, Duration::from_millis(timeout_ms));
        assert!(
            runtime
                .run_once(Some(&ctx.workspace_id))
                .await
                .expect("run")
        );
        let listing = events(&router, &ctx.admin_key, &session).await;
        assert!(
            listing.iter().any(|event| event["type"] == "session.error"),
            "{id}: {listing:?}"
        );
        if mode == "hang" {
            assert!(
                listing.iter().any(|event| {
                    event["type"] == "session.error"
                        && event["error"]["message"]
                            .as_str()
                            .is_some_and(|message| message.contains("timed out"))
                }),
                "{id}: {listing:?}"
            );
        }
        assert!(
            listing
                .iter()
                .any(|event| event["type"] == "session.status_terminated"),
            "{id}: {listing:?}"
        );
    }

    let prompt_marker = std::env::temp_dir().join(format!(
        "runtide-acp-prompt-{}-{}",
        std::process::id(),
        new_id(IdPrefix::Event)
    ));
    let cancel_marker = std::env::temp_dir().join(format!(
        "runtide-acp-cancel-{}-{}",
        std::process::id(),
        new_id(IdPrefix::Event)
    ));
    let registry = stdio_registry(
        "acp-interrupt",
        "interrupt",
        AcpPermissionMode::Deny,
        Some(&prompt_marker),
        Some(&cancel_marker),
    );
    let mut state = ctx.state();
    state.harnesses = Arc::clone(&registry);
    let router = ma_server::build_router(state);
    let agent = create_agent(&router, &ctx.admin_key, "interrupt-agent", json!([])).await;
    assert_eq!(
        bind_harness(&router, &ctx.admin_key, &agent, "acp-interrupt").await,
        StatusCode::OK
    );
    let env = create_environment(&router, &ctx.admin_key).await;
    let session = create_session(&router, &ctx.admin_key, &agent, &env, "run").await;
    let runtime = acp_runtime(&ctx, registry, &session, Duration::from_secs(5));
    let store = ctx.store.clone();
    let workspace = ctx.workspace_id.clone();
    let session_id = session.clone();
    let (result, ()) = tokio::join!(runtime.run_once(Some(&ctx.workspace_id)), async {
        for _ in 0..1_000_000 {
            if prompt_marker.exists() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(prompt_marker.exists(), "mock prompt marker not written");
        let id = new_id(IdPrefix::Event);
        let interrupt = NewSessionEvent {
            payload: json!({"type": "user.interrupt", "id": id}),
            id,
            event_type: "user.interrupt".to_owned(),
            thread_id: None,
            outcome: None,
        };
        store
            .append_events(&workspace, &session_id, &[interrupt], None, None, "test")
            .await
            .expect("append interrupt");
    });
    assert!(result.expect("run"));
    let listing = events(&router, &ctx.admin_key, &session).await;
    assert!(
        listing
            .iter()
            .any(|event| event["type"] == "user.interrupt"),
        "{listing:?}"
    );
    assert!(
        listing.iter().all(|event| event["type"] != "agent.message"),
        "{listing:?}"
    );
    assert_eq!(
        std::fs::read_to_string(&cancel_marker).expect("cancel marker"),
        "acp_sess_1"
    );
    let _ = std::fs::remove_file(&prompt_marker);
    let _ = std::fs::remove_file(&cancel_marker);
}

#[path = "acp_interrupt.rs"]
mod interrupt;
