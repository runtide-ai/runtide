// SPDX-License-Identifier: Apache-2.0

//! Upstream MCP result contracts: tool-level `isError`, JSON-RPC error frames,
//! non-JSON bodies, non-text/structured/empty content, and composed tool names
//! across two servers. Every branch is asserted from the wire frame through the
//! adapter to the persisted `agent.mcp_tool_result` audit record.
//!
//! The mock below is hermetic (not a recorded upstream capture): it exists to
//! emit the failure frames a conformant MCP server may send, including fields
//! the client tolerates but the current tests must not assume away.

use super::*;

const UNKNOWN_TOOL_RESULT: &str = "Tool outcome unknown: operation may have committed; another attempt requires explicit authorization.";

/// How the scripted MCP server answers `tools/call`.
#[derive(Debug, Clone)]
enum CallBehavior {
    /// JSON-RPC success carrying this `result` object verbatim.
    Result(Value),
    /// JSON-RPC failure frame with a protocol error code.
    RpcError { code: i64, message: String },
    /// HTTP 200 whose body is not JSON at all.
    NotJson,
    /// HTTP failure status with a JSON error body.
    Status(u16),
    /// Per-tool `result` objects, keyed by the requested MCP tool name.
    ByTool(Vec<(String, Value)>),
}

/// Hermetic MCP server with a scripted `tools/list` and one `tools/call` behavior.
#[derive(Debug)]
struct ScriptedMcp {
    label: String,
    tools: Value,
    behavior: CallBehavior,
    list_calls: AtomicUsize,
    call_calls: AtomicUsize,
    calls: Mutex<Vec<Value>>,
}

impl ScriptedMcp {
    async fn start(
        label: &str,
        tools: Value,
        behavior: CallBehavior,
    ) -> (SocketAddr, Arc<Self>, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind scripted mcp");
        let addr = listener.local_addr().expect("scripted mcp addr");
        let state = Arc::new(Self {
            label: label.to_owned(),
            tools,
            behavior,
            list_calls: AtomicUsize::new(0),
            call_calls: AtomicUsize::new(0),
            calls: Mutex::new(Vec::new()),
        });
        let accept_state = Arc::clone(&state);
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let state = Arc::clone(&accept_state);
                tokio::spawn(async move { handle_scripted_connection(stream, state).await });
            }
        });
        (addr, state, task)
    }

    fn call_count(&self) -> usize {
        self.call_calls.load(Ordering::SeqCst)
    }

    fn list_count(&self) -> usize {
        self.list_calls.load(Ordering::SeqCst)
    }

    fn last_call(&self) -> Value {
        self.calls
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .last()
            .cloned()
            .unwrap_or(Value::Null)
    }
}

/// One tool declaration with the optional and future-extension fields a real
/// MCP server may send alongside `name`/`description`/`inputSchema`.
fn tool(name: &str) -> Value {
    json!({
        "name": name,
        "description": format!("{name} tool"),
        "title": format!("{name} title"),
        "inputSchema": {"type": "object", "properties": {"text": {"type": "string"}}},
        "outputSchema": {"type": "object"},
        "annotations": {"title": format!("{name} annotation"), "readOnlyHint": true},
        "_meta": {"vendorExtension": {"x": 1}}
    })
}

async fn read_request(stream: &mut TcpStream) -> Option<Value> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end = loop {
        let read = stream.read(&mut chunk).await.ok()?;
        if read == 0 {
            return None;
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break position;
        }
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
        let read = stream.read(&mut chunk).await.ok()?;
        if read == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
    let body = &buffer[body_start..(body_start + content_length).min(buffer.len())];
    Some(serde_json::from_slice(body).unwrap_or(Value::Null))
}

async fn write_json(stream: &mut TcpStream, body: &str) {
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
         Connection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.shutdown().await;
}

async fn handle_scripted_connection(mut stream: TcpStream, state: Arc<ScriptedMcp>) {
    let Some(request) = read_request(&mut stream).await else {
        return;
    };
    let method = request
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let id = request.get("id").cloned().unwrap_or(Value::Null);
    if method == "initialize" {
        let protocol = request
            .pointer("/params/protocolVersion")
            .and_then(Value::as_str)
            .unwrap_or("2025-11-25");
        let body = json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "protocolVersion": protocol,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": state.label, "version": "1.0"}
            }
        });
        write_json(&mut stream, &body.to_string()).await;
        return;
    }
    if method == "tools/list" {
        state.list_calls.fetch_add(1, Ordering::SeqCst);
        let body = json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {"tools": state.tools}
        });
        write_json(&mut stream, &body.to_string()).await;
        return;
    }
    if method == "tools/call" {
        state.call_calls.fetch_add(1, Ordering::SeqCst);
        state
            .calls
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(request.get("params").cloned().unwrap_or(Value::Null));
        match &state.behavior {
            CallBehavior::Result(result) => {
                let body = json!({"jsonrpc": "2.0", "id": id, "result": result});
                write_json(&mut stream, &body.to_string()).await;
            }
            CallBehavior::ByTool(by_tool) => {
                let name = request
                    .pointer("/params/name")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let result = by_tool
                    .iter()
                    .find(|(tool, _)| tool == name)
                    .map(|(_, result)| result.clone())
                    .unwrap_or_else(|| json!({"content": [], "isError": false}));
                let body = json!({"jsonrpc": "2.0", "id": id, "result": result});
                write_json(&mut stream, &body.to_string()).await;
            }
            CallBehavior::RpcError { code, message } => {
                let body = json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": {"code": code, "message": message, "data": {"retry": false}}
                });
                write_json(&mut stream, &body.to_string()).await;
            }
            CallBehavior::Status(status) => {
                let body = format!("{{\"error\":\"server status {status}\"}}");
                let response = format!(
                    "HTTP/1.1 {status} Unavailable\r\nContent-Type: application/json\r\n\
                     Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes()).await;
                let _ = stream.shutdown().await;
            }
            CallBehavior::NotJson => {
                let body = "upstream gateway blew up";
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\n\
                     Connection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes()).await;
                let _ = stream.shutdown().await;
            }
        }
        return;
    }
    // Notifications and unknown methods are accepted without a body.
    let response = "HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.shutdown().await;
}

/// Agent with one MCP server plus an always-allow toolset for it.
async fn create_single_server_agent(server: &TestServer, name: &str, url: &str) -> String {
    let (status, agent) = key_send(
        &server.router,
        "POST",
        "/v1/agents",
        &server.admin_key,
        Some(json!({
            "name": name,
            "model": "claude-sonnet-4-6",
            "mcp_servers": [{"type": "url", "name": "docs", "url": url}],
            "tools": [{
                "type": "mcp_toolset",
                "mcp_server_name": "docs",
                "default_config": {"enabled": true, "permission_policy": {"type": "always_allow"}},
                "configs": []
            }]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    agent["id"].as_str().expect("agent id").to_owned()
}

async fn run_mcp_turn(
    server: &TestServer,
    agent_id: &str,
    replies: Vec<MockReply>,
    owner_id: &str,
) -> String {
    let env_id = create_environment(server).await;
    let session_id = create_session(server, agent_id, &env_id, Vec::new()).await;
    let route = MockRoute::new(replies);
    let runtime = make_runtime(&server.store, &route, owner_id, 30);
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("mcp turn must complete")
    );
    session_id
}

fn mcp_results(events: &[Value]) -> Vec<&Value> {
    events
        .iter()
        .filter(|event| event["type"] == "agent.mcp_tool_result")
        .collect()
}

fn first_result_text(events: &[Value]) -> String {
    let results = mcp_results(events);
    assert_eq!(results.len(), 1, "{events:?}");
    results[0]["content"][0]["text"]
        .as_str()
        .unwrap_or_default()
        .to_owned()
}

#[tokio::test]
async fn upstream_is_error_is_persisted_as_an_error_result_and_the_turn_continues() {
    let tools = json!([tool("echo")]);
    let (addr, state, mcp_task) = ScriptedMcp::start(
        "docs",
        tools,
        CallBehavior::Result(json!({
            "content": [{"type": "text", "text": "upstream rejected: quota exceeded"}],
            "isError": true
        })),
    )
    .await;
    let server = setup().await;
    let agent_id =
        create_single_server_agent(&server, "p5-is-error", &format!("http://{addr}/mcp")).await;
    let session_id = run_mcp_turn(
        &server,
        &agent_id,
        vec![
            MockReply::Tool {
                name: "docs_echo".to_owned(),
                input: json!({"text": "hello"}),
            },
            MockReply::Text("handled the failure".to_owned()),
        ],
        "p5-is-error",
    )
    .await;

    let listing = events(&server, &session_id).await;
    let use_event = listing
        .iter()
        .find(|event| event["type"] == "agent.mcp_tool_use")
        .expect("mcp tool use");
    assert_eq!(use_event["mcp_server_name"], "docs", "{use_event}");
    assert_eq!(use_event["name"], "echo", "{use_event}");
    let result = mcp_results(&listing)[0];
    assert_eq!(result["is_error"], true, "{result}");
    assert_eq!(
        result["content"][0]["text"], "upstream rejected: quota exceeded",
        "the server's own text must survive decoding: {result}"
    );
    assert_eq!(
        result["mcp_tool_use_id"].as_str(),
        use_event["id"].as_str(),
        "the result must reference its call: {result}"
    );
    assert!(
        listing.iter().any(|event| {
            event["type"] == "agent.message" && event["content"][0]["text"] == "handled the failure"
        }),
        "a tool-level error is model feedback, not a turn failure: {listing:?}"
    );
    assert!(
        !listing.iter().any(|event| event["type"] == "session.error"),
        "isError must not escalate to a session error: {listing:?}"
    );
    let idle = listing
        .iter()
        .rev()
        .find(|event| event["type"] == "session.status_idle")
        .expect("idle");
    assert_eq!(idle["stop_reason"]["type"], "end_turn");
    assert_eq!(state.call_count(), 1);
    assert_eq!(state.last_call()["arguments"]["text"], "hello");
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn jsonrpc_error_frame_becomes_an_outcome_unknown_tool_error_without_the_endpoint() {
    let tools = json!([tool("echo")]);
    let (addr, state, mcp_task) = ScriptedMcp::start(
        "docs",
        tools,
        CallBehavior::RpcError {
            code: -32603,
            message: "internal error".to_owned(),
        },
    )
    .await;
    let server = setup().await;
    let agent_id =
        create_single_server_agent(&server, "p5-rpc-error", &format!("http://{addr}/mcp")).await;
    let session_id = run_mcp_turn(
        &server,
        &agent_id,
        vec![
            MockReply::Tool {
                name: "docs_echo".to_owned(),
                input: json!({"text": "boom"}),
            },
            MockReply::Text("recovered from the protocol error".to_owned()),
        ],
        "p5-rpc-error",
    )
    .await;

    let listing = events(&server, &session_id).await;
    let text = first_result_text(&listing);
    assert_eq!(
        text, UNKNOWN_TOOL_RESULT,
        "a protocol failure after dispatch must report an unknown outcome: {text}"
    );
    assert!(
        !text.contains(&addr.to_string()) && !text.contains("127.0.0.1") && !text.contains("/mcp"),
        "the audit record must not leak the internal endpoint: {text}"
    );
    assert_eq!(mcp_results(&listing)[0]["is_error"], true);
    assert!(
        listing.iter().any(|event| {
            event["type"] == "agent.message"
                && event["content"][0]["text"] == "recovered from the protocol error"
        }),
        "the turn must continue after a protocol error: {listing:?}"
    );
    assert_eq!(
        state.call_count(),
        1,
        "a protocol error is not retried blindly"
    );
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn non_json_success_body_becomes_an_unknown_outcome_result() {
    let tools = json!([tool("echo")]);
    let (addr, state, mcp_task) = ScriptedMcp::start("docs", tools, CallBehavior::NotJson).await;
    let server = setup().await;
    let agent_id =
        create_single_server_agent(&server, "p5-not-json", &format!("http://{addr}/mcp")).await;
    let session_id = run_mcp_turn(
        &server,
        &agent_id,
        vec![
            MockReply::Tool {
                name: "docs_echo".to_owned(),
                input: json!({"text": "junk"}),
            },
            MockReply::Text("malformed frame handled".to_owned()),
        ],
        "p5-not-json",
    )
    .await;

    let listing = events(&server, &session_id).await;
    let text = first_result_text(&listing);
    assert_eq!(
        text, UNKNOWN_TOOL_RESULT,
        "a non-JSON body after dispatch must report an unknown outcome: {text}"
    );
    assert!(
        !text.contains("upstream gateway blew up"),
        "raw upstream bytes must not be copied into the audit record: {text}"
    );
    assert!(
        listing.iter().any(|event| {
            event["type"] == "agent.message"
                && event["content"][0]["text"] == "malformed frame handled"
        }),
        "{listing:?}"
    );
    assert_eq!(state.call_count(), 1);
    mcp_task.abort();
    server.stop().await;
}

/// Server-side `isError` is only one failure channel: an HTTP 5xx after dispatch
/// must surface as the outcome-unknown result, never as an authentication failure,
/// and must not echo the upstream body or endpoint into the audit record.
#[tokio::test]
async fn server_side_http_failure_is_outcome_unknown_not_an_authentication_error() {
    let (addr, state, mcp_task) =
        ScriptedMcp::start("docs", json!([tool("echo")]), CallBehavior::Status(503)).await;
    let server = setup().await;
    let agent_id =
        create_single_server_agent(&server, "p5-http-503", &format!("http://{addr}/mcp")).await;
    let session_id = run_mcp_turn(
        &server,
        &agent_id,
        vec![
            MockReply::Tool {
                name: "docs_echo".to_owned(),
                input: json!({"text": "down"}),
            },
            MockReply::Text("unavailable handled".to_owned()),
        ],
        "p5-http-503",
    )
    .await;

    let listing = events(&server, &session_id).await;
    let text = first_result_text(&listing);
    assert_eq!(
        text, UNKNOWN_TOOL_RESULT,
        "a server-side outage after dispatch must report an unknown outcome: {text}"
    );
    assert!(
        !text.contains("authenticat"),
        "an outage must not be misclassified as authentication: {text}"
    );
    assert!(
        !text.contains(&addr.to_string()) && !text.contains("server status 503"),
        "the upstream body and endpoint must stay out of the audit record: {text}"
    );
    assert_eq!(mcp_results(&listing)[0]["is_error"], true);
    assert!(
        listing.iter().any(|event| {
            event["type"] == "agent.message" && event["content"][0]["text"] == "unavailable handled"
        }),
        "{listing:?}"
    );
    assert_eq!(state.call_count(), 1);
    mcp_task.abort();
    server.stop().await;
}

#[path = "tool_content.rs"]
mod content;
#[path = "outcome_unknown_retry.rs"]
mod outcome_unknown_retry;

#[tokio::test]
async fn child_mcp_ask_routes_from_primary_stream_without_session_thread_id() {
    let (addr, state, mcp_task) = MockMcp::start(None, false).await;
    let server = setup().await;
    let mcp_url = format!("http://{addr}/mcp");
    let child_id = create_agent(
        &server,
        "p5-multiagent-child",
        &mcp_url,
        auto_ask_toolset("always_ask"),
    )
    .await;
    let (status, coordinator) = key_send(
        &server.router,
        "POST",
        "/v1/agents",
        &server.admin_key,
        Some(json!({
            "name": "p5-multiagent-coord",
            "model": "claude-sonnet-4-6",
            "multiagent": {
                "type": "multiagent_20261001",
                "subagents": {"type": "enabled", "predefined_agents": [child_id]},
                "workflows": {"type": "disabled"}
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{coordinator}");
    let coordinator_id = coordinator["id"]
        .as_str()
        .expect("coordinator id")
        .to_owned();
    let env_id = create_environment(&server).await;
    let session_id = create_session(&server, &coordinator_id, &env_id, Vec::new()).await;
    let route = MockRoute::new(vec![
        MockReply::Tool {
            name: "send_to_agent".to_owned(),
            input: json!({"agent_id": child_id, "message": "use mcp"}),
        },
        MockReply::Tool {
            name: "docs_echo".to_owned(),
            input: json!({"text": "hello"}),
        },
        MockReply::Text("child mcp done".to_owned()),
        MockReply::Text("parent mcp done".to_owned()),
    ]);
    let runtime = make_runtime(
        &server.store,
        &route,
        &format!("p5-multiagent-{}", new_id(IdPrefix::Event)),
        30,
    );
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("spawn")
    );
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("child ask")
    );

    let listing = events(&server, &session_id).await;
    let tool_use = listing
        .iter()
        .find(|event| event["type"] == "agent.mcp_tool_use")
        .expect("child mcp tool use");
    assert_eq!(tool_use["evaluated_permission"], "ask");
    let child_thread_id = tool_use["session_thread_id"]
        .as_str()
        .expect("child projection")
        .to_owned();
    let tool_id = tool_use["id"].as_str().expect("tool id").to_owned();
    let (status, threads) = key_send(
        &server.router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads"),
        &server.admin_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{threads}");
    let primary_thread_id = threads["data"][0]["id"]
        .as_str()
        .expect("primary thread")
        .to_owned();
    assert_eq!(threads["data"][1]["id"], child_thread_id);
    let (status, child_events) = key_send(
        &server.router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads/{child_thread_id}/events"),
        &server.admin_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{child_events}");
    let own_use = child_events["data"]
        .as_array()
        .expect("child events")
        .iter()
        .find(|event| event["id"] == tool_id)
        .expect("child own mcp use");
    assert!(own_use.get("session_thread_id").is_none());

    for (event, expected) in [
        (
            json!({
                "type": "user.tool_confirmation",
                "tool_use_id": tool_id,
                "result": "allow",
                "session_thread_id": primary_thread_id
            }),
            StatusCode::CONFLICT,
        ),
        (
            json!({
                "type": "user.tool_confirmation",
                "tool_use_id": tool_id,
                "result": "allow",
                "session_thread_id": "sthr_missing"
            }),
            StatusCode::NOT_FOUND,
        ),
    ] {
        let (status, rejected) = key_send(
            &server.router,
            "POST",
            &format!("/v1/sessions/{session_id}/events"),
            &server.admin_key,
            Some(json!({"events": [event]})),
        )
        .await;
        assert_eq!(status, expected, "{rejected}");
    }
    let (status, confirmed) = key_send(
        &server.router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &server.admin_key,
        Some(json!({"events": [{
            "type": "user.tool_confirmation",
            "tool_use_id": tool_id,
            "result": "allow"
        }]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{confirmed}");
    assert_eq!(confirmed["data"][0]["session_thread_id"], child_thread_id);
    let confirmation_id = confirmed["data"][0]["id"]
        .as_str()
        .expect("confirmation id")
        .to_owned();
    let (status, child_after) = key_send(
        &server.router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads/{child_thread_id}/events"),
        &server.admin_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{child_after}");
    assert_eq!(
        child_after["data"]
            .as_array()
            .expect("child events")
            .iter()
            .find(|event| event["id"] == confirmation_id)
            .expect("child routed confirmation")["session_thread_id"],
        child_thread_id
    );

    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("child result")
    );
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("parent final")
    );
    let final_events = events(&server, &session_id).await;
    assert_eq!(state.call_calls.load(Ordering::SeqCst), 1);
    assert!(final_events.iter().any(|event| {
        event["type"] == "agent.message" && event["content"][0]["text"] == "parent mcp done"
    }));
    let confirmation = final_events
        .iter()
        .find(|event| event["id"] == confirmation_id)
        .expect("primary routed confirmation");
    assert_eq!(confirmation["session_thread_id"], child_thread_id);
    assert!(
        !final_events
            .iter()
            .any(|event| event["type"] == "agent.mcp_tool_result"),
        "child MCP results stay on the child stream"
    );
    let (status, child_final) = key_send(
        &server.router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads/{child_thread_id}/events"),
        &server.admin_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{child_final}");
    let child_result = child_final["data"]
        .as_array()
        .expect("child events")
        .iter()
        .find(|event| event["type"] == "agent.mcp_tool_result")
        .expect("child mcp result");
    assert_eq!(child_result["content"][0]["text"], "mcp:hello");
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn discovery_limit_failure_terminates_session_with_server_limit_and_actual() {
    let tools = Value::Array((0..=2048).map(|index| tool(&format!("t{index}"))).collect());
    let (addr, state, mcp_task) = ScriptedMcp::start(
        "docs",
        tools,
        CallBehavior::Result(json!({"content": [], "isError": false})),
    )
    .await;
    let server = setup().await;
    let agent_id =
        create_single_server_agent(&server, "p5-discovery-limit", &format!("http://{addr}/mcp"))
            .await;
    let session_id = run_mcp_turn(&server, &agent_id, vec![], "p5-discovery-limit").await;
    let listing = events(&server, &session_id).await;
    let error = listing
        .iter()
        .find(|event| event["type"] == "session.error")
        .expect("discovery limit session error");
    assert_eq!(error["error"]["type"], "mcp_connection_failed_error");
    assert_eq!(error["error"]["mcp_server_name"], "docs");
    assert_eq!(
        error["error"]["message"],
        "mcp server \"docs\" exceeded MA_MCP_MAX_TOOLS (2048): returned 2049 tools"
    );
    assert_eq!(error["error"]["retry_status"]["type"], "terminal");
    assert!(
        listing
            .iter()
            .any(|event| event["type"] == "session.status_terminated"),
        "{listing:?}"
    );
    assert_eq!(state.list_count(), 1);
    assert_eq!(state.call_count(), 0);
    mcp_task.abort();
    server.stop().await;
}
