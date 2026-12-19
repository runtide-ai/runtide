// SPDX-License-Identifier: Apache-2.0

//! Worker MCP integration tests: MCP tool execution and event recording.

use super::support::*;

#[tokio::test]
async fn harness_executes_mcp_tool_and_records_mcp_events() {
    use ma_server::harness::mcp_runtime::McpRuntime;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let mcp_task = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let mut buffer = Vec::new();
            let mut header_end = None;
            let mut chunk = [0u8; 4096];
            while header_end.is_none() {
                let Ok(read) = stream.read(&mut chunk).await else {
                    break;
                };
                if read == 0 {
                    break;
                }
                buffer.extend_from_slice(&chunk[..read]);
                header_end = buffer.windows(4).position(|window| window == b"\r\n\r\n");
            }
            let Some(header_end) = header_end else {
                continue;
            };
            let head = String::from_utf8_lossy(&buffer[..header_end]).to_string();
            let authorized = head.lines().any(|line| {
                line.to_ascii_lowercase()
                    .starts_with("authorization: bearer mcp-secret")
            });
            if !authorized {
                let _ = stream
                    .write_all(
                        b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await;
                let _ = stream.shutdown().await;
                continue;
            }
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
                    break;
                };
                if read == 0 {
                    break;
                }
                buffer.extend_from_slice(&chunk[..read]);
            }
            let body = &buffer[body_start..(body_start + content_length).min(buffer.len())];
            let request: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            let method = request.get("method").and_then(Value::as_str).unwrap_or("");
            let response_body = if head.starts_with("GET ") {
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
            } else if head.starts_with("GET ") {
                "HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    .to_owned()
            } else {
                "HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_owned()
            };
            let _ = stream.write_all(response.as_bytes()).await;
            let _ = stream.shutdown().await;
        }
    });

    let server = setup().await;
    let (status, agent) = send(
        &server.router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&server.admin_key),
        Some(json!({
            "name": "p5-mcp-agent",
            "model": "claude-sonnet-4-6",
            "mcp_servers": [{
                "type": "url",
                "name": "docs",
                "url": format!("http://{addr}/mcp")
            }],
            "tools": [{
                "type": "mcp_toolset",
                "mcp_server_name": "docs"
            }]
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    let agent_id = agent["id"].as_str().expect("agent id").to_owned();
    let (status, vault) = send(
        &server.router,
        "POST",
        "/v1/vaults",
        Auth::ApiKey(&server.admin_key),
        Some(json!({"display_name": "mcp-vault"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{vault}");
    let vault_id = vault["id"].as_str().expect("vault id").to_owned();
    let (status, credential) = send(
        &server.router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials"),
        Auth::ApiKey(&server.admin_key),
        Some(json!({
            "display_name": "mcp-credential",
            "auth": {
                "type": "static_bearer",
                "token": "mcp-secret",
                "mcp_server_url": format!("http://{addr}/mcp")
            }
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{credential}");
    let env_id = create_environment(&server.router, &server.admin_key).await;
    let session_id = create_session(
        &server.router,
        &server.admin_key,
        json!({
            "agent": agent_id,
            "environment_id": env_id,
            "vault_ids": [vault_id],
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "use mcp"}]}]
        }),
    )
    .await;
    let route = MockRoute::new(vec![
        MockReply::Tool {
            name: "docs_echo".to_owned(),
            input: json!({"text": "hello"}),
        },
        MockReply::Text("done".to_owned()),
    ]);
    let runtime = harness_runtime(&server.store, &route).with_mcp(Arc::new(McpRuntime::new(
        server.store.clone(),
        Arc::new(LocalKms::new("integration-test-master-key")),
        false,
        Vec::new(),
        Duration::from_secs(5),
    )));
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let listing = events(&server.router, &server.admin_key, &session_id).await;
    let mcp_use = listing
        .iter()
        .find(|event| event["type"] == "agent.mcp_tool_use")
        .expect("mcp tool use");
    assert_eq!(mcp_use["name"], "echo");
    assert_eq!(mcp_use["mcp_server_name"], "docs");
    let mcp_result = listing
        .iter()
        .find(|event| event["type"] == "agent.mcp_tool_result")
        .expect("mcp tool result");
    assert_eq!(mcp_result["content"][0]["text"], "mcp:hello");
    assert!(
        listing
            .iter()
            .any(|event| event["type"] == "agent.message" && event["content"][0]["text"] == "done")
    );
    mcp_task.abort();
    server.stop().await;
}
