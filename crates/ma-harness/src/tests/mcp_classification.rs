// SPDX-License-Identifier: Apache-2.0

//! MCP call failure classification: failures before a tool request is dispatched stay ordinary
//! typed errors, while failures after dispatch are outcome-unknown (ADR 0056).

use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::mcp::{self, McpErrorKind};

#[derive(Clone, Copy)]
enum CallBehavior {
    RpcError,
    Hold,
    Status(u16),
}

async fn start_mock(
    initialize_status: Option<u16>,
    behavior: CallBehavior,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(handle_connection(stream, initialize_status, behavior));
        }
    });
    (format!("http://{addr}/mcp"), task)
}

async fn read_request(stream: &mut TcpStream) -> Option<(String, Value)> {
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
    let request = serde_json::from_slice(body).unwrap_or(Value::Null);
    Some((head, request))
}

async fn write_response(stream: &mut TcpStream, status: u16, body: &str) {
    let response = format!(
        "HTTP/1.1 {status} Mock\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
         Connection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.shutdown().await;
}

async fn handle_connection(
    mut stream: TcpStream,
    initialize_status: Option<u16>,
    behavior: CallBehavior,
) {
    let Some((head, request)) = read_request(&mut stream).await else {
        return;
    };
    let method = request.get("method").and_then(Value::as_str).unwrap_or("");
    let id = request.get("id").cloned().unwrap_or(Value::Null);
    if method == "initialize" {
        if let Some(status) = initialize_status {
            write_response(&mut stream, status, "").await;
            return;
        }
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
                "serverInfo": {"name": "mock-classify", "version": "1.0"}
            }
        });
        write_response(&mut stream, 200, &body.to_string()).await;
        return;
    }
    if method == "tools/call" {
        match behavior {
            CallBehavior::RpcError => {
                let body = json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": {"code": -32603, "message": "internal error"}
                });
                write_response(&mut stream, 200, &body.to_string()).await;
            }
            CallBehavior::Hold => std::future::pending::<()>().await,
            CallBehavior::Status(status) => write_response(&mut stream, status, "{}").await,
        }
        return;
    }
    let _ = head;
    write_response(&mut stream, 202, "").await;
}

#[tokio::test]
async fn mcp_pre_dispatch_failures_are_not_outcome_unknown() {
    let argument_error = mcp::call_tool(
        "http://127.0.0.1:1/mcp",
        None,
        "echo",
        json!("not-an-object"),
        Duration::from_secs(1),
        false,
        &[],
    )
    .await
    .expect_err("non-object arguments must fail");
    assert_eq!(argument_error.kind, McpErrorKind::Connection);
    assert!(!argument_error.is_outcome_unknown());

    let url_error = mcp::validate_mcp_url("ssh://example.com/mcp", false, &[])
        .expect_err("unsupported scheme must fail");
    assert!(!url_error.is_outcome_unknown());

    let (url, task) = start_mock(Some(401), CallBehavior::RpcError).await;
    let connect_error = mcp::call_tool(
        &url,
        None,
        "echo",
        json!({"text": "hi"}),
        Duration::from_secs(2),
        false,
        &[],
    )
    .await
    .expect_err("initialize authentication failure must fail");
    assert_eq!(connect_error.kind, McpErrorKind::Authentication);
    assert!(!connect_error.is_outcome_unknown());
    task.abort();
}

#[tokio::test]
async fn mcp_post_dispatch_service_and_timeout_failures_are_outcome_unknown() {
    let (url, task) = start_mock(None, CallBehavior::RpcError).await;
    let rpc_error = mcp::call_tool(
        &url,
        None,
        "echo",
        json!({"text": "hi"}),
        Duration::from_secs(2),
        false,
        &[],
    )
    .await
    .expect_err("JSON-RPC error frame must fail");
    assert_eq!(rpc_error.kind, McpErrorKind::Connection);
    assert!(rpc_error.is_outcome_unknown());
    task.abort();

    let (url, task) = start_mock(None, CallBehavior::Hold).await;
    let timeout_error = mcp::call_tool(
        &url,
        None,
        "echo",
        json!({"text": "hi"}),
        Duration::from_millis(200),
        false,
        &[],
    )
    .await
    .expect_err("held call must time out");
    assert_eq!(timeout_error.kind, McpErrorKind::Connection);
    assert!(timeout_error.is_outcome_unknown());
    task.abort();
}

#[tokio::test]
async fn mcp_call_authentication_failure_is_not_outcome_unknown() {
    let (url, task) = start_mock(None, CallBehavior::Status(401)).await;
    let auth_error = mcp::call_tool(
        &url,
        None,
        "echo",
        json!({"text": "hi"}),
        Duration::from_secs(2),
        false,
        &[],
    )
    .await
    .expect_err("401 tool call must fail as authentication");
    assert_eq!(auth_error.kind, McpErrorKind::Authentication);
    assert!(!auth_error.is_outcome_unknown());
    task.abort();
}
