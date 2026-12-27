// SPDX-License-Identifier: Apache-2.0

//! Shared outbound URL policy and pinned HTTP client tests.

use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::outbound::{
    OutboundErrorKind, PinnedClientTimeouts, build_pinned_http_client, validate_outbound_url,
};

async fn read_head(stream: &mut TcpStream, buffer: &mut Vec<u8>) -> Option<String> {
    loop {
        if let Some(header_end) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&buffer[..header_end]).into_owned();
            buffer.drain(..header_end + 4);
            return Some(head);
        }
        let mut chunk = [0u8; 4096];
        let read = stream.read(&mut chunk).await.ok()?;
        if read == 0 {
            return None;
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
}

fn header_value(head: &str, name: &str) -> Option<String> {
    head.lines().find_map(|line| {
        let (header_name, value) = line.split_once(':')?;
        header_name
            .trim()
            .eq_ignore_ascii_case(name)
            .then(|| value.trim().to_owned())
    })
}

fn ok_response(body: &str, connection: &str) -> String {
    format!(
        "HTTP/1.1 200 OK\r\ncontent-type: text/plain\r\ncontent-length: {}\r\nconnection: {connection}\r\n\r\n{body}",
        body.len()
    )
}

async fn serve_once(response: String) -> (SocketAddr, oneshot::Receiver<String>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (sender, receiver) = oneshot::channel();
    let task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept");
        let mut buffer = Vec::new();
        let head = read_head(&mut stream, &mut buffer)
            .await
            .expect("request head");
        let _ = sender.send(head);
        stream
            .write_all(response.as_bytes())
            .await
            .expect("write response");
        let _ = stream.shutdown().await;
    });
    (addr, receiver, task)
}

async fn handle_keep_alive(mut stream: TcpStream, connection_id: usize) {
    let mut buffer = Vec::new();
    while let Some(head) = read_head(&mut stream, &mut buffer).await {
        let host = header_value(&head, "host").unwrap_or_default();
        let body = format!("conn={connection_id};host={host}");
        let response = ok_response(&body, "keep-alive");
        if stream.write_all(response.as_bytes()).await.is_err() {
            return;
        }
    }
}

async fn serve_keep_alive() -> (SocketAddr, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let task = tokio::spawn(async move {
        let mut next_id = 1usize;
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let connection_id = next_id;
            next_id += 1;
            tokio::spawn(handle_keep_alive(stream, connection_id));
        }
    });
    (addr, task)
}

#[test]
fn outbound_validation_keeps_subject_scoped_policy_messages() {
    let error = validate_outbound_url("ssh://example.com/mcp", "MCP server URL", false, &[])
        .expect_err("unsupported scheme rejected");
    assert_eq!(error.kind, OutboundErrorKind::Policy);
    assert_eq!(error.message, "MCP server URL must use http or https");

    let error = validate_outbound_url("https://127.0.0.1/mcp", "ACP HTTP URL", true, &[])
        .expect_err("private production target rejected");
    assert_eq!(error.kind, OutboundErrorKind::Policy);
    assert_eq!(
        error.message,
        "ACP HTTP URL targets a private or local host without an allowlist entry"
    );
}

#[tokio::test]
async fn mcp_facade_maps_outbound_policy_to_permanent_mcp_error() {
    let parsed = url::Url::parse("https://127.0.0.1/mcp").expect("url");
    let error = crate::mcp::resolve_outbound_addrs(
        &parsed,
        "MCP server URL",
        true,
        &[],
        Duration::from_secs(1),
    )
    .await
    .expect_err("private literal rejected");
    assert_eq!(error.kind, crate::mcp::McpErrorKind::Connection);
    assert!(!error.is_discovery_transient());
    assert_eq!(
        error.message,
        "MCP server URL host resolves to a non-global address without an allowlist entry"
    );

    let error =
        crate::mcp::validate_outbound_url("http://example.com/mcp", "MCP server URL", true, &[])
            .expect_err("http rejected in production");
    assert_eq!(error.kind, crate::mcp::McpErrorKind::Connection);
    assert!(!error.is_discovery_transient());
    assert_eq!(error.message, "MCP server URL must use https in production");
}

#[tokio::test]
async fn pinned_client_refuses_redirects() {
    let (addr, head, task) = serve_once(
        "HTTP/1.1 302 Found\r\nlocation: /next\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
            .to_owned(),
    )
    .await;
    let client = build_pinned_http_client(None, &[addr], PinnedClientTimeouts::default())
        .expect("pinned client");
    let response = client
        .get(format!("http://{addr}/start"))
        .send()
        .await
        .expect("redirect response");
    assert_eq!(response.status().as_u16(), 302);
    assert_eq!(
        response
            .headers()
            .get(reqwest::header::LOCATION)
            .and_then(|value| value.to_str().ok()),
        Some("/next")
    );
    head.await.expect("captured request");
    task.await.expect("server task");
}

#[tokio::test]
async fn pinned_client_connects_to_validated_address_for_unresolvable_host() {
    let (addr, head, task) = serve_once(ok_response("pinned", "close")).await;
    let client = crate::outbound::pinned_client_builder(
        Some("rebind.invalid"),
        &[addr],
        PinnedClientTimeouts::default(),
    )
    .no_proxy()
    .build()
    .expect("pinned client");
    let response = client
        .get(format!("http://rebind.invalid:{}/doc", addr.port()))
        .send()
        .await
        .expect("pinned request");
    assert_eq!(response.status().as_u16(), 200);
    assert_eq!(response.text().await.expect("response body"), "pinned");
    let head = head.await.expect("captured request head");
    let expected_host = format!("rebind.invalid:{}", addr.port());
    assert_eq!(
        header_value(&head, "host").as_deref(),
        Some(expected_host.as_str())
    );
    task.await.expect("server task");
}

#[tokio::test]
async fn pinned_client_reuses_pinned_keep_alive_connection() {
    let (addr, task) = serve_keep_alive().await;
    let client = crate::outbound::pinned_client_builder(
        Some("rebind.invalid"),
        &[addr],
        PinnedClientTimeouts::default(),
    )
    .no_proxy()
    .build()
    .expect("pinned client");
    let first = client
        .get(format!("http://rebind.invalid:{}/one", addr.port()))
        .send()
        .await
        .expect("first request")
        .text()
        .await
        .expect("first body");
    let second = client
        .get(format!("http://rebind.invalid:{}/two", addr.port()))
        .send()
        .await
        .expect("second request")
        .text()
        .await
        .expect("second body");
    assert_eq!(first, second, "keep-alive connection must be reused");
    let expected = format!("conn=1;host=rebind.invalid:{}", addr.port());
    assert_eq!(first, expected);
    task.abort();
}
