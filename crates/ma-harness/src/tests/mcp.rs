// SPDX-License-Identifier: Apache-2.0

//! MCP client and URL-policy tests that require the `mcp` feature.

use std::time::Duration;

use serde_json::{Value, json};

#[test]
fn mcp_url_policy_rejects_private_targets_in_production() {
    assert!(crate::mcp::validate_mcp_url("http://127.0.0.1:8080/mcp", false, &[]).is_ok());
    assert!(crate::mcp::validate_mcp_url("http://127.0.0.1:8080/mcp", true, &[]).is_err());
    assert!(
        crate::mcp::validate_mcp_url(
            "https://mcp.example.com/mcp",
            true,
            &["mcp.example.com".to_owned()]
        )
        .is_ok()
    );
    assert!(crate::mcp::validate_mcp_url("https://169.254.169.254/mcp", false, &[]).is_ok());
    assert!(crate::mcp::validate_mcp_url("https://169.254.169.254/mcp", true, &[]).is_err());
    assert!(
        crate::mcp::validate_mcp_url("https://127.0.0.1/mcp", true, &["127.0.0.1".to_owned()])
            .is_ok()
    );
    assert!(crate::mcp::validate_mcp_url("ssh://example.com/mcp", false, &[]).is_err());
    assert!(crate::mcp::validate_mcp_url("https://user:pass@example.com/mcp", false, &[]).is_err());

    // Host normalization and additional non-global literals.
    assert!(crate::mcp::validate_mcp_url("https://localhost./mcp", true, &[]).is_err());
    assert!(crate::mcp::validate_mcp_url("http://localhost./mcp", false, &[]).is_ok());
    assert!(
        crate::mcp::validate_mcp_url(
            "https://LOCALHOST:443/mcp",
            true,
            &["localhost.".to_owned()]
        )
        .is_ok()
    );
    assert!(
        crate::mcp::validate_mcp_url("https://127.0.0.1/mcp", true, &["127.0.0.1.".to_owned()])
            .is_ok()
    );
    assert!(crate::mcp::validate_mcp_url("https://[::ffff:127.0.0.1]/mcp", true, &[]).is_err());
    assert!(crate::mcp::validate_mcp_url("https://[::ffff:127.0.0.1]/mcp", false, &[]).is_ok());
    assert!(crate::mcp::validate_mcp_url("https://[::1]/mcp", true, &[]).is_err());
    assert!(crate::mcp::validate_mcp_url("https://[fe80::1]/mcp", true, &[]).is_err());
    assert!(crate::mcp::validate_mcp_url("https://[fc00::1]/mcp", true, &[]).is_err());
    assert!(crate::mcp::validate_mcp_url("https://[::]/mcp", true, &[]).is_err());
    assert!(crate::mcp::validate_mcp_url("https://[ff02::1]/mcp", true, &[]).is_err());
    assert!(crate::mcp::validate_mcp_url("https://100.64.0.1/mcp", true, &[]).is_err());
    assert!(crate::mcp::validate_mcp_url("https://100.64.0.1/mcp", false, &[]).is_ok());
    assert!(crate::mcp::validate_mcp_url("https://0.0.0.0/mcp", true, &[]).is_err());
    assert!(crate::mcp::validate_mcp_url("https://10.0.0.1/mcp", true, &[]).is_err());
    assert!(crate::mcp::validate_mcp_url("https://172.16.0.1/mcp", true, &[]).is_err());
    assert!(crate::mcp::validate_mcp_url("https://192.168.1.1/mcp", true, &[]).is_err());
    assert!(crate::mcp::validate_mcp_url("https://255.255.255.255/mcp", true, &[]).is_err());
    assert!(crate::mcp::validate_mcp_url("https://224.0.0.1/mcp", true, &[]).is_err());
    assert!(crate::mcp::validate_mcp_url("https://240.0.0.1/mcp", true, &[]).is_err());
    assert!(crate::mcp::validate_mcp_url("https://8.8.8.8/mcp", true, &[]).is_ok());
    assert!(crate::mcp::validate_mcp_url("https://100.128.0.1/mcp", true, &[]).is_ok());
    assert!(crate::mcp::validate_mcp_url("http://mcp.example.com/mcp", true, &[]).is_err());
}

#[test]
fn mcp_url_policy_rejects_ipv6_special_purpose_ranges() {
    for blocked in [
        "2001::1",
        "2001:2::1",
        "2001:10::1",
        "2001:1f::1",
        "2001:20::1",
        "2001:2f::1",
        "2001:db8::1",
        "64:ff9b::7f00:1",
        "64:ff9b::a9fe:a9fe",
        "64:ff9b:1::1",
        "2002:7f00:1::1",
        "fc00::1",
        "fe80::1",
        "fec0::1",
        "ff02::1",
        "100::1",
        "::c000:201",
    ] {
        let ip: std::net::IpAddr = blocked.parse().expect("ip");
        assert!(
            !crate::mcp::is_public_ip(ip),
            "{blocked} should be non-global"
        );
        let url = format!("https://[{blocked}]/mcp");
        assert!(
            crate::mcp::validate_mcp_url(&url, true, &[]).is_err(),
            "{url} should be rejected in production"
        );
    }
    assert!(crate::mcp::validate_mcp_url("https://[2606:4700:4700::1111]/mcp", true, &[]).is_ok());
}

#[tokio::test]
async fn mcp_client_discovers_and_calls_streamable_http_tools() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let task = tokio::spawn(async move {
        let mut requests = 0usize;
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let mut buffer = Vec::new();
            let mut header_end = None;
            let mut chunk = [0u8; 4096];
            while header_end.is_none() {
                let read = stream.read(&mut chunk).await.expect("read");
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
            let content_length = head
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    if name.eq_ignore_ascii_case("content-length") {
                        value.trim().parse::<usize>().ok()
                    } else {
                        None
                    }
                })
                .unwrap_or(0);
            let body_start = header_end + 4;
            while buffer.len() < body_start + content_length {
                let read = stream.read(&mut chunk).await.expect("read body");
                if read == 0 {
                    break;
                }
                buffer.extend_from_slice(&chunk[..read]);
            }
            let body = &buffer[body_start..(body_start + content_length).min(buffer.len())];
            let request: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            let method = request.get("method").and_then(Value::as_str).unwrap_or("");
            let is_get = head.starts_with("GET ");
            let (status, content_type, response_body) = if is_get {
                ("405 Method Not Allowed", "text/plain", String::new())
            } else if method == "initialize" {
                requests += 1;
                let protocol = request
                    .pointer("/params/protocolVersion")
                    .and_then(Value::as_str)
                    .unwrap_or("2025-11-25");
                (
                    "200 OK",
                    "application/json",
                    json!({
                        "jsonrpc": "2.0",
                        "id": request.get("id").cloned().unwrap_or(Value::Null),
                        "result": {
                            "protocolVersion": protocol,
                            "capabilities": {"tools": {}},
                            "serverInfo": {"name": "mock", "version": "1.0"}
                        }
                    })
                    .to_string(),
                )
            } else if method == "tools/list" {
                requests += 1;
                (
                    "200 OK",
                    "application/json",
                    json!({
                        "jsonrpc": "2.0",
                        "id": request.get("id").cloned().unwrap_or(Value::Null),
                        "result": {
                            "tools": [{
                                "name": "echo",
                                "description": "Echo input",
                                "inputSchema": {"type": "object", "properties": {"text": {"type": "string"}}}
                            }]
                        }
                    })
                    .to_string(),
                )
            } else if method == "tools/call" {
                requests += 1;
                let text = request
                    .pointer("/params/arguments/text")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                (
                    "200 OK",
                    "application/json",
                    json!({
                        "jsonrpc": "2.0",
                        "id": request.get("id").cloned().unwrap_or(Value::Null),
                        "result": {
                            "content": [{"type": "text", "text": format!("echo:{text}")}],
                            "isError": false
                        }
                    })
                    .to_string(),
                )
            } else {
                ("202 Accepted", "application/json", String::new())
            };
            let response = format!(
                "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response_body}",
                response_body.len()
            );
            let _ = stream.write_all(response.as_bytes()).await;
            let _ = stream.shutdown().await;
            let _ = requests;
        }
    });

    let url = format!("http://{addr}/mcp");
    let tools =
        crate::mcp::list_tools(&url, Some("test-token"), Duration::from_secs(5), false, &[])
            .await
            .expect("list tools");
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0].name, "echo");
    let result = crate::mcp::call_tool(
        &url,
        Some("test-token"),
        "echo",
        json!({"text": "hi"}),
        Duration::from_secs(5),
        false,
        &[],
    )
    .await
    .expect("call tool");
    assert!(!result.is_error);
    assert_eq!(result.content[0]["text"], "echo:hi");
    task.abort();
}
