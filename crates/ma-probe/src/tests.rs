// SPDX-License-Identifier: Apache-2.0

#![cfg(test)]

use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

struct TestHandler;

impl ProbeHandler for TestHandler {
    fn respond(&self, path: &str) -> ProbeResponse {
        match path {
            "/ok" => ProbeResponse::ok("ok\n"),
            "/ready" => ProbeResponse::ok("ready\n"),
            "/unavailable" => ProbeResponse::service_unavailable("nope\n"),
            "/metrics" => ProbeResponse::metrics("# HELP probe_test test\nprobe_test 1\n"),
            _ => ProbeResponse::not_found(),
        }
    }
}

async fn spawn_server(settings: ProbeSettings) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind random probe port");
    let addr = listener.local_addr().expect("local addr");
    let server = ProbeServer::with_settings(listener, "test", TestHandler, settings);
    (addr, tokio::spawn(server.run()))
}

async fn request(addr: SocketAddr, method: &str, path: &str) -> String {
    let payload =
        format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    raw_request(addr, payload.as_bytes()).await
}

async fn raw_request(addr: SocketAddr, payload: &[u8]) -> String {
    let mut stream = TcpStream::connect(addr)
        .await
        .expect("connect probe server");
    stream.write_all(payload).await.expect("write request");
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .await
        .expect("read response");
    response
}

fn status_line(response: &str) -> &str {
    response.lines().next().unwrap_or_default()
}

fn response_body(response: &str) -> &str {
    response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body)
        .unwrap_or_default()
}

#[tokio::test]
async fn serves_get_head_queries_metrics_and_callback_routes() {
    let (addr, task) = spawn_server(ProbeSettings::default()).await;

    let ok = request(addr, "GET", "/ok?verbose=1").await;
    assert_eq!(status_line(&ok), "HTTP/1.1 200 OK");
    assert!(ok.contains("Content-Type: text/plain; charset=utf-8"));
    assert!(ok.contains("Content-Length: 3"));
    assert!(ok.contains("Connection: close"));
    assert_eq!(response_body(&ok), "ok\n");

    let ready = request(addr, "GET", "/ready").await;
    assert_eq!(status_line(&ready), "HTTP/1.1 200 OK");
    assert_eq!(response_body(&ready), "ready\n");

    let head = request(addr, "HEAD", "/ok").await;
    assert_eq!(status_line(&head), "HTTP/1.1 200 OK");
    assert!(head.contains("Content-Length: 3"));
    assert_eq!(response_body(&head), "");

    let metrics = request(addr, "GET", "/metrics").await;
    assert_eq!(status_line(&metrics), "HTTP/1.1 200 OK");
    assert!(metrics.contains("Content-Type: text/plain; version=0.0.4; charset=utf-8"));
    assert_eq!(
        response_body(&metrics),
        "# HELP probe_test test\nprobe_test 1\n"
    );

    let unavailable = request(addr, "GET", "/unavailable").await;
    assert_eq!(
        status_line(&unavailable),
        "HTTP/1.1 503 Service Unavailable"
    );
    assert_eq!(response_body(&unavailable), "nope\n");

    let missing = request(addr, "GET", "/missing").await;
    assert_eq!(status_line(&missing), "HTTP/1.1 404 Not Found");
    assert_eq!(response_body(&missing), "not found\n");

    let post = request(addr, "POST", "/ok").await;
    assert_eq!(status_line(&post), "HTTP/1.1 405 Method Not Allowed");
    assert!(post.contains("Allow: GET, HEAD\r\n"));
    assert_eq!(response_body(&post), "method not allowed\n");

    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn rejects_malformed_oversize_and_non_utf8_requests() {
    let (addr, task) = spawn_server(ProbeSettings::default()).await;

    let malformed = raw_request(addr, b"BAD\r\n\r\n").await;
    assert_eq!(status_line(&malformed), "HTTP/1.1 400 Bad Request");
    assert_eq!(response_body(&malformed), "malformed request\n");

    let bad_version = raw_request(addr, b"GET /ok HTTP/2.0\r\n\r\n").await;
    assert_eq!(status_line(&bad_version), "HTTP/1.1 400 Bad Request");
    assert_eq!(response_body(&bad_version), "malformed request\n");

    let non_utf8 = raw_request(addr, b"GET /\xFF HTTP/1.1\r\n\r\n").await;
    assert_eq!(status_line(&non_utf8), "HTTP/1.1 400 Bad Request");
    assert_eq!(
        response_body(&non_utf8),
        "request headers are not valid UTF-8\n"
    );

    let oversize = vec![b'a'; MAX_REQUEST_BYTES];
    let response = raw_request(addr, &oversize).await;
    assert_eq!(status_line(&response), "HTTP/1.1 400 Bad Request");
    assert_eq!(response_body(&response), "request headers too large\n");

    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn returns_request_timeout_for_incomplete_headers() {
    let settings = ProbeSettings {
        request_timeout: Duration::from_millis(20),
        ..ProbeSettings::default()
    };
    let (addr, task) = spawn_server(settings).await;

    let mut stream = TcpStream::connect(addr)
        .await
        .expect("connect probe server");
    stream
        .write_all(b"GET /ok HTTP/1.1\r\n")
        .await
        .expect("write partial request");
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .await
        .expect("read timeout response");
    assert_eq!(status_line(&response), "HTTP/1.1 408 Request Timeout");
    assert_eq!(response_body(&response), "request timed out\n");

    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn serves_request_terminator_split_across_reads() {
    let (addr, task) = spawn_server(ProbeSettings::default()).await;
    let mut stream = TcpStream::connect(addr)
        .await
        .expect("connect probe server");
    stream
        .write_all(b"GET /ok HTTP/1.1\r\nHost: loc")
        .await
        .expect("write first chunk");
    stream
        .write_all(b"alhost\r\n\r\n")
        .await
        .expect("write terminator chunk");
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .await
        .expect("read response");
    assert_eq!(status_line(&response), "HTTP/1.1 200 OK");
    assert_eq!(response_body(&response), "ok\n");
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn drops_connections_above_the_connection_limit() {
    let settings = ProbeSettings {
        max_connections: 1,
        request_timeout: Duration::from_secs(30),
        ..ProbeSettings::default()
    };
    let (addr, task) = spawn_server(settings).await;

    let mut first = TcpStream::connect(addr)
        .await
        .expect("connect first probe client");
    first
        .write_all(b"GET /ok HTTP/1.1\r\n")
        .await
        .expect("hold first connection");

    let mut second = TcpStream::connect(addr)
        .await
        .expect("connect second probe client");
    let mut buffered = [0_u8; 1];
    let read = timeout_read(&mut second, &mut buffered).await;
    assert!(
        matches!(read, Ok(0)),
        "server must close over-limit connection: {read:?}"
    );

    drop(first);
    task.abort();
    let _ = task.await;
}

async fn timeout_read(stream: &mut TcpStream, buffer: &mut [u8]) -> std::io::Result<usize> {
    tokio::time::timeout(Duration::from_secs(5), stream.read(buffer))
        .await
        .expect("connection close before test timeout")
}

#[tokio::test]
async fn start_probe_reports_bind_errors_and_serves_routes() {
    let occupied = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind occupied probe port");
    let occupied_addr = occupied.local_addr().expect("local addr");
    let error = start_probe(occupied_addr, "test", TestHandler)
        .await
        .expect_err("bind error");
    assert!(matches!(error, ProbeError::Bind { addr, .. } if addr == occupied_addr));
    assert!(error.to_string().contains(&occupied_addr.to_string()));
    drop(occupied);

    let reserved = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("reserve probe port");
    let addr = reserved.local_addr().expect("local addr");
    drop(reserved);
    let handle = start_probe(addr, "test", TestHandler)
        .await
        .expect("start probe listener");
    let response = request(addr, "GET", "/ok").await;
    assert_eq!(status_line(&response), "HTTP/1.1 200 OK");
    assert_eq!(response_body(&response), "ok\n");
    drop(handle);
}

#[tokio::test]
async fn dropping_handle_aborts_listener() {
    let reserved = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("reserve probe port");
    let addr = reserved.local_addr().expect("local addr");
    drop(reserved);
    let handle = start_probe(addr, "test", TestHandler)
        .await
        .expect("start probe listener");
    let response = request(addr, "GET", "/ready").await;
    assert_eq!(status_line(&response), "HTTP/1.1 200 OK");
    drop(handle);
    tokio::task::yield_now().await;
    assert!(
        TcpStream::connect(addr).await.is_err(),
        "dropping the handle aborts the listener task"
    );
}

#[tokio::test]
async fn local_addr_reports_bound_port() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind probe port");
    let expected = listener.local_addr().expect("local addr");
    let server = ProbeServer::new(listener, "test", TestHandler);
    assert_eq!(server.local_addr().expect("server local addr"), expected);
}
