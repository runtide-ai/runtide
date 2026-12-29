// SPDX-License-Identifier: Apache-2.0

#![cfg(test)]

use super::*;
use axum::routing::get;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Serializes listener tests so process-wide connection gauges stay isolated.
static TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn test_router() -> Router {
    Router::new().route("/healthz", get(|| async { "ok" }))
}

fn spawn_test_server(
    max_connections: usize,
    header_read_timeout: Duration,
) -> (
    SocketAddr,
    watch::Sender<bool>,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    listener.set_nonblocking(true).expect("nonblocking");
    let addr = listener.local_addr().expect("addr");
    let listener = TcpListener::from_std(listener).expect("tokio listener");
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = spawn_http_server(
        listener,
        test_router(),
        shutdown_rx,
        HttpTransportSettings {
            max_connections,
            header_read_timeout,
        },
    );
    (addr, shutdown_tx, task)
}

async fn wait_for_active(expected: i64) {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if global()
                .render_prometheus()
                .contains(&format!("runtide_http_connections_active {expected}\n"))
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("active connection gauge");
}

fn rejected_total() -> u64 {
    global()
        .render_prometheus()
        .lines()
        .find_map(|line| {
            line.strip_prefix("runtide_http_connections_rejected_total ")
                .and_then(|value| value.parse().ok())
        })
        .unwrap_or(0)
}

#[tokio::test]
async fn rejects_connections_over_the_cap_with_503() {
    let _guard = TEST_LOCK.lock().await;
    let (addr, shutdown_tx, task) = spawn_test_server(1, Duration::from_secs(5));
    let rejected_before = rejected_total();
    let first = TcpStream::connect(addr).await.expect("first connection");
    wait_for_active(1).await;

    let mut second = TcpStream::connect(addr).await.expect("second connection");
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(2), second.read_to_end(&mut response))
        .await
        .expect("rejection response")
        .expect("read rejection");
    let response = String::from_utf8(response).expect("utf8 response");
    assert!(
        response.starts_with("HTTP/1.1 503 Service Unavailable"),
        "{response}"
    );
    assert!(response.contains("Retry-After: 1"), "{response}");
    assert!(response.contains("too many connections"), "{response}");
    assert_eq!(rejected_total(), rejected_before + 1);
    assert!(
        global()
            .render_prometheus()
            .contains("runtide_http_connections_active 1\n")
    );

    drop(first);
    let _ = shutdown_tx.send(true);
    task.abort();
    wait_for_active(0).await;
}

#[tokio::test]
async fn closes_slow_header_connection_after_header_timeout() {
    let _guard = TEST_LOCK.lock().await;
    let (addr, shutdown_tx, task) = spawn_test_server(4, Duration::from_millis(100));
    let mut stream = TcpStream::connect(addr).await.expect("connection");
    stream
        .write_all(b"GET /healthz HTTP/1.1\r\nHost: x\r\n")
        .await
        .expect("partial header");
    let mut buffer = [0_u8; 64];
    let read = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut buffer))
        .await
        .expect("server must close the stalled connection");
    match read {
        Ok(0) | Err(_) => {}
        Ok(count) => panic!("unexpected bytes before close: {count}"),
    }

    let _ = shutdown_tx.send(true);
    task.abort();
}

#[tokio::test]
async fn closes_idle_keep_alive_connection_after_header_timeout() {
    let _guard = TEST_LOCK.lock().await;
    let (addr, shutdown_tx, task) = spawn_test_server(4, Duration::from_millis(100));
    let mut stream = TcpStream::connect(addr).await.expect("connection");
    stream
        .write_all(b"GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n")
        .await
        .expect("request");
    let mut response = Vec::new();
    let mut chunk = [0_u8; 256];
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let count = stream.read(&mut chunk).await.expect("read response");
            assert_ne!(count, 0, "connection closed before response");
            response.extend_from_slice(&chunk[..count]);
            if response.ends_with(b"ok") {
                break;
            }
        }
    })
    .await
    .expect("response headers");
    let response_head = String::from_utf8_lossy(&response);
    assert!(
        response_head.starts_with("HTTP/1.1 200 OK"),
        "{response_head}"
    );

    let mut buffer = [0_u8; 64];
    let read = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut buffer))
        .await
        .expect("idle keep-alive connection must close");
    match read {
        Ok(0) | Err(_) => {}
        Ok(count) => panic!("unexpected bytes instead of close: {count}"),
    }
    wait_for_active(0).await;

    let _ = shutdown_tx.send(true);
    task.abort();
}
