// SPDX-License-Identifier: Apache-2.0

#![cfg(test)]

use std::time::Duration;

use ma_probe::ProbeServer;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use super::*;

fn test_config(probe_addr: Option<SocketAddr>) -> WorkerConfig {
    let mut config = WorkerConfig::new("http://127.0.0.1:8080", "env_probe", "ma_env_key");
    config.worker_id = "worker-probe-1".to_owned();
    config.concurrency = 3;
    config.max_attachments = Some(5);
    config.probe_addr = probe_addr;
    config
}

async fn request(addr: SocketAddr, method: &str, path: &str) -> String {
    let mut stream = TcpStream::connect(addr)
        .await
        .expect("connect probe server");
    let payload =
        format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream
        .write_all(payload.as_bytes())
        .await
        .expect("write request");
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

async fn spawn_test_server() -> (SocketAddr, watch::Sender<bool>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind random probe port");
    let addr = listener.local_addr().expect("local addr");
    let state = Arc::new(WorkerProbe::new(&test_config(Some(addr))));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handler = WorkerProbeHandler {
        probe: state,
        shutdown: shutdown_rx,
    };
    let server = ProbeServer::new(listener, "worker", handler);
    let task = tokio::spawn(server.run());
    (addr, shutdown_tx, task)
}

#[test]
fn parses_probe_address_and_rejects_invalid_values() {
    assert_eq!(parse_probe_addr("").expect("empty disables"), None);
    assert_eq!(parse_probe_addr("   ").expect("blank disables"), None);
    assert_eq!(
        parse_probe_addr(" 0.0.0.0:9090 ").expect("socket address"),
        Some("0.0.0.0:9090".parse().expect("addr"))
    );
    assert_eq!(
        parse_probe_addr("[::1]:9091").expect("ipv6 address"),
        Some("[::1]:9091".parse().expect("addr"))
    );
    for invalid in ["9090", "localhost", "0.0.0.0:0", "0.0.0.0:notaport"] {
        let error = parse_probe_addr(invalid).expect_err("invalid address rejected");
        assert!(
            error.to_string().contains("MA_WORKER_PROBE_ADDR"),
            "{error}"
        );
    }
}

#[test]
fn config_applies_probe_address_from_env() {
    let mut config = test_config(None);
    config
        .apply_env_source(|name| {
            (name == "MA_WORKER_PROBE_ADDR").then(|| "0.0.0.0:9090".to_owned())
        })
        .expect("probe env");
    assert_eq!(
        config.probe_addr,
        Some("0.0.0.0:9090".parse().expect("addr"))
    );
    assert!(format!("{config:?}").contains("probe_addr: Some(0.0.0.0:9090)"));

    let mut invalid = test_config(None);
    let error = invalid
        .apply_env_source(|name| (name == "MA_WORKER_PROBE_ADDR").then(|| "9090".to_owned()))
        .expect_err("invalid probe env");
    assert!(
        error.to_string().contains("MA_WORKER_PROBE_ADDR"),
        "{error}"
    );
}

#[tokio::test]
async fn serves_health_readiness_and_metrics_over_http() {
    let (addr, shutdown_tx, task) = spawn_test_server().await;

    let health = request(addr, "GET", "/healthz").await;
    assert_eq!(status_line(&health), "HTTP/1.1 200 OK");
    assert_eq!(response_body(&health), "ok\n");

    let ready = request(addr, "GET", "/readyz?verbose=1").await;
    assert_eq!(status_line(&ready), "HTTP/1.1 200 OK");
    assert_eq!(response_body(&ready), "ready\n");

    let metrics = request(addr, "GET", "/metrics").await;
    assert_eq!(status_line(&metrics), "HTTP/1.1 200 OK");
    assert!(metrics.contains("Content-Type: text/plain; version=0.0.4"));
    let body = response_body(&metrics);
    assert!(body.contains("runtide_worker_up 1"), "{body}");
    assert!(body.contains("runtide_worker_active 1"), "{body}");
    assert!(body.contains("runtide_worker_concurrency 3"), "{body}");
    assert!(body.contains("runtide_worker_max_attachments 5"), "{body}");
    assert!(
        body.contains("runtide_worker_execution_permit_limit 3"),
        "{body}"
    );
    assert!(body.contains("runtide_worker_attachments 0"), "{body}");
    assert!(
        body.contains("runtide_worker_attachment_reservations 0"),
        "{body}"
    );
    assert!(
        body.contains("runtide_worker_execution_queue_depth 0"),
        "{body}"
    );
    assert!(
        body.contains("runtide_worker_cleanup_failures_total 0"),
        "{body}"
    );
    assert!(
        body.contains(
            "runtide_worker_info{worker_id=\"worker-probe-1\",environment_id=\"env_probe\"} 1"
        ),
        "{body}"
    );

    let missing = request(addr, "GET", "/nope").await;
    assert_eq!(status_line(&missing), "HTTP/1.1 404 Not Found");

    let post = request(addr, "POST", "/healthz").await;
    assert_eq!(status_line(&post), "HTTP/1.1 405 Method Not Allowed");
    assert!(post.contains("Allow: GET, HEAD"));

    shutdown_tx.send(true).expect("signal shutdown");
    let unready = request(addr, "GET", "/readyz").await;
    assert_eq!(status_line(&unready), "HTTP/1.1 503 Service Unavailable");
    assert_eq!(response_body(&unready), "shutting down\n");
    let draining = request(addr, "GET", "/metrics").await;
    assert!(response_body(&draining).contains("runtide_worker_active 0"));

    task.abort();
    let _ = task.await;
}

#[test]
fn probe_renders_bound_runtime_metrics() {
    let config = test_config(None);
    let metrics = Arc::new(WorkerRuntimeMetrics::default());
    metrics.attachment_added();
    metrics.initial_waiting_added();
    metrics.executing_added();
    metrics.permit_acquired(Duration::from_millis(5));
    metrics.record_reaper_report();
    metrics.record_reaper_ignored_unmatched();
    metrics.cleanup_failure();
    metrics.lease_loss();
    metrics.admission_succeeded();
    metrics.admission_failed();
    metrics.execution_unit_started();
    metrics.canonical_backpressure();
    let probe = WorkerProbe::with_metrics(&config, Arc::clone(&metrics));
    let body = probe.render_metrics(true);
    assert!(body.contains("runtide_worker_attachments 1"), "{body}");
    assert!(
        body.contains("runtide_worker_initial_admission_waiting 1"),
        "{body}"
    );
    assert!(body.contains("runtide_worker_executing_units 1"), "{body}");
    assert!(
        body.contains("runtide_worker_execution_permits_in_use 1"),
        "{body}"
    );
    assert!(
        body.contains("runtide_worker_permit_wait_count 1"),
        "{body}"
    );
    assert!(
        body.contains("runtide_worker_reaper_reports_total 1"),
        "{body}"
    );
    assert!(
        body.contains("runtide_worker_reaper_ignored_total 1"),
        "{body}"
    );
    assert!(
        body.contains("runtide_worker_cleanup_failures_total 1"),
        "{body}"
    );
    assert!(
        body.contains("runtide_worker_lease_losses_total 1"),
        "{body}"
    );
    assert!(
        body.contains("runtide_worker_admission_successes_total 1"),
        "{body}"
    );
    assert!(
        body.contains("runtide_worker_admission_failures_total 1"),
        "{body}"
    );
    assert!(
        body.contains("runtide_worker_execution_units_total 1"),
        "{body}"
    );
    assert!(
        body.contains("runtide_worker_canonical_backpressure_total 1"),
        "{body}"
    );
}

#[tokio::test]
async fn start_probe_is_disabled_without_address_and_reports_bind_errors() {
    let config = test_config(None);
    let (_tx, rx) = watch::channel(false);
    assert!(start_probe(&config, rx).await.expect("disabled").is_none());

    let occupied = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind occupied port");
    let addr = occupied.local_addr().expect("local addr");
    let config = test_config(Some(addr));
    let (_tx, rx) = watch::channel(false);
    let error = start_probe(&config, rx).await.expect_err("bind error");
    let message = error.to_string();
    assert!(message.contains("MA_WORKER_PROBE_ADDR"), "{message}");
    assert!(message.contains(&addr.to_string()), "{message}");
    drop(occupied);
}

#[tokio::test]
async fn start_probe_serves_until_handle_is_dropped() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("reserve random port");
    let addr = listener.local_addr().expect("local addr");
    drop(listener);
    let config = test_config(Some(addr));
    let (_tx, rx) = watch::channel(false);
    let handle = start_probe(&config, rx)
        .await
        .expect("start probe")
        .expect("probe enabled");
    let response = request(addr, "GET", "/healthz").await;
    assert_eq!(status_line(&response), "HTTP/1.1 200 OK");
    drop(handle);
}
