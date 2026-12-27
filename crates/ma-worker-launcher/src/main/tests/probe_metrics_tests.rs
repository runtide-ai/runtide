// SPDX-License-Identifier: Apache-2.0
//! Launcher metrics rendering and probe listener tests.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use ma_probe::ProbeServer;
use ma_worker_launcher::metrics::LauncherMetrics;
use ma_worker_launcher::probe::{ProbeState, start_probe};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[test]
fn renders_all_metrics_with_labels_histogram_and_escaping() {
    let metrics = LauncherMetrics::new();
    metrics.record_reconcile("ok");
    metrics.record_reconcile("error");
    metrics.record_claim("claimed");
    metrics.record_claim("empty");
    metrics.set_managed(&[("backoff", 1), ("running", 2), ("adopted", 3)]);
    metrics.record_start("default", "ok");
    metrics.record_start("default", "error");
    metrics.record_report("worker_started", "ok");
    metrics.record_report("worker_failed", "launch_lease_lost");
    metrics.record_reaped("terminal");
    metrics.record_reaped("orphan");
    metrics.record_reaped("error");
    metrics.observe_request_duration("claims", 0.01);
    metrics.observe_request_duration("claims", 0.02);
    metrics.observe_request_duration("snapshot", 3.0);
    let rendered = metrics.render();
    for expected in [
        "runtide_launcher_reconciles_total{outcome=\"ok\"} 1",
        "runtide_launcher_reconciles_total{outcome=\"error\"} 1",
        "runtide_launcher_claims_total{outcome=\"claimed\"} 1",
        "runtide_launcher_claims_total{outcome=\"empty\"} 1",
        "runtide_launcher_managed_launches{state=\"backoff\"} 1",
        "runtide_launcher_managed_launches{state=\"running\"} 2",
        "runtide_launcher_managed_launches{state=\"adopted\"} 3",
        "runtide_launcher_starts_total{profile=\"default\",outcome=\"ok\"} 1",
        "runtide_launcher_starts_total{profile=\"default\",outcome=\"error\"} 1",
        "runtide_launcher_reports_total{event=\"worker_started\",outcome=\"ok\"} 1",
        "runtide_launcher_reports_total{event=\"worker_failed\",outcome=\"launch_lease_lost\"} 1",
        "runtide_launcher_reaped_total{reason=\"terminal\"} 1",
        "runtide_launcher_reaped_total{reason=\"orphan\"} 1",
        "runtide_launcher_reaped_total{reason=\"error\"} 1",
        "TYPE runtide_launcher_request_duration_seconds histogram",
        "runtide_launcher_request_duration_seconds_bucket{operation=\"claims\",le=\"0.05\"} 2",
        "runtide_launcher_request_duration_seconds_bucket{operation=\"claims\",le=\"+Inf\"} 2",
        "runtide_launcher_request_duration_seconds_count{operation=\"claims\"} 2",
        "runtide_launcher_request_duration_seconds_count{operation=\"snapshot\"} 1",
    ] {
        assert!(
            rendered.contains(expected),
            "missing {expected:?} in:\n{rendered}"
        );
    }

    metrics.record_start("weird\"profile\nname", "ok");
    let escaped = metrics.render();
    assert!(
        escaped.contains("profile=\"weird\\\"profile\\nname\""),
        "{escaped}"
    );
    metrics.observe_request_duration("bad", f64::NAN);
    assert!(metrics.render().contains("operation=\"bad\""));
}

async fn request(addr: std::net::SocketAddr, method: &str, path: &str) -> String {
    let mut stream = TcpStream::connect(addr).await.expect("connect probe");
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

#[tokio::test]
async fn probe_serves_healthz_metrics_and_method_errors() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let metrics = Arc::new(LauncherMetrics::new());
    metrics.record_reconcile("ok");
    let scheduling = Arc::new(AtomicBool::new(true));
    let state = ProbeState::new(Arc::clone(&metrics), Arc::clone(&scheduling));
    let server = ProbeServer::new(listener, "launcher", state);
    let task = tokio::spawn(server.run());

    let health = request(addr, "GET", "/healthz").await;
    assert_eq!(status_line(&health), "HTTP/1.1 200 OK");
    assert_eq!(response_body(&health), "ok\n");
    let health_query = request(addr, "GET", "/healthz?verbose=1").await;
    assert_eq!(status_line(&health_query), "HTTP/1.1 200 OK");
    let head = request(addr, "HEAD", "/healthz").await;
    assert_eq!(status_line(&head), "HTTP/1.1 200 OK");
    assert_eq!(response_body(&head), "");

    let metrics_response = request(addr, "GET", "/metrics").await;
    assert_eq!(status_line(&metrics_response), "HTTP/1.1 200 OK");
    assert!(
        metrics_response.contains("text/plain; version=0.0.4"),
        "{metrics_response}"
    );
    assert!(
        response_body(&metrics_response)
            .contains("runtide_launcher_reconciles_total{outcome=\"ok\"} 1"),
        "{metrics_response}"
    );

    let missing = request(addr, "GET", "/missing").await;
    assert_eq!(status_line(&missing), "HTTP/1.1 404 Not Found");
    let method = request(addr, "POST", "/healthz").await;
    assert_eq!(status_line(&method), "HTTP/1.1 405 Method Not Allowed");
    assert!(method.contains("Allow: GET, HEAD"));

    scheduling.store(false, Ordering::Relaxed);
    let unavailable = request(addr, "GET", "/healthz").await;
    assert_eq!(
        status_line(&unavailable),
        "HTTP/1.1 503 Service Unavailable"
    );
    assert_eq!(response_body(&unavailable), "not scheduling\n");
    task.abort();
}

#[tokio::test]
async fn start_probe_disables_when_addr_is_none() {
    let metrics = Arc::new(LauncherMetrics::new());
    let state = ProbeState::new(metrics, Arc::new(AtomicBool::new(true)));
    let handle = start_probe(None, state).await.expect("disabled probe");
    assert!(handle.is_none());
}

#[tokio::test]
async fn start_probe_reports_bind_errors_and_serves_healthz() {
    let occupied = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind occupied probe port");
    let addr = occupied.local_addr().expect("occupied addr");
    let state = ProbeState::new(
        Arc::new(LauncherMetrics::new()),
        Arc::new(AtomicBool::new(true)),
    );
    let error = start_probe(Some(addr), state)
        .await
        .expect_err("bind error");
    let message = error.to_string();
    assert!(
        message.contains("cannot bind launcher probe listener"),
        "{message}"
    );
    assert!(message.contains(&addr.to_string()), "{message}");
    drop(occupied);

    let reserved = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("reserve port");
    let addr = reserved.local_addr().expect("reserved addr");
    drop(reserved);
    let state = ProbeState::new(
        Arc::new(LauncherMetrics::new()),
        Arc::new(AtomicBool::new(true)),
    );
    let handle = start_probe(Some(addr), state)
        .await
        .expect("start probe listener")
        .expect("probe enabled");
    let response = request(addr, "GET", "/healthz").await;
    assert_eq!(status_line(&response), "HTTP/1.1 200 OK");
    assert_eq!(response_body(&response), "ok\n");
    drop(handle);
}
