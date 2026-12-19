// SPDX-License-Identifier: Apache-2.0

//! Lease, cleanup, and shutdown boundaries around one claimed work item.
//!
//! The lease is what keeps two workers off the same session, so these tests pin down when a
//! heartbeat ends work (state changes, refusals, expiry, fatal statuses) and what cleanup owes the
//! control plane and the filesystem afterwards.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::json;
use tokio::sync::watch;

use crate::client::WorkerClient;
use crate::client::tests::mock_server::{MockServer, Reply, Route, WAIT_TIMEOUT, route};

use super::harness::*;
use crate::client::WorkerError;
use std::path::PathBuf;

fn heartbeat_route(reply: Reply) -> Route {
    route("POST", "*/work/work_1/heartbeat", vec![reply])
}

/// Spawns the real heartbeat task against `server` and returns its stop signal, the observed
/// last state, and the join handle.
#[allow(clippy::type_complexity)]
async fn spawn_beat(
    server: &MockServer,
    initial_deadline: tokio::time::Instant,
) -> (
    watch::Receiver<bool>,
    Arc<Mutex<Option<String>>>,
    tokio::task::JoinHandle<()>,
) {
    let worker = raw_worker(|config| config.heartbeat_interval_seconds = 0);
    let client = WorkerClient::new(&server.base_url).expect("client");
    let (stop_tx, stop_rx) = watch::channel(false);
    let state = Arc::new(Mutex::new(None));
    let handle = worker.spawn_heartbeat(
        client,
        work_item(),
        stop_tx,
        Arc::clone(&state),
        initial_deadline,
    );
    (stop_rx, state, handle)
}

#[tokio::test]
async fn heartbeat_stops_work_when_the_control_plane_asks_to_stop() {
    let server = MockServer::start(vec![heartbeat_route(Reply::json(
        200,
        json!({"state": "stopping", "ttl_seconds": 30, "lease_extended": true}),
    ))])
    .await;
    let (mut stop_rx, state, handle) = spawn_beat(
        &server,
        tokio::time::Instant::now() + Duration::from_secs(30),
    )
    .await;
    tokio::time::timeout(WAIT_TIMEOUT, stop_rx.changed())
        .await
        .expect("stop requested")
        .expect("watch open");
    assert!(*stop_rx.borrow());
    assert_eq!(
        *state.lock().expect("state lock"),
        Some("stopping".to_owned()),
        "the reported state must be recorded before it is acted on"
    );
    handle.await.expect("heartbeat task");
    assert_eq!(server.count("POST", "*/work/work_1/heartbeat"), 1);
}

#[tokio::test]
async fn expired_lease_stops_work_before_the_first_renewal() {
    let server = MockServer::start(vec![heartbeat_route(Reply::Hang)]).await;
    let (mut stop_rx, _state, handle) = spawn_beat(
        &server,
        tokio::time::Instant::now() - Duration::from_secs(1),
    )
    .await;
    tokio::time::timeout(WAIT_TIMEOUT, stop_rx.changed())
        .await
        .expect("expired lease stops work")
        .expect("watch open");
    assert!(*stop_rx.borrow());
    handle.await.expect("heartbeat task");
    assert_eq!(
        server.count("POST", "*/work/work_1/heartbeat"),
        0,
        "an already expired lease must not be renewed"
    );
}

#[tokio::test]
async fn transient_heartbeat_failure_is_retried_within_the_lease() {
    let server = MockServer::start(vec![route(
        "POST",
        "*/work/work_1/heartbeat",
        vec![
            Reply::envelope(503, "overloaded_error", "Overloaded"),
            Reply::json(
                200,
                json!({"state": "active", "ttl_seconds": 30, "lease_extended": true}),
            ),
        ],
    )])
    .await;
    let (stop_rx, state, handle) = spawn_beat(
        &server,
        tokio::time::Instant::now() + Duration::from_secs(30),
    )
    .await;
    // The third beat can only be sent after the successful second reply was processed, so
    // waiting for it proves the retry landed rather than racing it.
    server
        .await_request_count("POST", "*/work/work_1/heartbeat", 3)
        .await;
    assert!(
        !*stop_rx.borrow(),
        "a retryable heartbeat failure must not stop work while the lease holds"
    );
    assert_eq!(
        *state.lock().expect("state lock"),
        Some("active".to_owned()),
        "the successful retry must land"
    );
    handle.abort();
}

#[tokio::test]
async fn session_fatal_heartbeat_status_stops_work_without_retrying() {
    let server = MockServer::start(vec![heartbeat_route(Reply::envelope(
        401,
        "authentication_error",
        "session token was revoked",
    ))])
    .await;
    let (mut stop_rx, _state, handle) = spawn_beat(
        &server,
        tokio::time::Instant::now() + Duration::from_secs(30),
    )
    .await;
    tokio::time::timeout(WAIT_TIMEOUT, stop_rx.changed())
        .await
        .expect("fatal heartbeat stops work")
        .expect("watch open");
    assert!(*stop_rx.borrow());
    handle.await.expect("heartbeat task");
    assert_eq!(
        server.count("POST", "*/work/work_1/heartbeat"),
        1,
        "a fatal status must not be retried"
    );
}

/// Routes for a claim that is acked, leased, and then either refused or already stopping.
fn claim_routes_with(heartbeat: Reply) -> Vec<Route> {
    vec![
        route(
            "POST",
            "/v1/environments/env_1/work/work_1/ack",
            vec![Reply::json(200, json!({}))],
        ),
        heartbeat_route(heartbeat),
        route(
            "POST",
            "*/work/work_1/stop",
            vec![Reply::json(200, json!({}))],
        ),
    ]
}

async fn run_claim(routes: Vec<Route>) -> (MockServer, Result<(), WorkerError>, PathBuf) {
    let server = MockServer::start(routes).await;
    let work_root = temp_work_root("lease");
    let worker = dev_worker(|config| config.work_root = work_root.clone());
    let client = WorkerClient::new(&server.base_url).expect("client");
    let work = work_item();
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let result = worker
        .run_work(&client, &work, &shutdown_rx, "worker-1")
        .await;
    (server, result, work_root)
}

#[tokio::test]
async fn refused_initial_lease_cleans_up_and_force_stops() {
    let (server, result, work_root) = run_claim(claim_routes_with(Reply::json(
        200,
        json!({"state": "active", "ttl_seconds": 30, "lease_extended": false}),
    )))
    .await;
    result.expect("refused lease is a clean stop");
    assert_eq!(server.count("POST", "*/work/work_1/stop"), 1);
    let stop = &server.matching("POST", "*/work/work_1/stop")[0];
    assert_eq!(
        stop.json()["force"],
        true,
        "a refused lease must force-stop"
    );
    assert_eq!(
        server.count("GET", "/v1/sessions/session_1"),
        0,
        "work without a lease must never start the session"
    );
    assert_eq!(dir_entries(&work_root), 0, "the sandbox must be removed");
}

#[tokio::test]
async fn already_stopping_work_is_cleaned_up_without_streaming() {
    let (server, result, work_root) = run_claim(claim_routes_with(Reply::json(
        200,
        json!({"state": "stopping", "ttl_seconds": 30, "lease_extended": true}),
    )))
    .await;
    result.expect("already-stopping work ends cleanly");
    assert_eq!(server.count("GET", "/v1/sessions/session_1"), 0);
    assert_eq!(server.count("GET", "*/events/stream"), 0);
    assert_eq!(
        server.matching("POST", "*/work/work_1/stop")[0].json()["force"],
        true
    );
    assert_eq!(dir_entries(&work_root), 0);
}

#[tokio::test]
async fn terminated_session_force_stops_and_removes_the_workdir() {
    let mut routes = claim_routes_with(Reply::json(
        200,
        json!({"state": "active", "ttl_seconds": 30, "lease_extended": true}),
    ));
    routes.extend(session_fixture(vec![Reply::Stream(vec![
        status_running(1),
        terminated(2),
    ])]));
    let (server, result, work_root) = run_claim(routes).await;
    result.expect("terminated session");
    assert_eq!(server.count("GET", "*/events/stream"), 1);
    assert_eq!(
        server.matching("POST", "*/work/work_1/stop")[0].json()["force"],
        true
    );
    assert_eq!(
        dir_entries(&work_root),
        0,
        "the workdir is removed unless it is kept for inspection"
    );
}

#[tokio::test]
async fn keep_workdirs_preserves_the_sandbox_after_a_session() {
    let mut routes = claim_routes_with(Reply::json(
        200,
        json!({"state": "active", "ttl_seconds": 30, "lease_extended": true}),
    ));
    routes.extend(session_fixture(vec![Reply::Stream(vec![terminated(1)])]));
    let server = MockServer::start(routes).await;
    let work_root = temp_work_root("keep");
    let worker = dev_worker(|config| {
        config.work_root = work_root.clone();
        config.keep_workdirs = true;
    });
    let client = WorkerClient::new(&server.base_url).expect("client");
    let work = work_item();
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    worker
        .run_work(&client, &work, &shutdown_rx, "worker-1")
        .await
        .expect("terminated session");
    assert_eq!(
        dir_entries(&work_root),
        1,
        "MA_WORKER_KEEP_WORKDIRS must leave exactly one workdir behind"
    );
    let kept = std::fs::read_dir(&work_root)
        .expect("work root")
        .next()
        .expect("one kept workdir")
        .expect("readable entry")
        .path();
    assert!(
        kept.file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with("work-")),
        "unexpected kept directory {}",
        kept.display()
    );
    let _ = std::fs::remove_dir_all(&work_root);
}

fn dir_entries(path: &std::path::Path) -> usize {
    std::fs::read_dir(path)
        .map(|entries| entries.count())
        .unwrap_or_default()
}
