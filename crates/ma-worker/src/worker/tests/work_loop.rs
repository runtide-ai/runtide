// SPDX-License-Identifier: Apache-2.0

//! The claim loop: single-process work dispatch, shutdown cleanup, and the poll-status contract that
//! decides whether a worker keeps polling or exits.

use std::path::Path;

use serde_json::{Value, json};
use tokio::sync::watch;

use crate::client::tests::mock_server::{MockServer, Reply, Route, route};

use super::harness::*;

/// Ack, heartbeat, stop, and a held-open session event stream.
fn claim_and_stream_routes() -> Vec<Route> {
    vec![
        route(
            "POST",
            "*/ack",
            vec![Reply::json(200, json!({"state": "starting"}))],
        ),
        route(
            "POST",
            "*/heartbeat",
            vec![Reply::json(
                200,
                json!({"state": "active", "ttl_seconds": 30, "lease_extended": true}),
            )],
        ),
        route(
            "POST",
            "*/stop",
            vec![Reply::json(200, json!({"state": "stopping"}))],
        ),
        route("GET", "*/events/stream", vec![Reply::KeepOpen(Vec::new())]),
    ]
}

/// Poll, session, tip-sequence, claim, and stream routes for the given claimed work items.
fn worker_routes(work: &[(&str, &str, &str)]) -> Vec<Route> {
    let poll = work
        .iter()
        .map(|(work_id, session_id, token)| {
            Reply::json(200, work_payload(work_id, session_id, token))
        })
        .chain(std::iter::once(Reply::json(200, Value::Null)))
        .collect();
    let mut routes = vec![route("GET", "/v1/environments/env_1/work/poll", poll)];
    for (_, session_id, _) in work {
        routes.extend([
            route(
                "GET",
                format!("/v1/sessions/{session_id}"),
                vec![Reply::json(200, json!({"id": session_id, "resources": []}))],
            ),
            route(
                "GET",
                format!("/v1/sessions/{session_id}/events"),
                vec![Reply::json(200, json!({"data": []}))],
            ),
        ]);
    }
    routes.extend(claim_and_stream_routes());
    routes
}

fn dir_count(path: &Path) -> usize {
    std::fs::read_dir(path)
        .map(|entries| entries.count())
        .unwrap_or_default()
}

async fn run_until_streaming(
    worker: &Worker,
    server: &MockServer,
    streams: usize,
) -> (
    watch::Sender<bool>,
    tokio::task::JoinHandle<Result<(), crate::client::WorkerError>>,
) {
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let worker = worker.clone();
    let task = tokio::spawn(async move { worker.run(shutdown_rx).await });
    server
        .await_request_count("GET", "*/events/stream", streams)
        .await;
    (shutdown_tx, task)
}

#[tokio::test]
async fn worker_concurrency_runs_concurrent_execution_units_and_shuts_down_cleanly() {
    let server = MockServer::start(worker_routes(&[
        ("work_1", "session_1", "token_1"),
        ("work_2", "session_2", "token_2"),
    ]))
    .await;
    let work_root = temp_work_root("concurrency");
    let worker = dev_worker_at(&server.base_url, |config| {
        config.work_root = work_root.clone();
        config.worker_id = "worker_concurrency_test".to_owned();
        config.concurrency = 2;
        config.poll_block_ms = 0;
    });
    let (shutdown_tx, task) = run_until_streaming(&worker, &server, 2).await;
    assert_eq!(
        dir_count(&work_root),
        2,
        "both attachments create their own sandboxes"
    );

    let mut ids: Vec<String> = server
        .matching("GET", "/v1/environments/env_1/work/poll")
        .iter()
        .filter_map(|request| request.header("anthropic-worker-id").map(str::to_owned))
        .collect();
    ids.sort();
    ids.dedup();
    assert_eq!(
        ids,
        vec!["worker_concurrency_test".to_owned()],
        "one process poll/claim loop uses the process worker identity"
    );
    let ack_ids: std::collections::HashSet<String> = server
        .matching("POST", "*/ack")
        .iter()
        .filter_map(|request| request.header("anthropic-worker-id").map(str::to_owned))
        .collect();
    assert_eq!(
        ack_ids,
        std::collections::HashSet::from(["worker_concurrency_test".to_owned()])
    );
    let streamed: Vec<String> = server
        .matching("GET", "*/events/stream")
        .iter()
        .map(|request| request.path.clone())
        .collect();
    let distinct: std::collections::HashSet<&str> = streamed.iter().map(String::as_str).collect();
    assert_eq!(
        distinct.len(),
        2,
        "both attachments should claim and stream: {streamed:?}"
    );

    shutdown_tx.send(true).expect("shutdown");
    let result = tokio::time::timeout(WAIT_TIMEOUT, task)
        .await
        .expect("worker shutdown")
        .expect("join");
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(
        dir_count(&work_root),
        0,
        "all sandbox workdirs should be cleaned up"
    );
    let _ = std::fs::remove_dir_all(&work_root);
}

#[tokio::test]
async fn worker_shutdown_cleans_up_sandbox_after_stream_stop() {
    let server = MockServer::start(worker_routes(&[("work_1", "session_1", "token_1")])).await;
    let work_root = temp_work_root("shutdown");
    let worker = dev_worker_at(&server.base_url, |config| {
        config.work_root = work_root.clone();
        config.poll_block_ms = 0;
    });
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = {
        let worker = worker.clone();
        tokio::spawn(async move { worker.run(shutdown_rx).await })
    };
    server.await_request("GET", "*/events/stream").await;
    shutdown_tx.send(true).expect("shutdown");
    let result = tokio::time::timeout(WAIT_TIMEOUT, task)
        .await
        .expect("worker shutdown")
        .expect("join");
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(
        dir_count(&work_root),
        0,
        "sandbox workdir should be cleaned up"
    );
    let _ = std::fs::remove_dir_all(&work_root);
}

#[tokio::test]
async fn invalid_environment_key_fails_the_worker_fast() {
    let server = MockServer::start(vec![route(
        "GET",
        "/v1/environments/env_1/work/poll",
        vec![Reply::envelope(
            401,
            "authentication_error",
            "invalid environment key",
        )],
    )])
    .await;
    let worker = dev_worker_at(&server.base_url, |config| config.poll_block_ms = 0);
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let error = tokio::time::timeout(WAIT_TIMEOUT, worker.run(shutdown_rx))
        .await
        .expect("worker exits on a bad key")
        .expect_err("an invalid environment key is fatal");
    assert_eq!(error.status(), Some(401));
    assert!(
        error.is_session_fatal(),
        "a rejected environment key must not be retried"
    );
    assert_eq!(
        server.count("GET", "/v1/environments/env_1/work/poll"),
        1,
        "the worker must fail fast instead of spinning on a key that can never work"
    );
}

#[tokio::test]
async fn forbidden_environment_key_fails_the_worker_fast() {
    for status in [403u16, 404] {
        let server = MockServer::start(vec![route(
            "GET",
            "/v1/environments/env_1/work/poll",
            vec![Reply::envelope(
                status,
                "permission_error",
                "environment is archived",
            )],
        )])
        .await;
        let worker = dev_worker_at(&server.base_url, |config| config.poll_block_ms = 0);
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let error = worker
            .run(shutdown_rx)
            .await
            .expect_err("fatal poll status");
        assert_eq!(error.status(), Some(status));
        assert_eq!(
            server.count("GET", "/v1/environments/env_1/work/poll"),
            1,
            "status {status} must stop the loop immediately"
        );
    }
}

#[tokio::test]
async fn transient_poll_failures_keep_the_loop_polling() {
    let server = MockServer::start(vec![route(
        "GET",
        "/v1/environments/env_1/work/poll",
        vec![
            Reply::envelope(503, "overloaded_error", "Overloaded"),
            Reply::envelope(500, "api_error", "transient"),
            Reply::json(200, Value::Null),
        ],
    )])
    .await;
    let worker = dev_worker_at(&server.base_url, |config| config.poll_block_ms = 0);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = {
        let worker = worker.clone();
        tokio::spawn(async move { worker.run(shutdown_rx).await })
    };
    // A 401/403/404 poll failure ends the process, so reaching a third poll proves both the 503
    // and the 500 were retried rather than treated as fatal.
    server
        .await_request_count("GET", "/v1/environments/env_1/work/poll", 3)
        .await;
    shutdown_tx.send(true).expect("shutdown");
    let result = tokio::time::timeout(WAIT_TIMEOUT, task)
        .await
        .expect("worker shutdown")
        .expect("join");
    assert!(
        result.is_ok(),
        "retrying keeps the worker alive: {result:?}"
    );
}

#[tokio::test]
async fn claimed_work_is_acked_with_the_process_identity_and_keeps_the_session_claim() {
    let server = MockServer::start(worker_routes(&[("work_1", "session_1", "token_1")])).await;
    let work_root = temp_work_root("identity");
    let worker = dev_worker_at(&server.base_url, |config| {
        config.work_root = work_root.clone();
        config.worker_id = "worker_identity".to_owned();
        config.poll_block_ms = 0;
    });
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = {
        let worker = worker.clone();
        tokio::spawn(async move { worker.run(shutdown_rx).await })
    };
    server.await_request("GET", "*/events/stream").await;
    let ack = server.await_request("POST", "*/ack").await;
    assert_eq!(
        ack.header("anthropic-worker-id"),
        Some("worker_identity"),
        "the ack must be fenced to the identity that claimed the work"
    );
    let stream = &server.matching("GET", "*/events/stream")[0];
    assert_eq!(
        stream.header("authorization"),
        Some("Bearer token_1"),
        "the stream must use the claim-bound session token from the poll secret"
    );
    assert_eq!(stream.header("last-event-id"), Some("0"));
    shutdown_tx.send(true).expect("shutdown");
    let result = tokio::time::timeout(WAIT_TIMEOUT, task)
        .await
        .expect("worker shutdown")
        .expect("join");
    assert!(result.is_ok(), "{result:?}");
    let _ = std::fs::remove_dir_all(&work_root);
}
