// SPDX-License-Identifier: Apache-2.0

//! Lease, heartbeat, and stop boundaries around one claimed work item.

use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use serde_json::json;

use crate::client::WorkerClient;
use crate::client::tests::mock_server::{MockServer, Reply, Route, route};
use crate::sandbox::SandboxFactory;

use super::super::attachment::AttachmentManager;
use super::fakes::{fake_factory, production_capabilities};
use super::harness::*;

fn claim_routes(heartbeat: Reply) -> Vec<Route> {
    vec![
        route(
            "POST",
            "/v1/environments/env_1/work/work_1/ack",
            vec![Reply::json(200, json!({}))],
        ),
        route("POST", "*/work/work_1/heartbeat", vec![heartbeat]),
        route(
            "POST",
            "*/work/work_1/stop",
            vec![Reply::json(200, json!({}))],
        ),
    ]
}

#[tokio::test]
async fn heartbeat_stopping_stops_work_without_fetching_the_session() {
    let routes = claim_routes(Reply::json(
        200,
        json!({"state": "stopping", "ttl_seconds": 30, "lease_extended": true}),
    ));
    let server = MockServer::start(routes).await;
    let worker = dev_worker(|_| {});
    let (factory, _created, _cleaned) = fake_factory(production_capabilities());
    let result = drive_with_factory(
        &worker,
        &server,
        work_item(),
        factory.clone() as Arc<dyn SandboxFactory>,
    )
    .await;
    assert!(
        matches!(result, Ok(super::super::attachment::SessionEnd::Stopped)),
        "{result:?}"
    );
    assert_eq!(server.count("POST", "*/work/work_1/stop"), 1);
    assert_eq!(
        server.matching("POST", "*/work/work_1/stop")[0].json()["force"],
        true
    );
    assert_eq!(server.count("GET", "/v1/sessions/session_1"), 0);
    assert_eq!(
        factory
            .cleanup_calls
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    assert_eq!(factory.created.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[tokio::test]
async fn refused_initial_lease_cleans_up_and_force_stops() {
    let routes = claim_routes(Reply::json(
        200,
        json!({"state": "active", "ttl_seconds": 30, "lease_extended": false}),
    ));
    let server = MockServer::start(routes).await;
    let worker = dev_worker(|_| {});
    let (factory, _created, _cleaned) = fake_factory(production_capabilities());
    let result = drive_with_factory(
        &worker,
        &server,
        work_item(),
        factory.clone() as Arc<dyn SandboxFactory>,
    )
    .await;
    assert!(
        matches!(result, Ok(super::super::attachment::SessionEnd::Stopped)),
        "{result:?}"
    );
    assert_eq!(server.count("POST", "*/work/work_1/stop"), 1);
    assert_eq!(
        server.matching("POST", "*/work/work_1/stop")[0].json()["force"],
        true,
        "a refused lease must force-stop"
    );
    assert_eq!(
        server.count("GET", "/v1/sessions/session_1"),
        0,
        "work without a lease must never start the session"
    );
    assert_eq!(
        factory
            .cleanup_calls
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    assert_eq!(factory.created.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[tokio::test]
async fn periodic_lease_loss_cancels_the_attachment_and_force_stops() {
    let mut routes = vec![
        route(
            "POST",
            "/v1/environments/env_1/work/work_1/ack",
            vec![Reply::json(200, json!({}))],
        ),
        route(
            "POST",
            "*/work/work_1/heartbeat",
            vec![
                Reply::json(
                    200,
                    json!({"state": "active", "ttl_seconds": 30, "lease_extended": true}),
                ),
                Reply::json(
                    200,
                    json!({"state": "active", "ttl_seconds": 30, "lease_extended": false}),
                ),
            ],
        ),
        route(
            "POST",
            "*/work/work_1/stop",
            vec![Reply::json(200, json!({}))],
        ),
    ];
    routes.extend(session_routes(empty_session()));
    routes.push(stream_route(vec![Reply::KeepOpen(Vec::new())]));
    let server = MockServer::start(routes).await;
    let worker = dev_worker(|config| config.heartbeat_interval_seconds = 1);
    let (factory, _created, _cleaned) = fake_factory(production_capabilities());
    let result = drive_with_factory(
        &worker,
        &server,
        work_item(),
        factory.clone() as Arc<dyn SandboxFactory>,
    )
    .await;
    assert!(
        matches!(result, Ok(super::super::attachment::SessionEnd::Stopped)),
        "{result:?}"
    );
    assert_eq!(server.count("POST", "*/work/work_1/stop"), 1);
    let streamed = server.count("GET", "*/events/stream");
    assert!(
        streamed <= 1,
        "lease loss must stop the stream pump: {streamed}"
    );
    assert!(worker.metrics().lease_losses() >= 1);
    assert_eq!(factory.created.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(
        factory
            .cleanup_calls
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert!(factory.cleaned.load(std::sync::atomic::Ordering::SeqCst));
}

#[tokio::test]
async fn transient_heartbeat_failure_is_retried_within_the_lease() {
    let mut routes = vec![
        route(
            "POST",
            "/v1/environments/env_1/work/work_1/ack",
            vec![Reply::json(200, json!({}))],
        ),
        route(
            "POST",
            "*/work/work_1/heartbeat",
            vec![
                Reply::json(
                    200,
                    json!({"state": "active", "ttl_seconds": 30, "lease_extended": true}),
                ),
                Reply::envelope(503, "overloaded_error", "Overloaded"),
                Reply::json(
                    200,
                    json!({"state": "active", "ttl_seconds": 30, "lease_extended": true}),
                ),
            ],
        ),
        route(
            "POST",
            "*/work/work_1/stop",
            vec![Reply::json(200, json!({}))],
        ),
    ];
    routes.extend(session_routes(empty_session()));
    routes.push(stream_route(vec![Reply::KeepOpen(Vec::new())]));
    let server = MockServer::start(routes).await;
    let mut config =
        crate::config::WorkerConfig::new(server.base_url.clone(), "env_1", ENVIRONMENT_KEY);
    config.deployment_profile = crate::config::DeploymentProfile::Development;
    config.work_root = temp_work_root("heartbeat-retry");
    config.heartbeat_interval_seconds = 1;
    let (factory, _created, _cleaned) = fake_factory(production_capabilities());
    let client = WorkerClient::new(&server.base_url).expect("client");
    let manager = AttachmentManager::new(
        config,
        client,
        factory.clone() as Arc<dyn SandboxFactory>,
        Arc::new(AtomicU64::new(1)),
        Arc::new(super::super::WorkerRuntimeMetrics::default()),
        8,
    );
    let reservation = manager.try_begin_poll().expect("reservation");
    let (_id, done) = manager
        .accept_claim(reservation, work_item())
        .expect("claim");
    server
        .await_request_count("POST", "*/work/work_1/heartbeat", 3)
        .await;
    assert_eq!(server.count("POST", "*/work/work_1/stop"), 0);
    assert!(!done.is_terminated());
    manager.shutdown(Duration::from_secs(2)).await;
    let outcome = tokio::time::timeout(WAIT_TIMEOUT, done)
        .await
        .expect("outcome")
        .expect("outcome channel");
    assert!(outcome.error.is_none(), "{:?}", outcome.error);
}
