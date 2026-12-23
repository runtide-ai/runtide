// SPDX-License-Identifier: Apache-2.0

//! Worker lifecycle integration with session containers: startup reconciliation before polling,
//! claim identity, lease-loss cleanup, idle reclamation, shutdown, and concurrent attachments.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::watch;

use crate::client::tests::mock_server::{MockServer, Reply, Route, WAIT_TIMEOUT, route};
use crate::config::{DeploymentProfile, WorkerConfig};
use crate::sandbox::SessionLifecyclePolicy;

use super::Worker;
use super::fakes::{fake_factory, production_capabilities};
use super::harness::{
    ENVIRONMENT_KEY, WORK_ID, empty_session, session_fixture, stream_route, temp_work_root,
    terminated, tool_result_route, work_item, work_payload,
};

async fn wait_until<F, Fut>(limit: Duration, mut condition: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + limit;
    loop {
        if condition().await {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::task::yield_now().await;
    }
}

fn lifecycle_config(base_url: &str, label: &str) -> WorkerConfig {
    let mut config = WorkerConfig::new(base_url, "env_1", ENVIRONMENT_KEY);
    config.deployment_profile = DeploymentProfile::Development;
    config.work_root = temp_work_root(label);
    config.poll_block_ms = 0;
    config
}

fn terminated_routes() -> Vec<Route> {
    let mut routes = vec![
        route(
            "POST",
            "*/work/work_1/ack",
            vec![Reply::json(200, json!({"state": "starting"}))],
        ),
        route(
            "POST",
            "*/work/work_1/heartbeat",
            vec![Reply::json(
                200,
                json!({"state": "active", "ttl_seconds": 30, "lease_extended": true}),
            )],
        ),
        route(
            "POST",
            "*/work/work_1/stop",
            vec![Reply::json(200, json!({"state": "stopping"}))],
        ),
    ];
    routes.extend(session_fixture(vec![Reply::Stream(vec![terminated(1)])]));
    routes
}

#[tokio::test]
async fn worker_reconciles_before_polling_and_fails_closed_when_runtime_unavailable() {
    let server = MockServer::start(vec![route(
        "GET",
        "/v1/environments/env_1/work/poll",
        vec![Reply::json(200, Value::Null)],
    )])
    .await;
    let mut config = lifecycle_config(&server.base_url, "reconcile-fail");
    config.worker_id = "worker-reconcile".to_owned();
    let worker_id = config.worker_id.clone();
    let (factory, _created, _cleaned) = fake_factory(production_capabilities());
    *factory.reconcile_error.lock().expect("reconcile error") =
        Some("container runtime unavailable during orphan reconciliation".to_owned());
    let worker = Worker::with_sandbox_factory(config, factory.clone()).expect("worker");
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let error = worker
        .run(shutdown_rx)
        .await
        .expect_err("unreachable runtime must fail closed");
    assert!(error.to_string().contains("unavailable"), "{error}");
    assert_eq!(
        server.count("GET", "/v1/environments/env_1/work/poll"),
        0,
        "worker must not claim work before reconciliation succeeds"
    );
    assert_eq!(
        factory.reconciled.lock().expect("reconciled").as_slice(),
        &[worker_id]
    );
    assert_eq!(
        factory.shutdowns.load(Ordering::SeqCst),
        1,
        "failed startup still releases any tracked containers"
    );
}

#[tokio::test]
async fn worker_reconciles_once_before_the_first_poll() {
    let server = MockServer::start(vec![route(
        "GET",
        "/v1/environments/env_1/work/poll",
        vec![Reply::json(200, Value::Null)],
    )])
    .await;
    let mut config = lifecycle_config(&server.base_url, "reconcile-ok");
    config.worker_id = "worker-ok".to_owned();
    let (factory, _created, _cleaned) = fake_factory(production_capabilities());
    let worker = Worker::with_sandbox_factory(config, factory.clone()).expect("worker");
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = {
        let worker = worker.clone();
        tokio::spawn(async move { worker.run(shutdown_rx).await })
    };
    server
        .await_request_count("GET", "/v1/environments/env_1/work/poll", 1)
        .await;
    shutdown_tx.send(true).expect("shutdown");
    let result = tokio::time::timeout(WAIT_TIMEOUT, task)
        .await
        .expect("worker stop")
        .expect("join");
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(
        factory.reconciled.lock().expect("reconciled").as_slice(),
        &["worker-ok".to_owned()]
    );
    assert_eq!(factory.shutdowns.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn claimed_work_sandboxes_carry_claim_identity_and_release_on_completion() {
    let server_one = MockServer::start(terminated_routes()).await;
    let mut config = lifecycle_config(&server_one.base_url, "claim-identity");
    config.worker_id = "worker-claim".to_owned();
    let (factory, created, cleaned) = fake_factory(production_capabilities());
    let worker = Worker::with_sandbox_factory(config, factory.clone()).expect("worker");
    let result = super::harness::drive_with_factory(
        &worker,
        &server_one,
        work_item(),
        factory.clone() as Arc<dyn crate::sandbox::SandboxFactory>,
    )
    .await;
    assert!(result.is_ok(), "{result:?}");
    {
        let claims = factory.claims.lock().expect("claims");
        assert_eq!(claims.len(), 1);
        assert_eq!(claims[0].worker_id, "worker-claim");
        assert_eq!(claims[0].work_id, WORK_ID);
        assert_eq!(claims[0].claim_generation, 1);
    }
    assert_eq!(factory.cleanup_calls.load(Ordering::SeqCst), 1);
    assert_eq!(factory.container_cleanup_calls.load(Ordering::SeqCst), 1);
    assert!(cleaned.load(Ordering::SeqCst));
    assert_eq!(created.load(Ordering::SeqCst), 1);

    let server_two = MockServer::start(terminated_routes()).await;
    let result = super::harness::drive_with_factory(
        &worker,
        &server_two,
        work_item(),
        factory.clone() as Arc<dyn crate::sandbox::SandboxFactory>,
    )
    .await;
    assert!(result.is_ok(), "{result:?}");
    {
        let claims = factory.claims.lock().expect("claims");
        assert_eq!(claims.len(), 2);
        assert_eq!(claims[1].claim_generation, 2);
        assert_ne!(claims[0].claim_generation, claims[1].claim_generation);
    }
    assert_eq!(factory.cleanup_calls.load(Ordering::SeqCst), 2);
    assert_eq!(factory.container_cleanup_calls.load(Ordering::SeqCst), 2);
    assert_eq!(created.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn lease_loss_releases_claim_container_and_force_stops_work() {
    let server = MockServer::start(vec![
        route(
            "POST",
            "*/work/work_1/ack",
            vec![Reply::json(200, json!({"state": "starting"}))],
        ),
        route(
            "POST",
            "*/work/work_1/heartbeat",
            vec![Reply::json(
                200,
                json!({"state": "active", "ttl_seconds": 30, "lease_extended": false}),
            )],
        ),
        route(
            "POST",
            "*/work/work_1/stop",
            vec![Reply::json(200, json!({"state": "stopping"}))],
        ),
    ])
    .await;
    let mut config = lifecycle_config(&server.base_url, "lease-loss");
    config.worker_id = "worker-lease".to_owned();
    let (factory, created, cleaned) = fake_factory(production_capabilities());
    let worker = Worker::with_sandbox_factory(config, factory.clone()).expect("worker");
    let result = super::harness::drive_with_factory(
        &worker,
        &server,
        work_item(),
        factory.clone() as Arc<dyn crate::sandbox::SandboxFactory>,
    )
    .await;
    assert!(
        matches!(result, Ok(super::super::attachment::SessionEnd::Stopped)),
        "{result:?}"
    );
    assert_eq!(created.load(Ordering::SeqCst), 0);
    assert!(!cleaned.load(Ordering::SeqCst));
    assert_eq!(factory.cleanup_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        factory.container_cleanup_calls.load(Ordering::SeqCst),
        0,
        "a refused initial lease never admits a sandbox container"
    );
    assert_eq!(server.count("POST", "*/work/work_1/stop"), 1);
    assert_eq!(
        server.matching("POST", "*/work/work_1/stop")[0].json()["force"],
        true
    );
    assert_eq!(server.count("GET", "/v1/sessions/session_1"), 0);
}

#[tokio::test]
async fn worker_reaps_idle_containers_and_shuts_down_factory() {
    let server = MockServer::start(vec![route(
        "GET",
        "/v1/environments/env_1/work/poll",
        vec![Reply::json(200, Value::Null)],
    )])
    .await;
    let mut config = lifecycle_config(&server.base_url, "idle-reap");
    config.worker_id = "worker-reap".to_owned();
    let (base_factory, _created, _cleaned) = fake_factory(production_capabilities());
    let mut cloned = (*base_factory).clone();
    cloned.idle_interval = Some(Duration::from_millis(10));
    let factory = Arc::new(cloned);
    let worker = Worker::with_sandbox_factory(config, factory.clone()).expect("worker");
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = {
        let worker = worker.clone();
        tokio::spawn(async move { worker.run(shutdown_rx).await })
    };
    factory.queue_reaper_report(crate::sandbox::ReapedSandbox {
        work_id: "work_absent".to_owned(),
        claim_generation: 1,
        session_id: "session_absent".to_owned(),
        instance_identity: "identity".to_owned(),
    });
    let metrics = worker.metrics();
    let reaped = wait_until(Duration::from_secs(5), || async {
        factory.reaped.load(Ordering::SeqCst) > 0 && metrics.reaper_reports() > 0
    })
    .await;
    assert!(reaped, "idle reaper task did not run");
    assert_eq!(metrics.reaper_matched(), 0);
    assert_eq!(metrics.reaper_ignored(), 1);
    shutdown_tx.send(true).expect("shutdown");
    let result = tokio::time::timeout(WAIT_TIMEOUT, task)
        .await
        .expect("worker stop")
        .expect("join");
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(factory.shutdowns.load(Ordering::SeqCst), 1);
}

fn concurrent_routes() -> Vec<Route> {
    let poll = vec![
        Reply::json(200, work_payload("work_1", "session_1", "token_1")),
        Reply::json(200, work_payload("work_2", "session_2", "token_2")),
        Reply::json(200, Value::Null),
    ];
    let mut routes = vec![route("GET", "/v1/environments/env_1/work/poll", poll)];
    for session_id in ["session_1", "session_2"] {
        routes.extend([
            route(
                "GET",
                format!("/v1/sessions/{session_id}"),
                vec![Reply::json(200, empty_session())],
            ),
            route(
                "GET",
                format!("/v1/sessions/{session_id}/events"),
                vec![Reply::json(200, json!({"data": []}))],
            ),
        ]);
    }
    routes.extend([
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
        tool_result_route(),
        stream_route(vec![Reply::KeepOpen(Vec::new())]),
    ]);
    routes
}

#[tokio::test]
async fn concurrent_attachments_use_distinct_claim_generations_and_clean_up_all_containers() {
    let server = MockServer::start(concurrent_routes()).await;
    let mut config = lifecycle_config(&server.base_url, "concurrent-lifecycle");
    config.worker_id = "worker-conc".to_owned();
    config.concurrency = 2;
    let (factory, created, cleaned) = fake_factory(production_capabilities());
    let worker = Worker::with_sandbox_factory(config, factory.clone()).expect("worker");
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = {
        let worker = worker.clone();
        tokio::spawn(async move { worker.run(shutdown_rx).await })
    };
    server
        .await_request_count("GET", "*/events/stream", 2)
        .await;
    let mut claims: Vec<(String, u64)> = factory
        .claims
        .lock()
        .expect("claims")
        .iter()
        .map(|claim| {
            assert_eq!(claim.worker_id, "worker-conc");
            (claim.work_id.clone(), claim.claim_generation)
        })
        .collect();
    claims.sort();
    assert_eq!(claims.len(), 2);
    assert_ne!(claims[0].1, claims[1].1);
    assert!(claims.iter().any(|(work_id, _)| work_id == "work_1"));
    assert!(claims.iter().any(|(work_id, _)| work_id == "work_2"));
    assert_eq!(created.load(Ordering::SeqCst), 2);
    shutdown_tx.send(true).expect("shutdown");
    let result = tokio::time::timeout(WAIT_TIMEOUT, task)
        .await
        .expect("worker stop")
        .expect("join");
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(factory.cleanup_calls.load(Ordering::SeqCst), 2);
    assert_eq!(factory.container_cleanup_calls.load(Ordering::SeqCst), 2);
    assert!(cleaned.load(Ordering::SeqCst));
    assert_eq!(factory.shutdowns.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn configured_lifecycle_policy_is_applied_to_container_factory() {
    let mut config = lifecycle_config("https://api.example.test", "policy");
    config.deployment_profile = DeploymentProfile::Production;
    config.sandbox_provider = crate::config::SandboxProvider::Container;
    config.sandbox_container_image = Some("alpine:3.20".to_owned());
    config.sandbox_container_session_max_containers = 3;
    config.sandbox_container_session_idle_timeout_seconds = 45;
    config.sandbox_container_session_cleanup_timeout_seconds = 7;
    config.validate().expect("valid lifecycle config");
    let policy = config.session_lifecycle_policy();
    assert_eq!(policy.max_containers_per_worker, 3);
    assert_eq!(policy.idle_timeout, Duration::from_secs(45));
    assert_eq!(policy.cleanup_timeout, Duration::from_secs(7));
    SessionLifecyclePolicy::default()
        .validate()
        .expect("defaults");
    let worker = Worker::new(config).expect("worker");
    assert!(format!("{worker:?}").contains("<dyn SandboxFactory>"));
}
