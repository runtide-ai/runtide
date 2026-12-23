// SPDX-License-Identifier: Apache-2.0

//! Attachment runtime invariants: polling capacity, permit scheduling, parking, cleanup, and
//! control-inbox priority. All tests use deterministic channels/notifications, never sleeps.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::{Notify, oneshot, watch};

use crate::client::tests::mock_server::{MockServer, Reply, Route, WAIT_TIMEOUT, route};
use crate::client::{WorkItem, WorkerClient, WorkerError};
use crate::config::{DeploymentProfile, WorkerConfig};

use super::super::WorkerRuntimeMetrics;
use super::super::attachment::manager::ManagerSnapshot;
use super::super::attachment::{AttachmentId, AttachmentManager, AttachmentOutcome, SessionEnd};
use super::fakes::{FakeSandboxFactory, fake_factory, production_capabilities};
use super::harness::{
    ENVIRONMENT_KEY, SESSION_ID, dev_worker_at, empty_session, frame, temp_work_root, tool_use,
    work_item,
};

pub(super) struct RuntimeFixture {
    pub(super) server: MockServer,
    pub(super) manager: AttachmentManager,
    pub(super) factory: Arc<FakeSandboxFactory>,
    pub(super) metrics: Arc<WorkerRuntimeMetrics>,
}

pub(super) async fn fixture(
    routes: Vec<Route>,
    concurrency: usize,
    max_attachments: Option<usize>,
    configure: impl FnOnce(&mut WorkerConfig),
) -> RuntimeFixture {
    let server = MockServer::start(routes).await;
    let mut config = WorkerConfig::new(&server.base_url, "env_1", ENVIRONMENT_KEY);
    config.deployment_profile = DeploymentProfile::Development;
    config.work_root = temp_work_root("attachment-runtime");
    config.worker_id = "worker-runtime".to_owned();
    config.concurrency = concurrency;
    config.max_attachments = max_attachments;
    config.heartbeat_interval_seconds = 1;
    config.poll_block_ms = 0;
    configure(&mut config);
    let max = config
        .effective_max_attachments()
        .expect("attachment limit");
    let (factory, _created, _cleaned) = fake_factory(production_capabilities());
    let client = WorkerClient::new(&server.base_url).expect("client");
    let metrics = Arc::new(WorkerRuntimeMetrics::default());
    let manager = AttachmentManager::new(
        config.clone(),
        client,
        factory.clone(),
        Arc::new(AtomicU64::new(0)),
        Arc::clone(&metrics),
        max,
    );
    RuntimeFixture {
        server,
        manager,
        factory,
        metrics,
    }
}

pub(super) fn work(work_id: &str, session_id: &str, token: &str) -> WorkItem {
    WorkItem {
        id: work_id.to_owned(),
        session_id: session_id.to_owned(),
        session_token: token.into(),
        claim_generation: None,
    }
}

pub(super) fn claim_routes() -> Vec<Route> {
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
    ]
}

pub(super) fn session_routes(session_id: &str, session: Value, stream: Reply) -> Vec<Route> {
    vec![
        route(
            "GET",
            format!("/v1/sessions/{session_id}"),
            vec![Reply::json(200, session)],
        ),
        route(
            "GET",
            format!("/v1/sessions/{session_id}/events"),
            vec![Reply::json(200, json!({"data": []}))],
        ),
        route(
            "POST",
            format!("/v1/sessions/{session_id}/events"),
            vec![Reply::json(200, json!({"data": []}))],
        ),
        route(
            "GET",
            format!("/v1/sessions/{session_id}/events/stream"),
            vec![stream],
        ),
    ]
}

pub(super) async fn claim(
    manager: &AttachmentManager,
    work: WorkItem,
) -> (AttachmentId, oneshot::Receiver<AttachmentOutcome>) {
    let reservation = manager.try_begin_poll().expect("poll capacity");
    manager.accept_claim(reservation, work).expect("claim bind")
}

pub(super) async fn wait_snapshot<F>(
    manager: &AttachmentManager,
    mut predicate: F,
) -> ManagerSnapshot
where
    F: FnMut(&ManagerSnapshot) -> bool,
{
    let deadline = tokio::time::Instant::now() + WAIT_TIMEOUT;
    loop {
        let mut signal = manager.state_signal();
        let snapshot = manager.snapshot();
        if predicate(&snapshot) {
            manager.check_invariants().expect("capacity invariants");
            return snapshot;
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(
            !remaining.is_zero(),
            "timed out waiting for snapshot state; last={snapshot:?}"
        );
        tokio::time::timeout(remaining, signal.changed())
            .await
            .expect("snapshot state change")
            .expect("state watch open");
    }
}

pub(super) async fn wait_until<F>(mut predicate: F)
where
    F: FnMut() -> bool,
{
    let deadline = tokio::time::Instant::now() + WAIT_TIMEOUT;
    while !predicate() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "condition did not become true"
        );
        tokio::task::yield_now().await;
    }
}

pub(super) async fn await_outcome(
    mut done: oneshot::Receiver<AttachmentOutcome>,
) -> Result<SessionEnd, WorkerError> {
    let outcome = tokio::time::timeout(WAIT_TIMEOUT, &mut done)
        .await
        .expect("attachment outcome timeout")
        .expect("attachment outcome channel");
    match outcome.error {
        Some(error) => Err(error),
        None => Ok(outcome.end),
    }
}

#[tokio::test]
async fn poll_reservation_raii_and_worker_poll_release() {
    let routes = vec![route(
        "GET",
        "/v1/environments/env_1/work/poll",
        vec![Reply::Hang],
    )];
    let timer = fixture(routes, 1, Some(2), |_| {}).await;
    let reservation = timer.manager.try_begin_poll().expect("reservation");
    let snapshot = timer.manager.snapshot();
    assert_eq!(snapshot.reservations, 1);
    assert!(snapshot.poll_in_flight);
    assert_eq!(timer.metrics.reservations(), 1);
    assert!(
        timer.manager.try_begin_poll().is_none(),
        "single in-flight poll"
    );
    drop(reservation);
    let snapshot = timer.manager.snapshot();
    assert_eq!(snapshot.reservations, 0);
    assert!(!snapshot.poll_in_flight);
    assert_eq!(timer.metrics.reservations(), 0);
    assert!(timer.manager.try_begin_poll().is_some(), "slot released");
    drop(timer);

    let server = MockServer::start(vec![route(
        "GET",
        "/v1/environments/env_1/work/poll",
        vec![Reply::Hang],
    )])
    .await;
    let worker = dev_worker_at(&server.base_url, |config| config.poll_block_ms = 0);
    let metrics = worker.metrics();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(async move { worker.run(shutdown_rx).await });
    server
        .await_request_count("GET", "/v1/environments/env_1/work/poll", 1)
        .await;
    assert_eq!(
        metrics.reservations(),
        1,
        "long-poll holds only a capacity slot"
    );
    assert_eq!(
        metrics.permits_in_use(),
        0,
        "poll never holds an execution permit"
    );
    shutdown_tx.send(true).expect("shutdown");
    let result = tokio::time::timeout(WAIT_TIMEOUT, task)
        .await
        .expect("worker stop")
        .expect("join");
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(metrics.reservations(), 0);
    assert_eq!(metrics.attachments(), 0);
}

#[tokio::test]
async fn concurrency_one_long_poll_overlaps_parked_tool_and_bounds_are_independent() {
    let stream_gate = Arc::new(Notify::new());
    let mut routes = claim_routes();
    routes.extend(session_routes(
        "session_1",
        empty_session(),
        Reply::GatedKeepOpen(
            Arc::clone(&stream_gate),
            vec![tool_use(1, "sevt_parked", "echo parked")],
        ),
    ));
    routes.extend(session_routes(
        "session_2",
        json!({"id": "session_2", "resources": []}),
        Reply::KeepOpen(Vec::new()),
    ));
    let runtime = fixture(routes, 1, Some(4), |_| {}).await;
    let (done_one, done_two) = {
        let (_id_one, done_one) =
            claim(&runtime.manager, work("work_1", "session_1", "token_1")).await;
        wait_snapshot(&runtime.manager, |snapshot| {
            snapshot.parked == 1 && snapshot.initial_admission_waiting == 0
        })
        .await;
        let poll = runtime.manager.try_begin_poll().expect("long-poll gate");
        let snapshot = runtime.manager.snapshot();
        assert_eq!(snapshot.reservations, 1);
        assert!(snapshot.poll_in_flight);
        assert_eq!(snapshot.initial_admission_waiting, 0);
        assert_eq!(snapshot.executing_units, 0);
        let execution_gate = runtime.factory.block_execution(0);
        stream_gate.notify_one();
        wait_snapshot(&runtime.manager, |snapshot| {
            snapshot.executing_units == 1 && snapshot.initial_admission_waiting == 0
        })
        .await;
        let snapshot = runtime.manager.snapshot();
        assert!(
            snapshot.poll_in_flight,
            "parked tool acquired permit during long-poll"
        );
        assert_eq!(snapshot.reservations, 1);

        let (_id_two, done_two) = runtime
            .manager
            .accept_claim(poll, work("work_2", "session_2", "token_2"))
            .expect("accepted claim binds reservation");
        let snapshot = runtime.manager.snapshot();
        assert_eq!(snapshot.reservations, 0);
        assert!(!snapshot.poll_in_flight);
        assert_eq!(snapshot.initial_admission_waiting, 1);
        assert_eq!(snapshot.executing_units, 1);
        assert!(snapshot.initial_admission_waiting + snapshot.executing_units > 1);
        runtime
            .manager
            .check_invariants()
            .expect("independent bounds");
        assert!(
            runtime.manager.try_begin_poll().is_none(),
            "no second poll starts while initial waiting is at concurrency"
        );
        execution_gate.add_permits(1);
        (done_one, done_two)
    };
    wait_snapshot(&runtime.manager, |snapshot| {
        snapshot.parked == 2
            && snapshot.initial_admission_waiting == 0
            && snapshot.executing_units == 0
            && snapshot.waiting_permit == 0
    })
    .await;
    assert_eq!(
        runtime
            .server
            .count("POST", "/v1/sessions/session_1/events"),
        1
    );
    assert_eq!(
        runtime
            .server
            .count("POST", "/v1/sessions/session_2/events"),
        0
    );
    runtime.manager.shutdown(Duration::from_secs(2)).await;
    assert!(matches!(
        await_outcome(done_one).await,
        Ok(SessionEnd::Stopped)
    ));
    assert!(matches!(
        await_outcome(done_two).await,
        Ok(SessionEnd::Stopped)
    ));
    assert_eq!(runtime.factory.cleanup_calls.load(Ordering::SeqCst), 2);
    assert_eq!(runtime.metrics.attachments(), 0);
    assert_eq!(runtime.metrics.permits_in_use(), 0);
}

#[tokio::test]
async fn multiple_parked_attachments_wait_for_permit_and_respect_attachment_cap() {
    let gate_one = Arc::new(Notify::new());
    let gate_two = Arc::new(Notify::new());
    let mut routes = claim_routes();
    routes.extend(session_routes(
        "session_1",
        empty_session(),
        Reply::GatedKeepOpen(
            Arc::clone(&gate_one),
            vec![tool_use(1, "sevt_one", "echo one")],
        ),
    ));
    routes.extend(session_routes(
        "session_2",
        json!({"id": "session_2", "resources": []}),
        Reply::GatedKeepOpen(
            Arc::clone(&gate_two),
            vec![tool_use(1, "sevt_two", "echo two")],
        ),
    ));
    let runtime = fixture(routes, 1, Some(2), |_| {}).await;
    let (_id_one, done_one) = claim(&runtime.manager, work("work_1", "session_1", "token_1")).await;
    wait_snapshot(&runtime.manager, |snapshot| snapshot.parked == 1).await;
    let (_id_two, done_two) = claim(&runtime.manager, work("work_2", "session_2", "token_2")).await;
    wait_snapshot(&runtime.manager, |snapshot| snapshot.parked == 2).await;
    let execution_gate = runtime.factory.block_execution(0);
    gate_one.notify_one();
    gate_two.notify_one();
    wait_snapshot(&runtime.manager, |snapshot| {
        snapshot.executing_units == 1 && snapshot.waiting_permit == 1
    })
    .await;
    assert!(
        runtime.manager.try_begin_poll().is_none(),
        "full attachment cap leaves new work queued"
    );
    let snapshot = runtime.manager.snapshot();
    assert_eq!(snapshot.attachments, 2);
    assert_eq!(snapshot.initial_admission_waiting, 0);
    execution_gate.add_permits(1);
    wait_snapshot(&runtime.manager, |snapshot| {
        snapshot.executing_units == 1 && snapshot.waiting_permit == 0
    })
    .await;
    execution_gate.add_permits(1);
    wait_snapshot(&runtime.manager, |snapshot| {
        snapshot.parked == 2 && snapshot.executing_units == 0 && snapshot.waiting_permit == 0
    })
    .await;
    assert_eq!(
        runtime
            .server
            .count("POST", "/v1/sessions/session_1/events"),
        1
    );
    assert_eq!(
        runtime
            .server
            .count("POST", "/v1/sessions/session_2/events"),
        1
    );
    runtime.manager.shutdown(Duration::from_secs(2)).await;
    assert!(await_outcome(done_one).await.is_ok());
    assert!(await_outcome(done_two).await.is_ok());
}

#[tokio::test]
async fn new_tool_calls_are_not_folded_and_tail_requeue_in_order() {
    let stream_gate = Arc::new(Notify::new());
    let mut routes = claim_routes();
    routes.extend(session_routes(
        SESSION_ID,
        empty_session(),
        Reply::GatedKeepOpen(
            Arc::clone(&stream_gate),
            vec![
                tool_use(1, "sevt_a", "echo a"),
                tool_use(2, "sevt_b", "echo b"),
                tool_use(3, "sevt_c", "echo c"),
            ],
        ),
    ));
    let runtime = fixture(routes, 1, Some(2), |_| {}).await;
    let (_id, done) = claim(&runtime.manager, work_item()).await;
    wait_snapshot(&runtime.manager, |snapshot| snapshot.parked == 1).await;
    let execution_gate = runtime.factory.block_execution(0);
    stream_gate.notify_one();
    wait_snapshot(&runtime.manager, |snapshot| snapshot.executing_units == 1).await;
    let sandbox = runtime.factory.sandboxes()[0].clone();
    wait_until(|| sandbox.executed().len() == 1).await;
    assert_eq!(sandbox.executed(), vec!["bash echo a"]);
    assert_eq!(
        runtime
            .server
            .count("POST", "/v1/sessions/session_1/events"),
        0
    );
    execution_gate.add_permits(1);
    wait_until(|| sandbox.executed().len() == 2).await;
    assert_eq!(sandbox.executed(), vec!["bash echo a", "bash echo b"]);
    assert_eq!(
        runtime
            .server
            .count("POST", "/v1/sessions/session_1/events"),
        1
    );
    execution_gate.add_permits(1);
    wait_until(|| sandbox.executed().len() == 3).await;
    assert_eq!(
        sandbox.executed(),
        vec!["bash echo a", "bash echo b", "bash echo c"]
    );
    execution_gate.add_permits(1);
    wait_snapshot(&runtime.manager, |snapshot| {
        snapshot.parked == 1 && snapshot.executing_units == 0 && snapshot.waiting_permit == 0
    })
    .await;
    let posted = runtime
        .server
        .matching("POST", "/v1/sessions/session_1/events");
    let ids: Vec<String> = posted
        .iter()
        .map(|request| {
            request.json()["events"][0]["tool_use_id"]
                .as_str()
                .unwrap_or_default()
                .to_owned()
        })
        .collect();
    assert_eq!(ids, vec!["sevt_a", "sevt_b", "sevt_c"]);
    runtime.manager.shutdown(Duration::from_secs(2)).await;
    assert!(await_outcome(done).await.is_ok());
}

#[tokio::test]
async fn permit_panic_releases_permit_and_cleans_up() {
    let stream_gate = Arc::new(Notify::new());
    let mut routes = claim_routes();
    routes.extend(session_routes(
        SESSION_ID,
        empty_session(),
        Reply::GatedKeepOpen(
            Arc::clone(&stream_gate),
            vec![tool_use(1, "sevt_panic", "echo panic")],
        ),
    ));
    let runtime = fixture(routes, 1, Some(2), |_| {}).await;
    runtime.factory.set_panic_on_execute(true);
    let (_id, done) = claim(&runtime.manager, work_item()).await;
    wait_snapshot(&runtime.manager, |snapshot| snapshot.parked == 1).await;
    stream_gate.notify_one();
    let error = await_outcome(done)
        .await
        .expect_err("panic is an attachment error");
    assert!(error.to_string().contains("panicked"), "{error}");
    let snapshot = runtime.manager.snapshot();
    assert_eq!(snapshot.attachments, 0);
    assert_eq!(snapshot.executing_units, 0);
    assert_eq!(runtime.metrics.permits_in_use(), 0);
    assert_eq!(runtime.factory.cleanup_calls.load(Ordering::SeqCst), 1);
    assert_eq!(runtime.server.count("POST", "*/work/work_1/stop"), 1);
}

#[tokio::test]
async fn shutdown_with_full_attachment_cap_stops_polling_and_cleans_up() {
    let poll_replies = vec![
        Reply::json(
            200,
            super::harness::work_payload("work_1", "session_1", "token_1"),
        ),
        Reply::json(
            200,
            super::harness::work_payload("work_2", "session_2", "token_2"),
        ),
        Reply::json(200, Value::Null),
    ];
    let mut routes = vec![route(
        "GET",
        "/v1/environments/env_1/work/poll",
        poll_replies,
    )];
    routes.extend(claim_routes());
    routes.extend(session_routes(
        "session_1",
        empty_session(),
        Reply::KeepOpen(Vec::new()),
    ));
    routes.extend(session_routes(
        "session_2",
        json!({"id": "session_2", "resources": []}),
        Reply::KeepOpen(Vec::new()),
    ));
    let server = MockServer::start(routes).await;
    let mut config = WorkerConfig::new(&server.base_url, "env_1", ENVIRONMENT_KEY);
    config.deployment_profile = DeploymentProfile::Development;
    config.work_root = temp_work_root("full-cap");
    config.worker_id = "worker-full-cap".to_owned();
    config.concurrency = 2;
    config.max_attachments = Some(2);
    config.poll_block_ms = 0;
    let (factory, _created, _cleaned) = fake_factory(production_capabilities());
    let worker =
        crate::worker::Worker::with_sandbox_factory(config, factory.clone()).expect("worker");
    let metrics = worker.metrics();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(async move { worker.run(shutdown_rx).await });
    server
        .await_request_count("GET", "*/events/stream", 2)
        .await;
    shutdown_tx.send(true).expect("shutdown");
    let result = tokio::time::timeout(WAIT_TIMEOUT, task)
        .await
        .expect("worker shutdown")
        .expect("join");
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(
        server.count("GET", "/v1/environments/env_1/work/poll"),
        2,
        "full attachment cap stops polling and leaves work queued"
    );
    assert_eq!(factory.cleanup_calls.load(Ordering::SeqCst), 2);
    assert_eq!(metrics.attachments(), 0);
    assert_eq!(metrics.reservations(), 0);
    assert_eq!(metrics.permits_in_use(), 0);
    assert_eq!(factory.shutdowns.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn provider_creation_failure_cleans_up_claim_and_releases_capacity() {
    let mut routes = claim_routes();
    routes.extend(session_routes(
        SESSION_ID,
        empty_session(),
        Reply::KeepOpen(Vec::new()),
    ));
    let runtime = fixture(routes, 1, Some(2), |_| {}).await;
    runtime.factory.fail_create_times(1);
    let (_id, done) = claim(&runtime.manager, work_item()).await;
    let error = await_outcome(done)
        .await
        .expect_err("provider quota failure");
    assert!(error.to_string().contains("quota"), "{error}");
    assert_eq!(runtime.factory.created.load(Ordering::SeqCst), 0);
    assert_eq!(runtime.metrics.admission_failures(), 1);
    assert_eq!(runtime.server.count("POST", "*/work/work_1/stop"), 1);
    let snapshot = runtime.manager.snapshot();
    assert_eq!(snapshot.attachments, 0);
    assert_eq!(snapshot.executing_units, 0);
    assert_eq!(runtime.metrics.permits_in_use(), 0);
}

#[tokio::test]
async fn preview_frames_are_dropped_without_blocking_canonical_tool_calls() {
    let stream_gate = Arc::new(Notify::new());
    let mut routes = claim_routes();
    routes.extend(session_routes(
        SESSION_ID,
        empty_session(),
        Reply::GatedKeepOpen(
            Arc::clone(&stream_gate),
            vec![
                frame(
                    1,
                    "event_start",
                    &json!({"type": "event_start", "event": {"type": "agent.tool_use"}}),
                ),
                frame(
                    2,
                    "event_delta",
                    &json!({"type": "event_delta", "delta": {"text": "ignored"}}),
                ),
                tool_use(3, "sevt_preview", "echo canonical"),
            ],
        ),
    ));
    let runtime = fixture(routes, 1, Some(2), |_| {}).await;
    let (_id, done) = claim(&runtime.manager, work_item()).await;
    wait_snapshot(&runtime.manager, |snapshot| snapshot.parked == 1).await;
    stream_gate.notify_one();
    runtime
        .server
        .await_request_count("POST", "/v1/sessions/session_1/events", 1)
        .await;
    wait_snapshot(&runtime.manager, |snapshot| {
        snapshot.parked == 1 && snapshot.executing_units == 0
    })
    .await;
    assert_eq!(
        runtime.factory.sandboxes()[0].executed(),
        vec!["bash echo canonical"]
    );
    runtime.manager.shutdown(Duration::from_secs(2)).await;
    let outcome = await_outcome(done).await;
    assert!(matches!(outcome, Ok(SessionEnd::Stopped)));
}
