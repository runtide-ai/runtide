// SPDX-License-Identifier: Apache-2.0

//! Attachment lifecycle/control tests: cleanup retention, admission cancellation, canonical
//! backpressure priority, lease-loss fencing, and fatal result stopping.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use serde_json::json;
use tokio::sync::Notify;

use crate::client::tests::mock_server::{Reply, route};
use crate::sandbox::Sandbox;

use super::super::attachment::{AttachmentState, MAX_CLEANUP_ATTEMPTS, SessionEnd};
use super::harness::{
    SESSION_ID, SESSION_TOKEN, WORK_ID, empty_session, frame, terminated, tool_use, work_item,
};
use super::runtime::{
    await_outcome, claim, claim_routes, fixture, session_routes, wait_snapshot, wait_until, work,
};

#[tokio::test]
async fn cleanup_failure_retains_capacity_and_retries_with_backoff() {
    let mut routes = claim_routes();
    routes.extend(session_routes(
        SESSION_ID,
        empty_session(),
        Reply::Stream(vec![terminated(1)]),
    ));
    let runtime = fixture(routes, 1, Some(2), |_| {}).await;
    runtime.factory.fail_cleanup_times(1);
    let (_id, done) = claim(&runtime.manager, work_item()).await;
    let failed = wait_snapshot(&runtime.manager, |snapshot| snapshot.cleanup_failed == 1).await;
    assert_eq!(failed.attachments, 1);
    assert_eq!(failed.initial_admission_waiting, 0);
    assert_eq!(failed.executing_units, 0);
    let claim_info = runtime.factory.claims.lock().expect("claims")[0].clone();
    let sandbox = runtime.factory.sandboxes()[0].clone();
    runtime
        .manager
        .handle_reaper_reports(vec![crate::sandbox::ReapedSandbox {
            work_id: WORK_ID.to_owned(),
            claim_generation: claim_info.claim_generation,
            session_id: SESSION_ID.to_owned(),
            instance_identity: sandbox.instance_identity().expect("identity"),
        }])
        .await;
    assert_eq!(
        runtime.metrics.reaper_ignored(),
        1,
        "cleanup-failed report ignored"
    );
    assert_eq!(
        await_outcome(done).await.expect("terminated"),
        SessionEnd::Terminated
    );
    assert_eq!(runtime.metrics.cleanup_failures(), 1);
    assert_eq!(runtime.factory.cleanup_calls.load(Ordering::SeqCst), 1);
    let snapshot = runtime.manager.snapshot();
    assert_eq!(snapshot.attachments, 0);
    assert_eq!(snapshot.cleanup_failed, 0);
}

#[tokio::test]
async fn permanent_cleanup_failure_abandons_at_attempt_cap_and_reopens_poll_gate() {
    let mut routes = claim_routes();
    routes.extend(session_routes(
        SESSION_ID,
        empty_session(),
        Reply::Stream(vec![terminated(1)]),
    ));
    let runtime = fixture(routes, 1, Some(1), |_| {}).await;
    runtime.factory.fail_cleanup_times(usize::MAX);
    let (_id, done) = claim(&runtime.manager, work_item()).await;
    let failed = wait_snapshot(&runtime.manager, |snapshot| snapshot.cleanup_failed == 1).await;
    assert_eq!(failed.attachments, 1);
    assert!(
        runtime.manager.try_begin_poll().is_none(),
        "cleanup-failed attachment still holds the only capacity slot"
    );
    let outcome = tokio::time::timeout(Duration::from_secs(30), done)
        .await
        .expect("attachment outcome timeout")
        .expect("attachment outcome channel");
    assert_eq!(outcome.end, SessionEnd::Terminated);
    assert!(outcome.error.is_none());
    let attempts = MAX_CLEANUP_ATTEMPTS as usize;
    assert_eq!(
        runtime
            .factory
            .container_cleanup_calls
            .load(Ordering::SeqCst),
        attempts
    );
    assert_eq!(runtime.factory.cleanup_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        runtime.metrics.cleanup_failures(),
        u64::from(MAX_CLEANUP_ATTEMPTS)
    );
    assert_eq!(runtime.metrics.attachments(), 0);
    assert_eq!(runtime.metrics.cleanup_failed_attachments(), 0);
    assert_eq!(runtime.metrics.stopping_attachments(), 0);
    assert_eq!(
        runtime.server.count("POST", "*/work/work_1/stop"),
        1,
        "the accepted work stop is confirmed once across cleanup attempts"
    );
    let snapshot = runtime.manager.snapshot();
    assert_eq!(snapshot.attachments, 0);
    assert_eq!(snapshot.cleanup_failed, 0);
    assert!(snapshot.entries.is_empty());
    runtime
        .manager
        .check_invariants()
        .expect("capacity invariants");
    let reservation = runtime
        .manager
        .try_begin_poll()
        .expect("poll gate reopened after cleanup abandonment");
    drop(reservation);
}

#[tokio::test]
async fn queued_initial_admission_cancel_clears_waiter_and_reopens_poll_gate() {
    let gate = Arc::new(Notify::new());
    let mut routes = vec![route(
        "POST",
        "/v1/environments/env_1/work/work_2/heartbeat",
        vec![
            Reply::json(
                200,
                json!({"state": "active", "ttl_seconds": 30, "lease_extended": true}),
            ),
            Reply::json(
                200,
                json!({"state": "stopping", "ttl_seconds": 30, "lease_extended": true}),
            ),
        ],
    )];
    routes.extend(claim_routes());
    routes.extend(session_routes(
        "session_1",
        empty_session(),
        Reply::GatedKeepOpen(
            Arc::clone(&gate),
            vec![tool_use(1, "sevt_block", "echo block")],
        ),
    ));
    routes.extend(session_routes(
        "session_2",
        json!({"id": "session_2", "resources": []}),
        Reply::KeepOpen(Vec::new()),
    ));
    let runtime = fixture(routes, 1, Some(3), |_| {}).await;
    let (_id_one, done_one) = claim(&runtime.manager, work("work_1", "session_1", "token_1")).await;
    wait_snapshot(&runtime.manager, |snapshot| snapshot.parked == 1).await;
    let execution_gate = runtime.factory.block_execution(0);
    gate.notify_one();
    wait_snapshot(&runtime.manager, |snapshot| snapshot.executing_units == 1).await;
    let (_id_two, done_two) = claim(&runtime.manager, work("work_2", "session_2", "token_2")).await;
    wait_snapshot(&runtime.manager, |snapshot| {
        snapshot.initial_admission_waiting == 1 && snapshot.executing_units == 1
    })
    .await;
    assert_eq!(runtime.factory.created.load(Ordering::SeqCst), 1);
    wait_snapshot(&runtime.manager, |snapshot| {
        snapshot.initial_admission_waiting == 0 && snapshot.attachments == 1
    })
    .await;
    assert!(
        runtime.manager.try_begin_poll().is_some(),
        "canceling the queued admission must reopen the poll gate"
    );
    assert!(matches!(
        await_outcome(done_two).await,
        Ok(SessionEnd::Stopped)
    ));
    assert_eq!(runtime.factory.created.load(Ordering::SeqCst), 1);
    execution_gate.add_permits(1);
    wait_snapshot(&runtime.manager, |snapshot| snapshot.parked == 1).await;
    runtime.manager.shutdown(Duration::from_secs(2)).await;
    assert!(await_outcome(done_one).await.is_ok());
}

#[tokio::test]
async fn admission_hydration_cancel_enters_cleanup_failed_and_recovers() {
    let mut routes = vec![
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
                    json!({"state": "stopping", "ttl_seconds": 30, "lease_extended": true}),
                ),
            ],
        ),
        route("GET", "/v1/sessions/session_1", vec![Reply::Hang]),
    ];
    routes.extend(claim_routes());
    let runtime = fixture(routes, 1, Some(2), |_| {}).await;
    runtime.factory.fail_cleanup_times(1);
    let (_id, done) = claim(&runtime.manager, work_item()).await;
    runtime
        .server
        .await_request_count("GET", "/v1/sessions/session_1", 1)
        .await;
    wait_snapshot(&runtime.manager, |snapshot| snapshot.executing_units == 1).await;
    assert_eq!(runtime.factory.created.load(Ordering::SeqCst), 1);
    let failed = wait_snapshot(&runtime.manager, |snapshot| snapshot.cleanup_failed == 1).await;
    assert_eq!(failed.attachments, 1);
    assert_eq!(failed.initial_admission_waiting, 0);
    assert_eq!(failed.executing_units, 0);
    assert_eq!(
        runtime
            .server
            .count("GET", "/v1/sessions/session_1/events/stream"),
        0
    );
    assert!(matches!(await_outcome(done).await, Ok(SessionEnd::Stopped)));
    assert_eq!(runtime.metrics.cleanup_failures(), 1);
    assert_eq!(runtime.metrics.attachments(), 0);
}

#[tokio::test]
async fn canonical_backpressure_preserves_execution_finished_and_stop() {
    let stream_gate = Arc::new(Notify::new());
    let mut frames = vec![tool_use(1, "sevt_flood", "echo flood")];
    for seq in 2..=120 {
        frames.push(frame(
            seq,
            "session.status_running",
            &json!({"type": "session.status_running"}),
        ));
    }
    let mut routes = claim_routes();
    routes.extend(session_routes(
        SESSION_ID,
        empty_session(),
        Reply::GatedKeepOpen(Arc::clone(&stream_gate), frames),
    ));
    let runtime = fixture(routes, 1, Some(2), |_| {}).await;
    let (_id, done) = claim(&runtime.manager, work_item()).await;
    wait_snapshot(&runtime.manager, |snapshot| snapshot.parked == 1).await;
    let execution_gate = runtime.factory.block_execution(0);
    stream_gate.notify_one();
    wait_snapshot(&runtime.manager, |snapshot| snapshot.executing_units == 1).await;
    wait_until(|| runtime.metrics.canonical_backpressure_events() >= 1).await;
    execution_gate.add_permits(1);
    wait_snapshot(&runtime.manager, |snapshot| {
        snapshot.parked == 1 && snapshot.executing_units == 0
    })
    .await;
    assert_eq!(
        runtime
            .server
            .count("POST", "/v1/sessions/session_1/events"),
        1
    );
    runtime.manager.shutdown(Duration::from_secs(2)).await;
    assert!(matches!(await_outcome(done).await, Ok(SessionEnd::Stopped)));
    assert_eq!(runtime.metrics.permits_in_use(), 0);
    assert_eq!(runtime.metrics.attachments(), 0);
}

#[tokio::test]
async fn canonical_backpressure_stop_cancels_active_unit_promptly() {
    let stream_gate = Arc::new(Notify::new());
    let mut frames = vec![tool_use(1, "sevt_stop", "echo stop")];
    for seq in 2..=120 {
        frames.push(tool_use(seq, &format!("sevt_extra_{seq}"), "echo extra"));
    }
    let mut routes = claim_routes();
    routes.extend(session_routes(
        SESSION_ID,
        empty_session(),
        Reply::GatedKeepOpen(Arc::clone(&stream_gate), frames),
    ));
    let runtime = fixture(routes, 1, Some(2), |_| {}).await;
    let (_id, done) = claim(&runtime.manager, work_item()).await;
    wait_snapshot(&runtime.manager, |snapshot| snapshot.parked == 1).await;
    let execution_gate = runtime.factory.block_execution(0);
    stream_gate.notify_one();
    wait_snapshot(&runtime.manager, |snapshot| snapshot.executing_units == 1).await;
    wait_until(|| runtime.metrics.canonical_backpressure_events() >= 1).await;
    runtime.manager.shutdown(Duration::from_secs(2)).await;
    assert!(matches!(await_outcome(done).await, Ok(SessionEnd::Stopped)));
    assert_eq!(runtime.factory.cleanup_calls.load(Ordering::SeqCst), 1);
    assert_eq!(runtime.metrics.permits_in_use(), 0);
    assert_eq!(runtime.metrics.attachments(), 0);
    let _ = execution_gate;
}

#[tokio::test]
async fn attachment_state_transitions_are_visible() {
    let mut routes = claim_routes();
    routes.extend(session_routes(
        SESSION_ID,
        empty_session(),
        Reply::KeepOpen(Vec::new()),
    ));
    let runtime = fixture(routes, 1, Some(2), |_| {}).await;
    let (id, done) = claim(&runtime.manager, work_item()).await;
    let snapshot = wait_snapshot(&runtime.manager, |snapshot| snapshot.parked == 1).await;
    assert_eq!(snapshot.entries[0].id, id);
    assert_eq!(snapshot.entries[0].state, AttachmentState::Parked);
    assert_eq!(snapshot.entries[0].work_id, WORK_ID);
    assert_eq!(snapshot.entries[0].state, AttachmentState::Parked);
    assert_eq!(SESSION_TOKEN, "st_claim_token");
    runtime.manager.shutdown(Duration::from_secs(2)).await;
    assert!(await_outcome(done).await.is_ok());
}

#[tokio::test]
async fn lease_loss_while_waiting_for_permit_prevents_execution_and_stale_result() {
    let gate_one = Arc::new(Notify::new());
    let gate_two = Arc::new(Notify::new());
    let mut routes = vec![route(
        "POST",
        "/v1/environments/env_1/work/work_2/heartbeat",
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
    )];
    routes.extend(claim_routes());
    routes.extend(session_routes(
        "session_1",
        empty_session(),
        Reply::GatedKeepOpen(
            Arc::clone(&gate_one),
            vec![tool_use(1, "sevt_hold", "echo hold")],
        ),
    ));
    routes.extend(session_routes(
        "session_2",
        json!({"id": "session_2", "resources": []}),
        Reply::GatedKeepOpen(
            Arc::clone(&gate_two),
            vec![tool_use(1, "sevt_queued", "echo queued")],
        ),
    ));
    let runtime = fixture(routes, 1, Some(3), |_| {}).await;
    let (_id_one, done_one) = claim(&runtime.manager, work("work_1", "session_1", "token_1")).await;
    wait_snapshot(&runtime.manager, |snapshot| snapshot.parked == 1).await;
    let (_id_two, done_two) = claim(&runtime.manager, work("work_2", "session_2", "token_2")).await;
    wait_snapshot(&runtime.manager, |snapshot| snapshot.parked == 2).await;
    let execution_gate = runtime.factory.block_execution(0);
    gate_one.notify_one();
    wait_snapshot(&runtime.manager, |snapshot| {
        snapshot.executing_units == 1
            && snapshot
                .entries
                .iter()
                .any(|entry| entry.work_id == "work_1" && entry.instance_identity.is_some())
    })
    .await;
    let sandbox_one = runtime.factory.sandboxes()[0].clone();
    wait_until(|| sandbox_one.executed().len() == 1).await;
    gate_two.notify_one();
    wait_snapshot(&runtime.manager, |snapshot| {
        snapshot.executing_units == 1 && snapshot.waiting_permit == 1
    })
    .await;
    assert!(matches!(
        await_outcome(done_two).await,
        Ok(SessionEnd::Stopped)
    ));
    let sandbox_two = runtime.factory.sandboxes()[1].clone();
    assert!(
        sandbox_two.executed().is_empty(),
        "queued work must not mutate sandbox"
    );
    assert_eq!(
        runtime
            .server
            .count("POST", "/v1/sessions/session_2/events"),
        0,
        "lease loss must not publish a stale result"
    );
    let stop = runtime.server.matching("POST", "*/work/work_2/stop");
    assert_eq!(stop.len(), 1);
    assert_eq!(stop[0].json()["force"], true);
    assert_eq!(runtime.metrics.lease_losses(), 1);
    let snapshot = runtime.manager.snapshot();
    assert_eq!(snapshot.waiting_permit, 0);
    assert_eq!(snapshot.attachments, 1);
    assert_eq!(snapshot.executing_units, 1);
    execution_gate.add_permits(1);
    wait_snapshot(&runtime.manager, |snapshot| {
        snapshot.parked == 1 && snapshot.executing_units == 0
    })
    .await;
    runtime.manager.shutdown(Duration::from_secs(2)).await;
    assert!(await_outcome(done_one).await.is_ok());
    assert_eq!(runtime.factory.cleanup_calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn permanently_rejected_tool_result_stops_work_and_force_stops() {
    let stream_gate = Arc::new(Notify::new());
    let mut routes = vec![route(
        "POST",
        "/v1/sessions/session_1/events",
        vec![Reply::envelope(
            409,
            "invalid_request_error",
            "already exists",
        )],
    )];
    routes.extend(claim_routes());
    routes.extend(session_routes(
        SESSION_ID,
        empty_session(),
        Reply::GatedKeepOpen(
            Arc::clone(&stream_gate),
            vec![tool_use(1, "sevt_rejected", "echo rejected")],
        ),
    ));
    let runtime = fixture(routes, 1, Some(2), |_| {}).await;
    let (_id, done) = claim(&runtime.manager, work_item()).await;
    wait_snapshot(&runtime.manager, |snapshot| snapshot.parked == 1).await;
    stream_gate.notify_one();
    let end = await_outcome(done)
        .await
        .expect("fatal end is not an attachment error");
    assert_eq!(end, SessionEnd::Fatal);
    assert_eq!(
        runtime
            .server
            .count("POST", "/v1/sessions/session_1/events"),
        1
    );
    assert_eq!(runtime.server.count("POST", "*/work/work_1/stop"), 1);
    assert_eq!(
        runtime.server.matching("POST", "*/work/work_1/stop")[0].json()["force"],
        true
    );
    assert_eq!(runtime.factory.cleanup_calls.load(Ordering::SeqCst), 1);
    assert_eq!(runtime.factory.sandboxes()[0].executed().len(), 1);
    assert_eq!(runtime.metrics.attachments(), 0);
    assert_eq!(runtime.metrics.permits_in_use(), 0);
}

#[tokio::test]
async fn work_stop_failure_retries_with_backoff_while_heartbeat_continues() {
    let mut routes = vec![route(
        "POST",
        "*/work/work_1/stop",
        vec![
            Reply::envelope(503, "overloaded_error", "stop unavailable"),
            Reply::envelope(503, "overloaded_error", "stop unavailable"),
            Reply::json(200, json!({"state": "stopped"})),
        ],
    )];
    routes.extend(claim_routes());
    routes.extend(session_routes(
        SESSION_ID,
        empty_session(),
        Reply::Stream(vec![terminated(1)]),
    ));
    let runtime = fixture(routes, 1, Some(2), |_| {}).await;
    let (_id, done) = claim(&runtime.manager, work_item()).await;
    runtime
        .server
        .await_request_count("POST", "*/work/work_1/stop", 2)
        .await;
    let failed = wait_snapshot(&runtime.manager, |snapshot| snapshot.cleanup_failed == 1).await;
    assert_eq!(failed.attachments, 1);
    assert_eq!(failed.executing_units, 0);
    runtime
        .server
        .await_request_count("POST", "*/work/work_1/heartbeat", 2)
        .await;
    assert_eq!(
        await_outcome(done).await.expect("terminated"),
        SessionEnd::Terminated
    );
    let stops = runtime.server.matching("POST", "*/work/work_1/stop");
    assert_eq!(stops.len(), 3);
    assert!(stops.iter().all(|request| request.json()["force"] == true));
    assert_eq!(runtime.metrics.cleanup_failures(), 2);
    assert_eq!(runtime.metrics.lease_losses(), 0);
    assert_eq!(runtime.metrics.attachments(), 0);
    assert_eq!(runtime.metrics.cleanup_failed_attachments(), 0);
    assert_eq!(runtime.factory.cleanup_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn lease_loss_during_cleanup_does_not_retry_failed_stop() {
    let mut routes = vec![
        route(
            "POST",
            "*/work/work_1/stop",
            vec![Reply::envelope(503, "overloaded_error", "stop unavailable")],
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
    ];
    routes.extend(claim_routes());
    routes.extend(session_routes(
        SESSION_ID,
        empty_session(),
        Reply::KeepOpen(Vec::new()),
    ));
    let runtime = fixture(routes, 1, Some(2), |_| {}).await;
    let (_id, done) = claim(&runtime.manager, work_item()).await;
    assert!(matches!(await_outcome(done).await, Ok(SessionEnd::Stopped)));
    assert_eq!(runtime.server.count("POST", "*/work/work_1/stop"), 1);
    assert_eq!(runtime.metrics.cleanup_failures(), 0);
    assert_eq!(runtime.metrics.lease_losses(), 1);
    assert_eq!(runtime.metrics.attachments(), 0);
}
