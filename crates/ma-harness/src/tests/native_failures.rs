// SPDX-License-Identifier: Apache-2.0

//! `native@1` step failure mapping over the in-memory host: the per-attempt timeout and a
//! truncated stream mapped onto retryable provider failures, and the
//! [`DriverError::LeaseLost`] stage reported for each point where the run lease can go
//! away. Reuses the step doubles in [`super::native_retry`].

use std::sync::Arc;
use std::time::Duration;

use super::compaction::user_event;
use super::native_retry::{
    HookedHost, Scripted, ScriptedRoute, completed, count_event, drive, failed, only,
    retryable_failure, step_input, types,
};
use crate::driver::{DriverError, DriverStepInput};

#[tokio::test]
async fn lease_loss_during_retry_backoff_aborts_the_step() {
    let route = ScriptedRoute::new(vec![Scripted::Fail(retryable_failure(
        "upstream unavailable",
        Duration::from_secs(2),
    ))]);
    let host = HookedHost::new(Arc::clone(&route))
        .lose_lease_on_retry()
        .with_lease_interval(Duration::from_millis(1));
    let input = DriverStepInput {
        max_attempts: 3,
        ..step_input(vec![user_event(1, "u1", "hello")])
    };

    let error = drive(&host, &input).await.expect_err("lease loss aborts");
    assert!(
        matches!(
            error,
            DriverError::LeaseLost {
                stage: "while waiting to retry model"
            }
        ),
        "{error:?}"
    );
    assert_eq!(route.calls(), 1);
    let events = host.events();
    assert_eq!(count_event(&events, "session.status_rescheduled"), 1);
    assert_eq!(count_event(&events, "span.model_request_start"), 1);
}

#[tokio::test]
async fn step_timeout_maps_to_a_retryable_model_request_failure() {
    let route = ScriptedRoute::new(vec![Scripted::Hang]);
    let host = HookedHost::new(Arc::clone(&route));
    let input = DriverStepInput {
        step_timeout: Duration::from_millis(20),
        ..step_input(vec![user_event(1, "u1", "hello")])
    };

    let failure = failed(drive(&host, &input).await.expect("step"));
    assert_eq!(failure.failure.message, "model request timed out");
    assert!(failure.failure.retryable);
    assert!(!failure.failure.context_overflow);
    assert_eq!(failure.failure.error_type, "model_request_failed_error");
    assert!(
        failure.exhausted,
        "a timed-out single-attempt step reports exhaustion"
    );
    assert!(
        failure.attempt.is_some(),
        "the attempt was open when it timed out"
    );

    let events = host.events();
    assert_eq!(
        types(&events),
        vec!["session.status_running", "span.model_request_start"],
        "a timeout inside the budget window leaves no retry record"
    );
}

#[tokio::test]
async fn stream_without_terminal_finish_is_retried() {
    let route = ScriptedRoute::new(vec![
        Scripted::Truncated("half an answer"),
        Scripted::Text("complete answer"),
    ]);
    let host = HookedHost::new(Arc::clone(&route));
    let input = DriverStepInput {
        max_attempts: 2,
        ..step_input(vec![user_event(1, "u1", "hello")])
    };

    let step = completed(drive(&host, &input).await.expect("step"));
    assert_eq!(step.output.texts, vec!["complete answer".to_owned()]);
    assert_eq!(route.calls(), 2);

    let events = host.events();
    let error = only(&events, "session.error").data.clone();
    assert_eq!(
        error["error"]["message"],
        "stream ended without terminal finish event"
    );
    assert_eq!(error["error"]["type"], "model_request_failed_error");
    assert_eq!(error["error"]["retry_status"]["type"], "retrying");
    assert_eq!(count_event(&events, "session.status_rescheduled"), 1);
    let attempts = host.attempts();
    let start = only(&events, "span.model_request_start");
    assert!(
        attempts[&start.id].message.is_none(),
        "the truncated attempt must not be replayable"
    );
}

#[tokio::test]
async fn lease_loss_while_connecting_reports_the_connect_stage() {
    let route = ScriptedRoute::new(vec![Scripted::Hang]);
    let host = HookedHost::new(Arc::clone(&route))
        .lose_lease()
        .with_lease_interval(Duration::from_millis(1));
    let input = step_input(vec![user_event(1, "u1", "hello")]);

    let error = drive(&host, &input).await.expect_err("lease loss aborts");
    assert!(
        matches!(
            error,
            DriverError::LeaseLost {
                stage: "while connecting to provider"
            }
        ),
        "{error:?}"
    );
    assert_eq!(
        types(&host.events()),
        vec!["session.status_running", "span.model_request_start"],
        "the attempt span is already open and stays open for the control plane to close"
    );
}

#[tokio::test]
async fn lease_loss_while_streaming_reports_the_stream_stage() {
    let route = ScriptedRoute::new(vec![Scripted::Stall("partial")]);
    let host = HookedHost::new(Arc::clone(&route))
        .lose_lease_after_preview()
        .with_lease_interval(Duration::from_millis(1));
    let input = step_input(vec![user_event(1, "u1", "hello")]);

    let error = drive(&host, &input).await.expect_err("lease loss aborts");
    assert!(
        matches!(
            error,
            DriverError::LeaseLost {
                stage: "while streaming"
            }
        ),
        "{error:?}"
    );
    let events = host.events();
    assert_eq!(
        types(&events),
        vec!["session.status_running", "span.model_request_start"],
        "the abandoned attempt is left for the control plane to close"
    );
}

#[tokio::test]
async fn retry_delay_beyond_the_step_deadline_is_exhausted_without_waiting() {
    let route = ScriptedRoute::new(vec![Scripted::Fail(retryable_failure(
        "upstream unavailable",
        Duration::from_secs(30),
    ))]);
    let host = HookedHost::new(Arc::clone(&route));
    let input = DriverStepInput {
        max_attempts: 3,
        step_timeout: Duration::from_millis(10),
        ..step_input(vec![user_event(1, "u1", "hello")])
    };

    let failure = failed(drive(&host, &input).await.expect("step"));
    assert!(failure.exhausted, "no budget remains for the retry wait");
    assert!(failure.failure.retryable);
    assert!(failure.attempt.is_some());
    assert_eq!(route.calls(), 1, "no second attempt is started");
    let events = host.events();
    assert_eq!(
        types(&events),
        vec!["session.status_running", "span.model_request_start"],
        "an exhausted retry wait leaves no rescheduling record"
    );
    assert_eq!(count_event(&events, "session.error"), 0);
    assert_eq!(count_event(&events, "session.status_rescheduled"), 0);
}

#[tokio::test]
async fn overflowing_step_budget_falls_back_to_immediate_timeout_without_panicking() {
    let route = ScriptedRoute::new(vec![Scripted::Hang]);
    let host = HookedHost::new(Arc::clone(&route));
    let input = DriverStepInput {
        max_attempts: 1,
        step_timeout: Duration::MAX,
        ..step_input(vec![user_event(1, "u1", "hello")])
    };

    let failure = failed(drive(&host, &input).await.expect("step"));
    assert_eq!(failure.failure.message, "model request timed out");
    assert!(failure.exhausted);
}
