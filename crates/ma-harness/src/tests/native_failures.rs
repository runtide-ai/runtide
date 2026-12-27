// SPDX-License-Identifier: Apache-2.0

//! `native@1` step failure mapping over the in-memory host: the per-attempt timeout and a
//! truncated stream mapped onto retryable provider failures, and the
//! [`DriverError::LeaseLost`] stage reported for each point where the run lease can go
//! away. Reuses the step doubles in [`super::native_retry`].

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::stream::{self, StreamExt};

use super::compaction::user_event;
use super::native_retry::{
    HookedHost, completed, count_event, drive, failed, only, retryable_failure, scripted_route,
    step_input, types,
};
use super::support::ScriptedReply;
use crate::driver::{DriverError, DriverStepInput, DriverStepOutcome};
use crate::model::{
    FinishDetails, FinishEvent, FinishReason, ModelEventStream, ModelStreamEvent, ModelUsage,
    StepFinishEvent, TextDeltaEvent, TextEndEvent, TextStartEvent,
};
use crate::provider::{ModelProviderRoute, ModelRequest, ProviderFailure};

#[tokio::test]
async fn lease_loss_during_retry_backoff_aborts_the_step() {
    let route = scripted_route(vec![ScriptedReply::Fail(retryable_failure(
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
                stage: "while waiting to retry model",
                ..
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
    let route = scripted_route(vec![ScriptedReply::Hang]);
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
    let route = scripted_route(vec![
        ScriptedReply::truncated("half an answer"),
        ScriptedReply::text("complete answer"),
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
    let route = scripted_route(vec![ScriptedReply::Hang]);
    let host = HookedHost::new(Arc::clone(&route))
        .lose_lease()
        .with_lease_interval(Duration::from_millis(1));
    let input = step_input(vec![user_event(1, "u1", "hello")]);

    let error = drive(&host, &input).await.expect_err("lease loss aborts");
    assert!(
        matches!(
            error,
            DriverError::LeaseLost {
                stage: "while connecting to provider",
                usage: None,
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
    let route = scripted_route(vec![ScriptedReply::stall("partial")]);
    let host = HookedHost::new(Arc::clone(&route))
        .lose_lease_after_preview()
        .with_lease_interval(Duration::from_millis(1));
    let input = step_input(vec![user_event(1, "u1", "hello")]);

    let error = drive(&host, &input).await.expect_err("lease loss aborts");
    assert!(
        matches!(
            error,
            DriverError::LeaseLost {
                stage: "while streaming",
                usage: None,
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
    let route = scripted_route(vec![ScriptedReply::Fail(retryable_failure(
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
    let route = scripted_route(vec![ScriptedReply::Hang]);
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

enum UsageReply {
    EndAfterUsage,
    ErrorAfterUsage,
    StallAfterUsage,
    Text(&'static str),
}

struct UsageRoute {
    replies: Mutex<VecDeque<UsageReply>>,
    calls: AtomicUsize,
}

impl UsageRoute {
    fn new(replies: Vec<UsageReply>) -> Arc<Self> {
        Arc::new(Self {
            replies: Mutex::new(replies.into()),
            calls: AtomicUsize::new(0),
        })
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

fn partial_usage() -> ModelUsage {
    ModelUsage {
        input_tokens: Some(12),
        output_tokens: Some(7),
        ..Default::default()
    }
}

fn final_usage() -> ModelUsage {
    ModelUsage {
        input_tokens: Some(20),
        output_tokens: Some(5),
        ..Default::default()
    }
}

fn usage_stream_events() -> Vec<ModelStreamEvent> {
    vec![
        ModelStreamEvent::TextStart(TextStartEvent {
            id: "t1".to_owned(),
            native: None,
        }),
        ModelStreamEvent::TextDelta(TextDeltaEvent {
            id: "t1".to_owned(),
            text: "partial".to_owned(),
            native: None,
        }),
        ModelStreamEvent::TextEnd(TextEndEvent {
            id: "t1".to_owned(),
            text: None,
            native: None,
        }),
        ModelStreamEvent::StepFinish(StepFinishEvent {
            usage: Some(partial_usage()),
        }),
    ]
}

#[async_trait]
impl ModelProviderRoute for UsageRoute {
    fn provider_id(&self) -> &str {
        "mock"
    }

    fn route(&self) -> &str {
        "mock://native-usage"
    }

    fn wire_model(&self) -> &str {
        "mock-model"
    }

    async fn stream(
        &self,
        _request: Arc<ModelRequest>,
    ) -> Result<ModelEventStream, ProviderFailure> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let reply = self
            .replies
            .lock()
            .expect("replies lock")
            .pop_front()
            .ok_or_else(|| retryable_failure("no scripted reply left", Duration::from_millis(1)))?;
        match reply {
            UsageReply::EndAfterUsage => Ok(ModelEventStream::new(stream::iter(
                usage_stream_events().into_iter().map(Ok),
            ))),
            UsageReply::ErrorAfterUsage => {
                let mut events: Vec<Result<ModelStreamEvent, ProviderFailure>> =
                    usage_stream_events().into_iter().map(Ok).collect();
                events.push(Err(retryable_failure(
                    "stream broke after usage",
                    Duration::from_millis(1),
                )));
                Ok(ModelEventStream::new(stream::iter(events)))
            }
            UsageReply::StallAfterUsage => {
                let items = usage_stream_events().into_iter().map(Ok);
                Ok(ModelEventStream::new(
                    stream::iter(items).chain(stream::pending()),
                ))
            }
            UsageReply::Text(text) => {
                let events = vec![
                    Ok(ModelStreamEvent::TextStart(TextStartEvent {
                        id: "t1".to_owned(),
                        native: None,
                    })),
                    Ok(ModelStreamEvent::TextDelta(TextDeltaEvent {
                        id: "t1".to_owned(),
                        text: text.to_owned(),
                        native: None,
                    })),
                    Ok(ModelStreamEvent::TextEnd(TextEndEvent {
                        id: "t1".to_owned(),
                        text: None,
                        native: None,
                    })),
                    Ok(ModelStreamEvent::Finish(FinishEvent {
                        finish: FinishDetails::new(FinishReason::Stop),
                        usage: Some(final_usage()),
                        message: None,
                        native: None,
                    })),
                ];
                Ok(ModelEventStream::new(stream::iter(events)))
            }
        }
    }
}

#[tokio::test]
async fn stream_error_after_step_finish_keeps_attempt_usage() {
    let route = UsageRoute::new(vec![UsageReply::ErrorAfterUsage]);
    let host = HookedHost::new(Arc::clone(&route));
    let input = DriverStepInput {
        max_attempts: 1,
        ..step_input(vec![user_event(1, "u1", "hello")])
    };

    let failure = failed(drive(&host, &input).await.expect("step"));
    assert_eq!(failure.failure.message, "stream broke after usage");
    assert!(failure.failure.retryable);
    assert!(failure.attempt.is_some());
    assert_eq!(failure.usage, Some(partial_usage()));
    assert_eq!(route.calls(), 1);
    assert_eq!(
        types(&host.events()),
        vec!["session.status_running", "span.model_request_start"]
    );
}

#[tokio::test]
async fn stream_ending_after_step_finish_keeps_attempt_usage() {
    let route = UsageRoute::new(vec![UsageReply::EndAfterUsage]);
    let host = HookedHost::new(Arc::clone(&route));
    let input = DriverStepInput {
        max_attempts: 1,
        ..step_input(vec![user_event(1, "u1", "hello")])
    };

    let failure = failed(drive(&host, &input).await.expect("step"));
    assert_eq!(
        failure.failure.message,
        "stream ended without terminal finish event"
    );
    assert_eq!(failure.usage, Some(partial_usage()));
}

#[tokio::test]
async fn retry_after_usage_bills_the_failed_attempt_and_reports_the_success_usage() {
    let route = UsageRoute::new(vec![
        UsageReply::ErrorAfterUsage,
        UsageReply::Text("recovered"),
    ]);
    let host = HookedHost::new(Arc::clone(&route));
    let input = DriverStepInput {
        max_attempts: 2,
        ..step_input(vec![user_event(1, "u1", "hello")])
    };

    let step = completed(drive(&host, &input).await.expect("step"));
    assert_eq!(step.output.texts, vec!["recovered".to_owned()]);
    assert_eq!(step.output.usage, Some(final_usage()));
    assert_eq!(route.calls(), 2);
    let events = host.events();
    let failed_end = only(&events, "span.model_request_end");
    assert_eq!(failed_end.data["model_usage"]["input_tokens"], 12);
    assert_eq!(failed_end.data["model_usage"]["output_tokens"], 7);
    let ledger = host.usage_ledger();
    assert_eq!(
        ledger.len(),
        1,
        "only the failed attempt is settled by the host"
    );
    assert_eq!(ledger[0].usage, partial_usage());
}

#[tokio::test]
async fn timeout_after_step_finish_keeps_attempt_usage() {
    let route = UsageRoute::new(vec![UsageReply::StallAfterUsage]);
    let host = HookedHost::new(Arc::clone(&route));
    let input = DriverStepInput {
        max_attempts: 1,
        step_timeout: Duration::from_millis(20),
        ..step_input(vec![user_event(1, "u1", "hello")])
    };

    let failure = failed(drive(&host, &input).await.expect("step"));
    assert_eq!(failure.failure.message, "model request timed out");
    assert!(failure.exhausted);
    assert_eq!(failure.usage, Some(partial_usage()));
}

#[tokio::test]
async fn interrupt_after_step_finish_keeps_attempt_usage() {
    let route = UsageRoute::new(vec![UsageReply::StallAfterUsage]);
    let host = HookedHost::new(Arc::clone(&route)).interrupt_after_preview();
    let input = DriverStepInput {
        max_attempts: 1,
        ..step_input(vec![user_event(1, "u1", "hello")])
    };

    let outcome = drive(&host, &input).await.expect("step");
    match outcome {
        DriverStepOutcome::InterruptedAttempt(interrupted) => {
            assert_eq!(interrupted.usage, Some(partial_usage()));
            assert!(!interrupted.attempt.attempt_id.is_empty());
        }
        other => panic!("expected interrupted-attempt outcome, got {other:?}"),
    }
}

#[tokio::test]
async fn lease_loss_after_step_finish_surfaces_attempt_usage() {
    let route = UsageRoute::new(vec![UsageReply::StallAfterUsage]);
    let host = HookedHost::new(Arc::clone(&route))
        .lose_lease_after_preview()
        .with_lease_interval(Duration::from_millis(10));
    let input = DriverStepInput {
        max_attempts: 1,
        ..step_input(vec![user_event(1, "u1", "hello")])
    };

    let error = drive(&host, &input).await.expect_err("lease loss aborts");
    match error {
        DriverError::LeaseLost { stage, usage } => {
            assert_eq!(stage, "while streaming");
            assert_eq!(usage, Some(partial_usage()));
        }
        other => panic!("expected lease loss, got {other:?}"),
    }
}
