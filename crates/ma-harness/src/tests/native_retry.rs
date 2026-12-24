// SPDX-License-Identifier: Apache-2.0

//! `native@1` retry loop contracts over the real in-memory host: the canonical event
//! sequence a retryable failure leaves behind, rescheduling and restart, attempt-budget
//! exhaustion, an interrupt landing during backoff, the context-overflow retry record, and
//! the `idle(requires_action)` interrupt guard.
//!
//! The route and host doubles here are shared with [`super::native_failures`] and
//! [`super::native_streaming`].

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::{StreamExt, future, stream};
use serde_json::{Value, json};

use super::compaction::{snapshot, turn_at, user_event};
use crate::StoredEvent;
use crate::context::AttemptState;
use crate::driver::{
    AttemptStartOutcome, DriverAttemptRetry, DriverAttemptStart, DriverCompaction, DriverError,
    DriverStepFailure, DriverStepInput, DriverStepOutcome, DriverStepOutput, HarnessDriver,
    HarnessHost,
};
use crate::local_runner::RecordedUsage;
use crate::local_runner::{
    AgentRunner, CancelToken, InMemoryHost, RunOutcome, ToolExecutionResult, ToolExecutor,
    UsageKind,
};
use crate::model::{
    FinishDetails, FinishEvent, FinishReason, ModelEventStream, ModelStreamEvent, ModelUsage,
    ReasoningDeltaEvent, ReasoningEndEvent, ReasoningStartEvent, TextDeltaEvent, TextEndEvent,
    TextStartEvent, ToolInputErrorEvent,
};
use crate::native::NativeHarnessDriver;
use crate::provider::ToolCallOutput;
use crate::provider::{ModelProviderRoute, ModelRequest, ProviderFailure};

/// Backoff hint used by scripts that must reach the next attempt without slowing the suite.
const IMMEDIATE_RETRY: Duration = Duration::from_millis(1);

pub(super) enum Scripted {
    /// Streams one text block, then a terminal finish event.
    Text(&'static str),
    /// Streams each entry as its own text block, then a terminal finish event.
    Blocks(&'static [&'static str]),
    /// Streams a reasoning block plus a text block, then a terminal finish event.
    Reasoning {
        reasoning: &'static str,
        text: &'static str,
    },
    /// Streams a text block and ends the stream without any terminal finish event.
    Truncated(&'static str),
    /// Fails before the first stream event.
    Fail(ProviderFailure),
    /// Never returns from `stream`, standing in for a hung provider connection.
    Hang,
    /// Streams a text block, then never yields another event or the end of the stream.
    Stall(&'static str),
    /// Streams a malformed tool-call argument error for one tool call.
    InvalidTool { name: String, raw: String },
}

impl Scripted {
    fn events(&self) -> Vec<ModelStreamEvent> {
        match self {
            Scripted::Text(body) => text_blocks(&[body]),
            Scripted::Blocks(bodies) => text_blocks(bodies),
            Scripted::Truncated(body) => text_blocks(&[body]),
            Scripted::Stall(body) => text_blocks(&[body]),
            Scripted::Reasoning { reasoning, text } => {
                let mut events = vec![
                    ModelStreamEvent::ReasoningStart(ReasoningStartEvent {
                        id: "r0".to_owned(),
                        native: Some(json!({"signature": "sig-native-1"})),
                    }),
                    ModelStreamEvent::ReasoningDelta(ReasoningDeltaEvent {
                        id: "r0".to_owned(),
                        text: (*reasoning).to_owned(),
                        native: None,
                    }),
                    ModelStreamEvent::ReasoningEnd(ReasoningEndEvent {
                        id: "r0".to_owned(),
                        text: None,
                        native: None,
                    }),
                ];
                events.extend(text_blocks(&[text]));
                events
            }
            Scripted::InvalidTool { name, raw } => {
                vec![ModelStreamEvent::ToolInputError(ToolInputErrorEvent {
                    id: "call_invalid".to_owned(),
                    name: name.clone(),
                    namespace: None,
                    raw: raw.clone(),
                })]
            }
            Scripted::Fail(_) | Scripted::Hang => Vec::new(),
        }
    }
}

fn text_blocks(bodies: &[&'static str]) -> Vec<ModelStreamEvent> {
    let mut events = Vec::with_capacity(bodies.len() * 3);
    for (index, body) in bodies.iter().enumerate() {
        let id = format!("b{index}");
        events.push(ModelStreamEvent::TextStart(TextStartEvent {
            id: id.clone(),
            native: None,
        }));
        events.push(ModelStreamEvent::TextDelta(TextDeltaEvent {
            id: id.clone(),
            text: (*body).to_owned(),
            native: None,
        }));
        events.push(ModelStreamEvent::TextEnd(TextEndEvent {
            id,
            text: None,
            native: None,
        }));
    }
    events
}

fn finish_event() -> ModelStreamEvent {
    ModelStreamEvent::Finish(FinishEvent {
        finish: FinishDetails::new(FinishReason::Stop),
        usage: Some(ModelUsage {
            input_tokens: Some(20),
            output_tokens: Some(5),
            ..Default::default()
        }),
        message: None,
        native: None,
    })
}

fn exhausted_route() -> ProviderFailure {
    ProviderFailure {
        message: "scripted route has no remaining steps".to_owned(),
        retryable: false,
        retry_after: None,
        error_type: "model_request_failed_error".to_owned(),
        context_overflow: false,
    }
}

pub(super) struct ScriptedRoute {
    steps: Mutex<VecDeque<Scripted>>,
    calls: AtomicUsize,
}

impl ScriptedRoute {
    pub(super) fn new(steps: Vec<Scripted>) -> Arc<Self> {
        Arc::new(Self {
            steps: Mutex::new(steps.into()),
            calls: AtomicUsize::new(0),
        })
    }

    pub(super) fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl ModelProviderRoute for ScriptedRoute {
    fn provider_id(&self) -> &str {
        "mock"
    }

    fn route(&self) -> &str {
        "mock://native-step"
    }

    fn wire_model(&self) -> &str {
        "mock-model"
    }

    async fn stream(
        &self,
        _request: Arc<ModelRequest>,
    ) -> Result<ModelEventStream, ProviderFailure> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let step = self
            .steps
            .lock()
            .expect("steps lock")
            .pop_front()
            .ok_or_else(exhausted_route)?;
        match step {
            Scripted::Fail(failure) => Err(failure),
            Scripted::Truncated(body) => Ok(ModelEventStream::new(stream::iter(
                text_blocks(&[body]).into_iter().map(Ok),
            ))),
            Scripted::Hang => {
                future::pending::<()>().await;
                unreachable!("a pending connection never resolves")
            }
            Scripted::Stall(body) => {
                let items = text_blocks(&[body]).into_iter().map(Ok);
                Ok(ModelEventStream::new(
                    stream::iter(items).chain(stream::pending()),
                ))
            }
            other => {
                let mut events = other.events();
                events.push(finish_event());
                Ok(ModelEventStream::new(stream::iter(
                    events.into_iter().map(Ok),
                )))
            }
        }
    }
}

/// [`InMemoryHost`] plus deterministic hooks. Interrupt and lease-loss signals the driver
/// observes are raised from inside the host call the driver itself makes, so no timer race
/// decides which stage reports them.
pub(super) struct HookedHost {
    inner: Arc<InMemoryHost>,
    lease_lost: AtomicBool,
    lease_renew_interval: Duration,
    interrupt_on_retry: bool,
    lose_lease_on_retry: bool,
    lose_lease_after_preview: bool,
    interrupt_after_preview: bool,
}

impl HookedHost {
    pub(super) fn new<R: ModelProviderRoute + 'static>(route: Arc<R>) -> Self {
        Self {
            inner: InMemoryHost::new(route).into(),
            lease_lost: AtomicBool::new(false),
            lease_renew_interval: Duration::from_secs(5),
            interrupt_on_retry: false,
            lose_lease_on_retry: false,
            lose_lease_after_preview: false,
            interrupt_after_preview: false,
        }
    }

    /// Renews the lease every `interval` while the driver is waiting or streaming.
    pub(super) fn with_lease_interval(mut self, interval: Duration) -> Self {
        self.lease_renew_interval = interval;
        self
    }

    /// Raises `user.interrupt` once the failed attempt has been recorded as a retry.
    pub(super) fn interrupt_on_retry(mut self) -> Self {
        self.interrupt_on_retry = true;
        self
    }

    /// Reports the lease lost on the first renewal after a retry was recorded.
    pub(super) fn lose_lease_on_retry(mut self) -> Self {
        self.lose_lease_on_retry = true;
        self
    }

    /// Reports the lease lost from the first renewal after the provider started answering.
    pub(super) fn lose_lease_after_preview(mut self) -> Self {
        self.lose_lease_after_preview = true;
        self
    }

    /// Raises `user.interrupt` from inside the first preview while streaming.
    pub(super) fn interrupt_after_preview(mut self) -> Self {
        self.interrupt_after_preview = true;
        self
    }

    /// Reports the lease lost on every renewal, including the first one.
    pub(super) fn lose_lease(self) -> Self {
        self.lease_lost.store(true, Ordering::SeqCst);
        self
    }

    pub(super) fn cancel_token(&self) -> CancelToken {
        self.inner.cancel_token()
    }

    pub(super) fn events(&self) -> Vec<StoredEvent> {
        self.inner.events()
    }

    pub(super) fn attempts(&self) -> HashMap<String, AttemptState> {
        self.inner.attempts()
    }

    pub(super) fn usage_ledger(&self) -> Vec<RecordedUsage> {
        self.inner.usage_ledger()
    }
}

#[async_trait]
impl HarnessHost for HookedHost {
    fn resolve_model(&self, model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        self.inner.resolve_model(model)
    }

    async fn check_interrupt(&self) -> Result<bool, DriverError> {
        self.inner.check_interrupt().await
    }

    async fn renew_lease(&self) -> Result<bool, DriverError> {
        Ok(self.inner.renew_lease().await? && !self.lease_lost.load(Ordering::SeqCst))
    }

    fn lease_renew_interval(&self) -> Duration {
        self.lease_renew_interval
    }

    async fn emit_preview(&self, event: &str, data: Value) {
        if self.lose_lease_after_preview {
            self.lease_lost.store(true, Ordering::SeqCst);
        }
        if self.interrupt_after_preview {
            self.inner.cancel_token().cancel();
        }
        self.inner.emit_preview(event, data).await;
    }

    async fn begin_attempt(
        &self,
        start: DriverAttemptStart,
    ) -> Result<AttemptStartOutcome, DriverError> {
        self.inner.begin_attempt(start).await
    }

    async fn record_attempt_retry(&self, retry: DriverAttemptRetry) -> Result<(), DriverError> {
        self.inner.record_attempt_retry(retry).await?;
        if self.interrupt_on_retry {
            self.cancel_token().cancel();
        }
        if self.lose_lease_on_retry {
            self.lease_lost.store(true, Ordering::SeqCst);
        }
        Ok(())
    }

    async fn commit_compaction(&self, compaction: DriverCompaction) -> Result<(), DriverError> {
        self.inner.commit_compaction(compaction).await
    }
}

/// Tool executor that records nothing; the step tests never emit tool calls.
pub(super) struct SilentExecutor;

#[async_trait]
impl ToolExecutor for SilentExecutor {
    async fn execute(&self, call: &ToolCallOutput) -> ToolExecutionResult {
        ToolExecutionResult::success(format!("{} executed", call.name))
    }
}

pub(super) fn retryable_failure(message: &str, retry_after: Duration) -> ProviderFailure {
    ProviderFailure {
        message: message.to_owned(),
        retryable: true,
        retry_after: Some(retry_after),
        error_type: "model_rate_limited_error".to_owned(),
        context_overflow: false,
    }
}

fn terminal_failure(message: &str) -> ProviderFailure {
    ProviderFailure {
        message: message.to_owned(),
        retryable: false,
        retry_after: None,
        error_type: "model_request_failed_error".to_owned(),
        context_overflow: false,
    }
}

fn overflow_failure() -> ProviderFailure {
    ProviderFailure {
        message: "prompt is too long".to_owned(),
        retryable: false,
        retry_after: None,
        error_type: "model_request_failed_error".to_owned(),
        context_overflow: true,
    }
}

pub(super) fn step_input(events: Vec<StoredEvent>) -> DriverStepInput {
    DriverStepInput {
        workspace_id: "ws_1".to_owned(),
        session_id: "ses_1".to_owned(),
        thread_id: "thread_1".to_owned(),
        session_status: "running".to_owned(),
        idle_requires_action: false,
        agent_snapshot: snapshot(),
        events: Arc::from(events.into_boxed_slice()),
        attempts: HashMap::new(),
        discovered_mcp: BTreeMap::new(),
        mcp_exposure: crate::policy::McpExposurePlan::default(),
        memory_stores: Vec::new(),
        skills: Vec::new(),
        max_attempts: 1,
        step_timeout: Duration::from_secs(5),
    }
}

pub(super) async fn drive(
    host: &HookedHost,
    input: &DriverStepInput,
) -> Result<DriverStepOutcome, DriverError> {
    NativeHarnessDriver::default()
        .execute_step(host, input)
        .await
}

pub(super) fn completed(step: DriverStepOutcome) -> Box<DriverStepOutput> {
    match step {
        DriverStepOutcome::Completed(step) => step,
        other => panic!("expected completed outcome, got {other:?}"),
    }
}

pub(super) fn failed(step: DriverStepOutcome) -> DriverStepFailure {
    match step {
        DriverStepOutcome::Failed(failure) => *failure,
        other => panic!("expected failed outcome, got {other:?}"),
    }
}

pub(super) fn types(events: &[StoredEvent]) -> Vec<&str> {
    events
        .iter()
        .map(|event| event.event_type.as_str())
        .collect()
}

pub(super) fn only<'a>(events: &'a [StoredEvent], event_type: &str) -> &'a StoredEvent {
    events
        .iter()
        .find(|event| event.event_type == event_type)
        .unwrap_or_else(|| panic!("no {event_type} event in {:?}", types(events)))
}

fn usage_kinds(entries: &[RecordedUsage]) -> Vec<UsageKind> {
    entries.iter().map(|entry| entry.kind).collect()
}

pub(super) fn count_event(events: &[StoredEvent], event_type: &str) -> usize {
    events
        .iter()
        .filter(|event| event.event_type == event_type)
        .count()
}

#[tokio::test]
async fn retryable_failure_records_retry_events_and_the_rescheduled_attempt_completes() {
    let route = ScriptedRoute::new(vec![
        Scripted::Fail(retryable_failure("upstream rate limit", IMMEDIATE_RETRY)),
        Scripted::Text("recovered"),
    ]);
    let host = Arc::new(InMemoryHost::new(
        Arc::clone(&route) as Arc<dyn ModelProviderRoute>
    ));
    let executor = Arc::new(SilentExecutor);

    let outcome = AgentRunner::new(Arc::clone(&host), executor as Arc<dyn ToolExecutor>)
        .run(snapshot(), "thread_1", "hello")
        .await
        .expect("run");

    assert_eq!(
        outcome,
        RunOutcome::Completed {
            final_message: Some("recovered".to_owned()),
        }
    );
    assert_eq!(route.calls(), 2, "the retry reuses the same step");

    let events = host.events();
    assert_eq!(
        types(&events),
        vec![
            "user.message",
            "session.status_running",
            "span.model_request_start",
            "span.model_request_end",
            "session.error",
            "session.status_rescheduled",
            "session.status_running",
            "span.model_request_start",
            "agent.message",
            "span.model_request_end",
            "session.status_idle",
        ]
    );

    let first_start = &events[2];
    let failed_end = only(&events, "span.model_request_end");
    assert_eq!(failed_end.data["is_error"], true);
    assert_eq!(
        failed_end.data["model_request_start_id"],
        first_start.id.as_str()
    );
    assert_eq!(failed_end.data["model_usage"]["input_tokens"], 0);
    assert_eq!(failed_end.data["model_usage"]["output_tokens"], 0);

    let error = only(&events, "session.error").data.clone();
    assert_eq!(error["error"]["type"], "model_rate_limited_error");
    assert_eq!(error["error"]["message"], "upstream rate limit");
    assert_eq!(error["error"]["retry_status"]["type"], "retrying");
    let mut error_keys = error["error"]
        .as_object()
        .expect("error object")
        .keys()
        .cloned()
        .collect::<Vec<_>>();
    error_keys.sort();
    assert_eq!(
        error_keys,
        vec!["message", "retry_status", "type"],
        "session.error must not leak internal route or endpoint fields"
    );
    let log = serde_json::to_string(&events.iter().map(|event| &event.data).collect::<Vec<_>>())
        .expect("event log json");
    assert!(
        !log.contains("mock://"),
        "no internal provider route or endpoint may reach the canonical event log"
    );

    // The failed attempt is projected as retried, the rescheduled one as completed.
    let second_start = &events[7];
    let attempts = host.attempts();
    assert!(
        attempts[&first_start.id].message.is_none(),
        "a retried attempt must not stay replayable"
    );
    assert!(
        attempts[&second_start.id].message.is_some(),
        "the completing attempt stays replayable"
    );
    assert_eq!(
        usage_kinds(&host.usage_ledger()),
        vec![UsageKind::Model],
        "only the completing attempt is billed"
    );
}

#[tokio::test]
async fn retry_budget_exhaustion_reports_an_exhausted_step() {
    let route = ScriptedRoute::new(vec![
        Scripted::Fail(retryable_failure("upstream unavailable", IMMEDIATE_RETRY)),
        Scripted::Fail(retryable_failure("upstream unavailable", IMMEDIATE_RETRY)),
    ]);
    let host = HookedHost::new(Arc::clone(&route));
    let input = DriverStepInput {
        max_attempts: 2,
        ..step_input(vec![user_event(1, "u1", "hello")])
    };

    let failure = failed(drive(&host, &input).await.expect("step"));
    assert!(failure.exhausted, "the second attempt exhausts the budget");
    assert!(failure.failure.retryable);
    assert_eq!(failure.failure.message, "upstream unavailable");
    assert_eq!(route.calls(), 2);

    let events = host.events();
    assert_eq!(
        types(&events),
        vec![
            "session.status_running",
            "span.model_request_start",
            "span.model_request_end",
            "session.error",
            "session.status_rescheduled",
            "session.status_running",
            "span.model_request_start",
        ],
        "exhaustion records one retry and leaves the closing span to the control plane"
    );
    assert_eq!(count_event(&events, "session.error"), 1);
    assert_eq!(count_event(&events, "session.status_rescheduled"), 1);
    assert!(host.usage_ledger().is_empty());
}

#[tokio::test]
async fn terminal_failure_records_no_retry_and_reports_the_attempt() {
    let route = ScriptedRoute::new(vec![Scripted::Fail(terminal_failure("invalid api key"))]);
    let host = HookedHost::new(Arc::clone(&route));
    let input = DriverStepInput {
        max_attempts: 3,
        ..step_input(vec![user_event(1, "u1", "hello")])
    };

    let failure = failed(drive(&host, &input).await.expect("step"));
    assert!(
        !failure.exhausted,
        "a terminal failure is not retry exhaustion"
    );
    assert!(!failure.failure.retryable);
    assert_eq!(failure.failure.message, "invalid api key");
    assert!(failure.attempt.is_some());
    assert_eq!(route.calls(), 1);

    let events = host.events();
    assert_eq!(
        types(&events),
        vec!["session.status_running", "span.model_request_start"],
        "the terminal `session.error` belongs to the control plane, not the retry recorder"
    );
}

#[tokio::test]
async fn interrupt_during_retry_backoff_stops_before_the_next_attempt() {
    let route = ScriptedRoute::new(vec![Scripted::Fail(retryable_failure(
        "upstream unavailable",
        Duration::from_millis(400),
    ))]);
    let host = HookedHost::new(Arc::clone(&route)).interrupt_on_retry();
    let input = DriverStepInput {
        max_attempts: 3,
        ..step_input(vec![user_event(1, "u1", "hello")])
    };

    let outcome = drive(&host, &input).await.expect("step");
    assert!(
        matches!(outcome, DriverStepOutcome::InterruptedBeforeAttempt),
        "{outcome:?}"
    );
    assert_eq!(
        route.calls(),
        1,
        "the interrupted backoff starts no second attempt"
    );

    let events = host.events();
    assert_eq!(
        types(&events),
        vec![
            "session.status_running",
            "span.model_request_start",
            "span.model_request_end",
            "session.error",
            "session.status_rescheduled",
        ],
        "the retried attempt stays closed and the session stays rescheduled"
    );
    assert_eq!(
        only(&events, "session.error").data["error"]["retry_status"]["type"],
        "retrying"
    );
    assert!(host.usage_ledger().is_empty());
}

#[tokio::test]
async fn context_overflow_retry_records_a_retrying_session_error() {
    let route = ScriptedRoute::new(vec![
        Scripted::Fail(overflow_failure()),
        Scripted::Text("## Goal\nkeep going"),
        Scripted::Text("recovered"),
    ]);
    let host = HookedHost::new(Arc::clone(&route));
    let mut events = turn_at(0, "a", "first question", "noted");
    events.push(user_event(5, "u2", "second question"));
    let input = DriverStepInput {
        max_attempts: 3,
        ..step_input(events)
    };

    let step = completed(drive(&host, &input).await.expect("step"));
    assert_eq!(step.output.texts, vec!["recovered".to_owned()]);
    assert_eq!(
        route.calls(),
        3,
        "overflow, summarizer, then the retried request"
    );

    let events = host.events();
    let error = only(&events, "session.error").data.clone();
    assert_eq!(error["error"]["type"], "model_request_failed_error");
    assert_eq!(
        error["error"]["retry_status"]["type"], "retrying",
        "a non-retryable overflow is still retried once the context was compacted"
    );
    assert_eq!(count_event(&events, "session.status_rescheduled"), 1);
    assert_eq!(count_event(&events, "span.model_request_end"), 1);
    assert_eq!(
        only(&events, "agent.thread_context_compacted").data["trigger"],
        "context_overflow"
    );
    assert_eq!(
        usage_kinds(&host.usage_ledger()),
        vec![UsageKind::Compaction]
    );
}

#[tokio::test]
async fn pending_interrupt_aborts_an_attempt_while_resuming_from_requires_action() {
    let route = ScriptedRoute::new(vec![Scripted::Text("answer to the pending action")]);
    let host = HookedHost::new(Arc::clone(&route));
    host.cancel_token().cancel();
    let input = DriverStepInput {
        idle_requires_action: true,
        session_status: "idle".to_owned(),
        ..step_input(vec![user_event(1, "u1", "confirm the tool")])
    };

    let outcome = drive(&host, &input).await.expect("step");
    let start = only(&host.events(), "span.model_request_start").id.clone();
    match outcome {
        DriverStepOutcome::InterruptedAttempt(interrupted) => {
            assert_eq!(interrupted.attempt.start_id, start);
            let usage = interrupted.usage.as_ref();
            assert_eq!(
                usage.map(|usage| (usage.input_tokens, usage.output_tokens)),
                Some((Some(20), Some(5)))
            );
        }
        other => panic!("expected interrupted-attempt outcome, got {other:?}"),
    }
    assert_eq!(route.calls(), 1);
    assert_eq!(host.attempts().len(), 1, "the resuming attempt was started");
}

#[tokio::test]
async fn pending_interrupt_aborts_the_attempt_when_not_resuming_from_requires_action() {
    let route = ScriptedRoute::new(vec![Scripted::Text("answer")]);
    let host = HookedHost::new(Arc::clone(&route));
    host.cancel_token().cancel();
    let input = DriverStepInput {
        session_status: "idle".to_owned(),
        ..step_input(vec![user_event(1, "u1", "hello")])
    };

    let outcome = drive(&host, &input).await.expect("step");
    let start = only(&host.events(), "span.model_request_start").id.clone();
    match outcome {
        DriverStepOutcome::InterruptedAttempt(interrupted) => {
            assert_eq!(interrupted.attempt.start_id, start);
            let usage = interrupted.usage.as_ref();
            assert_eq!(
                usage.map(|usage| (usage.input_tokens, usage.output_tokens)),
                Some((Some(20), Some(5)))
            );
        }
        other => panic!("expected interrupted-attempt outcome, got {other:?}"),
    }
    assert_eq!(route.calls(), 1);
    assert_eq!(
        types(&host.events()),
        vec!["session.status_running", "span.model_request_start"],
        "the aborted attempt is closed by the control plane, not by the driver"
    );
}

#[tokio::test]
async fn overflow_recovery_consumes_an_attempt_and_exhausts_retries() {
    let route = ScriptedRoute::new(vec![
        Scripted::Fail(overflow_failure()),
        Scripted::Text("## Goal\nkeep going"),
        Scripted::Fail(retryable_failure("upstream unavailable", IMMEDIATE_RETRY)),
        Scripted::Fail(retryable_failure("upstream unavailable", IMMEDIATE_RETRY)),
        Scripted::Text("should not run"),
    ]);
    let host = HookedHost::new(Arc::clone(&route));
    let mut events = turn_at(0, "a", "first question", "noted");
    events.push(user_event(5, "u2", "second question"));
    let input = DriverStepInput {
        max_attempts: 3,
        ..step_input(events)
    };

    let failure = failed(drive(&host, &input).await.expect("step"));
    assert!(failure.exhausted);
    assert!(failure.failure.retryable);
    assert_eq!(failure.failure.message, "upstream unavailable");
    assert_eq!(
        route.calls(),
        4,
        "overflow attempt, summarizer, and two retry attempts within max_attempts=3"
    );
    let events = host.events();
    assert_eq!(
        count_event(&events, "span.model_request_start"),
        3,
        "the overflow attempt consumes one of the three model attempts"
    );
    assert_eq!(count_event(&events, "session.status_rescheduled"), 2);
    assert_eq!(count_event(&events, "session.error"), 2);
    assert_eq!(
        only(&events, "agent.thread_context_compacted").data["trigger"],
        "context_overflow"
    );
    assert!(
        !types(&events).contains(&"agent.message"),
        "the post-budget scripted answer must never be requested"
    );
}
