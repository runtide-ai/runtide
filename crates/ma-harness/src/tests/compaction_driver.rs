// SPDX-License-Identifier: Apache-2.0

//! `native@1` compaction integration: proactive threshold compaction over window-bounded
//! transcript chunks, provider context-overflow fallback, the post-compaction anti-loop,
//! summarizer-failure fallback, and direct `run_compaction` calls.
//!
//! The route/host doubles here are shared with the guard tests in `compaction_guard`.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::stream;
use serde_json::{Value, json};

use super::compaction::{WINDOW, filler, rendered, snapshot, text_of, turn_at, user_event};
use crate::StoredEvent;
use crate::budget::{
    MIN_FITTED_OUTPUT_TOKENS, OUTPUT_FIT_HEADWAY_TOKENS, OutputBudget, fit_output_tokens,
};
use crate::compaction::{COMPACTION_SYSTEM_PROMPT, CompactionRun, run_compaction};
use crate::driver::{
    AttemptStartOutcome, CompactionTrigger, DriverAttemptRef, DriverAttemptRetry,
    DriverAttemptStart, DriverCompaction, DriverError, DriverStepInput, DriverStepOutcome,
    DriverStepOutput, HarnessDriver, HarnessHost,
};
use crate::model::{
    FinishDetails, FinishEvent, FinishReason, ModelEventStream, ModelStreamEvent, ModelUsage,
    TextDeltaEvent, TextEndEvent, TextStartEvent,
};
use crate::native::NativeHarnessDriver;
use crate::provider::{ModelProviderRoute, ModelRequest, ProviderFailure};

pub(super) const TIMEOUT: Duration = Duration::from_secs(5);

fn reported_usage(input: u64, output: u64) -> ModelUsage {
    ModelUsage {
        input_tokens: Some(input),
        output_tokens: Some(output),
        ..Default::default()
    }
}

pub(super) enum Reply {
    /// Assistant text plus reported usage.
    Text { text: String, usage: ModelUsage },
    /// Pre-stream provider failure.
    Fail(ProviderFailure),
}

impl Reply {
    /// Summarizer reply reporting compaction usage.
    pub(super) fn summary(text: &str) -> Self {
        let text = text.to_owned();
        Reply::Text {
            text,
            usage: reported_usage(900, 32),
        }
    }

    /// Regular assistant reply.
    pub(super) fn text(text: &str) -> Self {
        let text = text.to_owned();
        Reply::Text {
            text,
            usage: reported_usage(120, 8),
        }
    }

    /// Non-retryable provider context overflow.
    pub(super) fn overflow() -> Self {
        let failure = ProviderFailure {
            message: "prompt is too long".to_owned(),
            retryable: false,
            retry_after: None,
            error_type: "model_request_failed_error".to_owned(),
            context_overflow: true,
        };
        Reply::Fail(failure)
    }
}

pub(super) fn provider_failure(message: &str, retryable: bool) -> ProviderFailure {
    ProviderFailure {
        message: message.to_owned(),
        retryable,
        retry_after: None,
        error_type: "model_request_failed_error".to_owned(),
        context_overflow: false,
    }
}

/// Returns the `<conversation>` body of a summarization prompt.
pub(super) fn conversation_body(prompt: &str) -> &str {
    let open = "<conversation>\n";
    let close = "\n</conversation>";
    let start = prompt
        .find(open)
        .unwrap_or_else(|| panic!("prompt has no conversation section: {prompt}"))
        + open.len();
    let end = prompt
        .rfind(close)
        .unwrap_or_else(|| panic!("prompt has no conversation end: {prompt}"));
    &prompt[start..end]
}

/// Asserts a summarization request stays inside `window` with its requested output cap.
pub(super) fn assert_request_fits(request: &ModelRequest, window: u64) {
    let max_tokens = request
        .max_tokens
        .unwrap_or_else(|| panic!("compaction request carries an output cap"));
    match fit_output_tokens(
        Some(window),
        &request.system,
        &request.tools,
        &request.messages,
        request.max_tokens,
        None,
    ) {
        OutputBudget::Fit {
            prompt_tokens,
            context_window,
            ..
        } => {
            assert_eq!(context_window, window);
            assert!(
                prompt_tokens + max_tokens + OUTPUT_FIT_HEADWAY_TOKENS <= context_window,
                "prompt {prompt_tokens} + cap {max_tokens} exceeds a {window} token window"
            );
        }
        OutputBudget::ContextOverflow { prompt_tokens, .. } => {
            panic!("compaction prompt of {prompt_tokens} tokens overflows a {window} window");
        }
    }
}

fn text_events(body: String) -> Vec<ModelStreamEvent> {
    let id = "b0".to_owned();
    let delta = TextDeltaEvent {
        id: id.clone(),
        text: body,
        native: None,
    };
    vec![
        ModelStreamEvent::TextStart(TextStartEvent {
            id: id.clone(),
            native: None,
        }),
        ModelStreamEvent::TextDelta(delta),
        ModelStreamEvent::TextEnd(TextEndEvent {
            id,
            text: None,
            native: None,
        }),
    ]
}

pub(super) struct ScriptedRoute {
    replies: Mutex<VecDeque<Reply>>,
    requests: Mutex<Vec<Arc<ModelRequest>>>,
    calls: AtomicUsize,
}

impl ScriptedRoute {
    pub(super) fn new(replies: Vec<Reply>) -> Arc<Self> {
        let replies = replies.into();
        Arc::new(ScriptedRoute {
            replies: Mutex::new(replies),
            requests: Mutex::new(Vec::new()),
            calls: AtomicUsize::new(0),
        })
    }

    pub(super) fn requests(&self) -> Vec<Arc<ModelRequest>> {
        self.requests.lock().expect("requests lock").clone()
    }

    pub(super) fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn next_reply(&self) -> Reply {
        let mut queued = self.replies.lock().expect("replies lock");
        queued.pop_front().unwrap_or(Reply::text("default"))
    }
}

#[async_trait]
impl ModelProviderRoute for ScriptedRoute {
    fn provider_id(&self) -> &str {
        "mock"
    }

    fn route(&self) -> &str {
        "mock://compaction"
    }

    fn wire_model(&self) -> &str {
        "mock-model"
    }

    async fn stream(
        &self,
        request: Arc<ModelRequest>,
    ) -> Result<ModelEventStream, ProviderFailure> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let mut captured = self.requests.lock().expect("requests lock");
        captured.push(request);
        drop(captured);
        let (events, reason, usage) = match self.next_reply() {
            Reply::Text { text, usage } => (text_events(text), FinishReason::Stop, Some(usage)),
            Reply::Fail(failure) => return Err(failure),
        };
        let finish = FinishEvent {
            finish: FinishDetails::new(reason),
            usage,
            message: None,
            native: None,
        };
        let mut events = events;
        events.push(ModelStreamEvent::Finish(finish));
        let items = events.into_iter().map(Ok);
        Ok(ModelEventStream::new(stream::iter(items)))
    }
}

pub(super) struct MockHost {
    route: Arc<dyn ModelProviderRoute>,
    context_window: Option<u64>,
    commits: Mutex<Vec<DriverCompaction>>,
    retries: AtomicUsize,
    attempts: AtomicUsize,
}

impl MockHost {
    pub(super) fn new(route: Arc<ScriptedRoute>, context_window: Option<u64>) -> Self {
        let route = route as Arc<dyn ModelProviderRoute>;
        MockHost {
            route,
            context_window,
            commits: Mutex::new(Vec::new()),
            retries: AtomicUsize::new(0),
            attempts: AtomicUsize::new(0),
        }
    }

    pub(super) fn commits(&self) -> Vec<DriverCompaction> {
        self.commits.lock().expect("commits lock").clone()
    }

    pub(super) fn retries(&self) -> usize {
        self.retries.load(Ordering::SeqCst)
    }

    pub(super) fn attempts(&self) -> usize {
        self.attempts.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl HarnessHost for MockHost {
    fn resolve_model(
        &self,
        _model: &Value,
    ) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        Ok(Arc::clone(&self.route))
    }

    async fn check_interrupt(&self) -> Result<bool, DriverError> {
        Ok(false)
    }

    async fn renew_lease(&self) -> Result<bool, DriverError> {
        Ok(true)
    }

    fn lease_renew_interval(&self) -> Duration {
        Duration::from_secs(300)
    }

    fn context_window_override(&self, _provider_id: &str, _wire_model: &str) -> Option<u64> {
        self.context_window
    }

    async fn emit_preview(&self, _event: &str, _data: Value) {}

    async fn begin_attempt(
        &self,
        start: DriverAttemptStart,
    ) -> Result<AttemptStartOutcome, DriverError> {
        let index = self.attempts.fetch_add(1, Ordering::SeqCst);
        let reference = DriverAttemptRef {
            start_id: format!("start_{index}"),
            attempt_id: format!("attempt_{index}"),
            provider_id: start.provider_id,
            wire_model: start.wire_model,
            manifest: json!({"message_count": start.message_count}),
        };
        Ok(AttemptStartOutcome::Started(reference))
    }

    async fn record_attempt_retry(&self, _retry: DriverAttemptRetry) -> Result<(), DriverError> {
        self.retries.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn commit_compaction(&self, compaction: DriverCompaction) -> Result<(), DriverError> {
        let mut commits = self.commits.lock().expect("commits lock");
        commits.push(compaction);
        Ok(())
    }
}

fn step_input(events: Vec<StoredEvent>) -> DriverStepInput {
    DriverStepInput {
        workspace_id: "ws_1".to_owned(),
        session_id: "ses_1".to_owned(),
        thread_id: "thread_1".to_owned(),
        session_status: "idle".to_owned(),
        idle_requires_action: false,
        agent_snapshot: snapshot(),
        events: Arc::from(events.into_boxed_slice()),
        attempts: HashMap::new(),
        discovered_mcp: BTreeMap::new(),
        mcp_exposure: crate::policy::McpExposurePlan::default(),
        memory_stores: Vec::new(),
        skills: Vec::new(),
        max_attempts: 1,
        step_timeout: TIMEOUT,
    }
}

/// Runs one `native@1` step over `host`.
pub(super) async fn drive_step(host: &MockHost, events: Vec<StoredEvent>) -> DriverStepOutcome {
    let driver = NativeHarnessDriver::default();
    let input = step_input(events);
    driver.execute_step(host, &input).await.expect("step")
}

/// Runs one `native@1` step over `host` allowing up to `max_attempts` model attempts.
pub(super) async fn drive_step_with_attempts(
    host: &MockHost,
    events: Vec<StoredEvent>,
    max_attempts: u32,
) -> DriverStepOutcome {
    let driver = NativeHarnessDriver::default();
    let input = DriverStepInput {
        max_attempts,
        ..step_input(events)
    };
    driver.execute_step(host, &input).await.expect("step")
}

fn completed(step: DriverStepOutcome) -> Box<DriverStepOutput> {
    match step {
        DriverStepOutcome::Completed(step) => step,
        other => panic!("expected completed outcome, got {other:?}"),
    }
}

pub(super) fn failed(step: DriverStepOutcome) -> crate::driver::DriverStepFailure {
    match step {
        DriverStepOutcome::Failed(failure) => *failure,
        other => panic!("expected failed outcome, got {other:?}"),
    }
}

#[tokio::test]
async fn run_compaction_summarizes_prefix_through_route() {
    let route = ScriptedRoute::new(vec![Reply::summary("## Goal\nrewrite the parser")]);
    let host = MockHost::new(Arc::clone(&route), Some(WINDOW));
    let mut events = turn_at(0, "a", "explain the parser", "here is how");
    events.push(user_event(5, "u2", "now optimize it"));

    let run = run_compaction(
        &host,
        route.as_ref(),
        &events,
        "thread_1",
        "ses_1",
        CompactionTrigger::Threshold,
        6_700,
        TIMEOUT,
    )
    .await
    .expect("compaction");

    match run {
        CompactionRun::Summarized {
            summary,
            usage,
            plan,
        } => {
            assert_eq!(summary, "## Goal\nrewrite the parser");
            assert_eq!(usage.input_tokens, Some(900));
            assert_eq!(plan.boundary_seq, 4);
            assert_eq!(plan.boundary_event_id.as_deref(), Some("a_e"));
            assert_eq!(plan.tokens_before, 6_700);
            assert_eq!(plan.trigger, CompactionTrigger::Threshold);
        }
        other => panic!("expected summarized run, got {other:?}"),
    }

    let captured = route.requests();
    assert_eq!(captured.len(), 1);
    assert_eq!(captured[0].system, COMPACTION_SYSTEM_PROMPT);
    assert!(captured[0].tools.is_empty());
    let prompt = text_of(&captured[0].messages[0]);
    assert!(prompt.contains("[Assistant]: here is how"));
    assert!(!prompt.contains("now optimize it"));
    // The run mutates no canonical events and commits no checkpoint itself.
    assert_eq!(events.len(), 5);
    assert!(host.commits().is_empty());
}

#[tokio::test]
async fn run_compaction_is_not_applicable_without_a_safe_boundary() {
    let route = ScriptedRoute::new(Vec::new());
    let host = MockHost::new(Arc::clone(&route), Some(WINDOW));
    let events = vec![user_event(1, "u1", "only turn")];

    let run = run_compaction(
        &host,
        route.as_ref(),
        &events,
        "thread_1",
        "ses_1",
        CompactionTrigger::Threshold,
        6_700,
        TIMEOUT,
    )
    .await
    .expect("compaction");

    assert!(matches!(run, CompactionRun::NotApplicable), "{run:?}");
    assert_eq!(route.calls(), 0, "no safe boundary means no model call");
    assert!(host.commits().is_empty());
}

#[tokio::test]
async fn driver_compacts_proactively_at_threshold_then_completes() {
    let summary = "## Goal\nfinish the report";
    let route = ScriptedRoute::new(vec![
        Reply::summary("## Goal\nfirst chunk"),
        Reply::summary(summary),
        Reply::text("final answer"),
    ]);
    let host = MockHost::new(Arc::clone(&route), Some(WINDOW));
    let mut events = turn_at(0, "a", &filler(12_100), "noted");
    events.push(user_event(5, "u2", "what changed?"));

    let step = completed(drive_step(&host, events).await);
    assert_eq!(step.output.texts, vec!["final answer".to_owned()]);

    let commits = host.commits();
    assert_eq!(
        commits.len(),
        1,
        "exactly one proactive compaction for both summarizer calls"
    );
    assert_eq!(commits[0].trigger, CompactionTrigger::Threshold);
    assert_eq!(commits[0].summary, summary, "the newest summary wins");
    assert_eq!(commits[0].boundary_seq, 4);
    assert_eq!(commits[0].boundary_event_id.as_deref(), Some("a_e"));
    assert_eq!(
        commits[0].usage.input_tokens,
        Some(1_800),
        "input usage aggregates every summarizer call"
    );
    assert_eq!(
        commits[0].usage.output_tokens,
        Some(64),
        "output usage aggregates every summarizer call"
    );
    assert_eq!(commits[0].provider_id, "mock");
    assert_eq!(commits[0].wire_model, "mock-model");
    let threshold = WINDOW * 8 / 10;
    assert!(
        commits[0].tokens_before >= threshold,
        "tokens_before {}",
        commits[0].tokens_before
    );
    assert_eq!(host.attempts(), 1);
    assert_eq!(host.retries(), 0);

    let captured = route.requests();
    assert_eq!(
        captured.len(),
        3,
        "two chunked summarizer calls plus the final request"
    );
    // The 8k window bounds each summarization request: an adaptive window/4 output cap.
    for call in &captured[..2] {
        assert_eq!(call.system, COMPACTION_SYSTEM_PROMPT);
        assert_eq!(call.max_tokens, Some(2_000), "adaptive window/4 cap");
        assert_request_fits(call, WINDOW);
    }
    let first_prompt = text_of(&captured[0].messages[0]);
    let first_chunk = conversation_body(&first_prompt);
    assert!(
        first_chunk.contains(&filler(200)),
        "the first chunk summarizes the head of the prefix"
    );
    assert!(!first_chunk.contains("[Assistant]: noted"));

    let second_prompt = text_of(&captured[1].messages[0]);
    assert!(
        second_prompt
            .starts_with("<previous-summary>\n## Goal\nfirst chunk\n</previous-summary>\n\n"),
        "the second chunk builds on the first summary: {second_prompt}"
    );
    let second_chunk = conversation_body(&second_prompt);
    assert!(
        !second_chunk.contains("[User]:"),
        "the second chunk continues the oversized message"
    );
    assert!(second_chunk.contains("[Assistant]: noted"));

    assert_eq!(captured[2].system, "be helpful");
    let projected = rendered(&captured[2].messages);
    assert!(projected[0].contains(summary));
    assert!(projected[1].contains("what changed?"));
    assert!(
        !projected.iter().any(|text| text.contains(&filler(64))),
        "summarized prefix leaked"
    );
}

#[tokio::test]
async fn run_compaction_splits_long_transcript_and_carries_previous_summary() {
    let route = ScriptedRoute::new(vec![
        Reply::summary("## Goal\nfirst chunk"),
        Reply::summary("## Goal\nfull handoff"),
    ]);
    let host = MockHost::new(Arc::clone(&route), Some(WINDOW));
    let mut events = turn_at(0, "a", "open the report", "noted");
    events.extend(turn_at(4, "b", &filler(11_500), "still working"));
    events.push(user_event(9, "u3", "final question"));

    let run = run_compaction(
        &host,
        route.as_ref(),
        &events,
        "thread_1",
        "ses_1",
        CompactionTrigger::Threshold,
        7_200,
        TIMEOUT,
    )
    .await
    .expect("compaction");

    let captured = route.requests();
    match run {
        CompactionRun::Summarized {
            summary,
            usage,
            plan,
        } => {
            assert_eq!(summary, "## Goal\nfull handoff");
            assert_eq!(usage.input_tokens, Some(1_800));
            assert_eq!(usage.output_tokens, Some(64));
            assert_eq!(plan.boundary_seq, 8);
            assert!(plan.transcript.contains("open the report"));
            assert!(plan.transcript.contains("still working"));

            // Every chunk is a verbatim slice of the transcript and the chunks cover it whole.
            let chunks: Vec<String> = captured
                .iter()
                .map(|request| conversation_body(&text_of(&request.messages[0])).to_owned())
                .collect();
            assert!(
                chunks.len() > 1,
                "expected the transcript to span several summarizer calls, got {}",
                chunks.len()
            );
            let mut covered = 0_usize;
            for chunk in &chunks {
                assert!(!chunk.is_empty());
                assert!(
                    plan.transcript[covered..].starts_with(chunk.as_str()),
                    "chunk {:?} is not the next transcript slice",
                    &chunk[..chunk.len().min(24)]
                );
                covered += chunk.len();
                while plan.transcript[covered..].starts_with('\n') {
                    covered += 1;
                }
            }
            assert_eq!(covered, plan.transcript.len(), "chunks lost transcript");
            assert!(chunks[0].contains("open the report"));
            assert!(!chunks[0].contains("still working"));
            assert!(
                chunks
                    .last()
                    .expect("at least one chunk")
                    .contains("still working")
            );
            let filler_runs = chunks
                .iter()
                .filter(|chunk| chunk.contains(&filler(200)))
                .count();
            assert!(
                filler_runs > 1,
                "the oversized message is split across chunks, got {filler_runs}"
            );
        }
        other => panic!("expected summarized run, got {other:?}"),
    }

    for (index, request) in captured.iter().enumerate() {
        assert_eq!(request.system, COMPACTION_SYSTEM_PROMPT);
        assert!(request.tools.is_empty());
        assert_eq!(request.max_tokens, Some(2_000), "adaptive window/4 cap");
        assert_request_fits(request, WINDOW);
        let prompt = text_of(&request.messages[0]);
        if index == 0 {
            assert!(!prompt.contains("<previous-summary>"));
        } else {
            assert!(prompt.starts_with("<previous-summary>\n## Goal\n"));
        }
    }
    assert!(
        text_of(&captured[1].messages[0])
            .starts_with("<previous-summary>\n## Goal\nfirst chunk\n</previous-summary>\n\n"),
        "the carried summary must be the previous chunk's output"
    );
    assert!(host.commits().is_empty());
}

#[tokio::test]
async fn driver_completes_uncompacted_when_threshold_compaction_fails() {
    for retryable in [false, true] {
        let route = ScriptedRoute::new(vec![
            Reply::Fail(provider_failure("summarizer unavailable", retryable)),
            Reply::text("final answer"),
        ]);
        let host = MockHost::new(Arc::clone(&route), Some(WINDOW));
        // Crosses the 80% trigger while the uncompacted prompt still leaves the minimum
        // output room, so the driver is allowed to fall back to it.
        let mut events = turn_at(0, "a", &filler(10_800), "noted");
        events.push(user_event(5, "u2", "what changed?"));

        let step = completed(drive_step(&host, events).await);
        assert_eq!(step.output.texts, vec!["final answer".to_owned()]);
        assert!(
            host.commits().is_empty(),
            "a failed compaction commits no checkpoint"
        );
        assert_eq!(
            route.calls(),
            2,
            "failed summarizer call plus the uncompacted request"
        );
        assert_eq!(host.attempts(), 1);
        assert_eq!(
            host.retries(),
            0,
            "compaction failure is not an attempt retry"
        );

        let captured = route.requests();
        assert_eq!(captured[0].system, COMPACTION_SYSTEM_PROMPT);
        assert_eq!(captured[1].system, "be helpful");
        let projected = rendered(&captured[1].messages);
        assert!(
            projected[0].contains(&filler(64)),
            "the fallback keeps the uncompacted prefix verbatim"
        );
        assert!(
            !projected
                .iter()
                .any(|text| text.contains("# Conversation Summary")),
            "no summary is injected when compaction failed"
        );
        assert!(
            projected
                .last()
                .expect("tail message")
                .contains("what changed?")
        );

        // The fallback only runs because the uncompacted request still fits the window.
        let max_tokens = captured[1]
            .max_tokens
            .unwrap_or_else(|| panic!("the fitted request carries an output cap"));
        assert!(max_tokens >= MIN_FITTED_OUTPUT_TOKENS);
        assert_request_fits(&captured[1], WINDOW);
    }
}

#[tokio::test]
async fn driver_fails_when_threshold_compaction_fails_and_prompt_overflows() {
    let route = ScriptedRoute::new(vec![Reply::Fail(provider_failure(
        "summarizer unavailable",
        true,
    ))]);
    let host = MockHost::new(Arc::clone(&route), Some(WINDOW));
    let mut events = turn_at(0, "a", &filler(20_000), "noted");
    events.push(user_event(5, "u2", "what changed?"));

    let failure = failed(drive_step(&host, events).await);
    assert!(failure.failure.context_overflow, "{:?}", failure.failure);
    assert!(!failure.failure.retryable);
    assert!(
        failure.failure.message.contains("context window exhausted"),
        "{}",
        failure.failure.message
    );
    assert!(failure.attempt.is_none());
    assert!(host.commits().is_empty());
    assert_eq!(
        route.calls(),
        1,
        "the failed summarizer call is the only model request"
    );
    assert_eq!(host.attempts(), 0);
    assert_eq!(host.retries(), 0);
}

#[tokio::test]
async fn driver_fails_once_when_context_still_overflows_after_compaction() {
    let route = ScriptedRoute::new(vec![Reply::summary(&filler(2_000))]);
    let host = MockHost::new(Arc::clone(&route), Some(WINDOW));
    let mut events = turn_at(0, "a", "first question", "noted");
    // The newest turn, kept verbatim by the plan, alone exceeds the window.
    events.push(user_event(5, "u2", &filler(20_000)));

    let failure = failed(drive_step(&host, events).await);
    assert!(failure.failure.context_overflow, "{:?}", failure.failure);
    assert!(!failure.failure.retryable);
    assert!(failure.attempt.is_none());

    // Anti-loop: one compaction, one summarization call, no second attempt.
    let commits = host.commits();
    assert_eq!(commits.len(), 1);
    assert_eq!(commits[0].trigger, CompactionTrigger::Threshold);
    assert_eq!(route.calls(), 1);
    assert_eq!(host.attempts(), 0);
}

#[tokio::test]
async fn driver_compacts_on_provider_context_overflow_and_retries() {
    let summary = "## Goal\nkeep going";
    let route = ScriptedRoute::new(vec![
        Reply::overflow(),
        Reply::summary(summary),
        Reply::text("recovered"),
    ]);
    let host = MockHost::new(Arc::clone(&route), None);
    let mut events = turn_at(0, "a", "first question", "noted");
    events.push(user_event(5, "u2", "second question"));

    let step = completed(drive_step(&host, events).await);
    assert_eq!(step.output.texts, vec!["recovered".to_owned()]);

    let commits = host.commits();
    assert_eq!(commits.len(), 1);
    assert_eq!(commits[0].trigger, CompactionTrigger::ContextOverflow);
    assert_eq!(commits[0].summary, summary);
    assert_eq!(commits[0].boundary_seq, 4);
    assert_eq!(commits[0].usage.output_tokens, Some(32));
    assert_eq!(host.retries(), 1);
    assert_eq!(host.attempts(), 2);

    let captured = route.requests();
    assert_eq!(captured.len(), 3);
    assert_eq!(captured[0].system, "be helpful");
    assert_eq!(captured[1].system, COMPACTION_SYSTEM_PROMPT);
    let projected = rendered(&captured[2].messages);
    assert!(projected[0].contains(summary));
    assert!(projected[1].contains("second question"));
    assert!(!projected.iter().any(|text| text.contains("first question")));
}

#[tokio::test]
async fn driver_reports_overflow_when_compaction_is_not_applicable() {
    let route = ScriptedRoute::new(vec![Reply::overflow()]);
    let host = MockHost::new(Arc::clone(&route), None);
    let events = vec![user_event(1, "u1", "only turn")];

    let failure = failed(drive_step(&host, events).await);
    assert!(failure.failure.context_overflow);
    assert_eq!(failure.failure.message, "prompt is too long");
    assert!(host.commits().is_empty());
    assert_eq!(route.calls(), 1);
    assert_eq!(host.retries(), 0);
}
