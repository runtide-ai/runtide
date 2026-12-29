// SPDX-License-Identifier: Apache-2.0

//! Runaway tool-loop guard thresholds and native driver integration.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::stream;
use serde_json::{Value, json};

use super::event;
use crate::StoredEvent;
use crate::context::AttemptState;
use crate::driver::{
    AttemptStartOutcome, DriverAttemptRef, DriverAttemptRetry, DriverAttemptStart, DriverError,
    DriverStepInput, DriverStepOutcome, HarnessDriver, HarnessHost,
};
use crate::loop_guard::{LoopGuardConfig, LoopGuardDecision, evaluate, evaluate_for_thread};
use crate::manifest::AttemptManifest;
use crate::model::{
    FinishDetails, FinishEvent, FinishReason, Message, ModelEventStream, ModelStreamEvent,
};
use crate::native::NativeHarnessDriver;
use crate::provider::{ModelProviderRoute, ModelRequest, ProviderFailure};

#[derive(Clone)]
struct Call {
    event_type: &'static str,
    name: &'static str,
    input: Value,
    result_type: &'static str,
    result_key: &'static str,
    is_error: bool,
}

impl Call {
    fn bash(input: Value) -> Self {
        Self {
            event_type: "agent.tool_use",
            name: "bash",
            input,
            result_type: "agent.tool_result",
            result_key: "tool_use_id",
            is_error: false,
        }
    }

    fn custom(name: &'static str, input: Value) -> Self {
        Self {
            event_type: "agent.custom_tool_use",
            name,
            input,
            result_type: "user.custom_tool_result",
            result_key: "custom_tool_use_id",
            is_error: false,
        }
    }

    fn mcp(name: &'static str, input: Value) -> Self {
        Self {
            event_type: "agent.mcp_tool_use",
            name,
            input,
            result_type: "agent.mcp_tool_result",
            result_key: "mcp_tool_use_id",
            is_error: false,
        }
    }
}

/// One model-request round of tool calls with committed results.
fn round(seq: &mut i64, calls: &[Call]) -> Vec<StoredEvent> {
    let mut events = vec![event(
        *seq,
        &format!("s{seq}"),
        "span.model_request_start",
        json!({"type": "span.model_request_start"}),
    )];
    *seq += 1;
    let mut pending = Vec::new();
    for call in calls {
        let id = format!("t{seq}");
        let mut data = json!({"name": call.name, "input": call.input});
        if call.event_type == "agent.mcp_tool_use" {
            data["mcp_server_name"] = json!("docs");
        }
        events.push(event(*seq, &id, call.event_type, data));
        pending.push((id, call));
        *seq += 1;
    }
    events.push(event(
        *seq,
        &format!("e{seq}"),
        "span.model_request_end",
        json!({"type": "span.model_request_end", "model_request_start_id": format!("s{}", *seq - pending.len() as i64 - 1), "is_error": false}),
    ));
    *seq += 1;
    for (id, call) in pending {
        let mut data = json!({
            "content": [{"type": "text", "text": if call.is_error { "boom" } else { "ok" }}],
            "is_error": call.is_error,
        });
        data[call.result_key] = json!(id);
        events.push(event(*seq, &format!("r{seq}"), call.result_type, data));
        *seq += 1;
    }
    events
}

fn rounds(calls_per_round: &[Vec<Call>]) -> Vec<StoredEvent> {
    let mut seq = 1i64;
    let mut events = Vec::new();
    for calls in calls_per_round {
        events.extend(round(&mut seq, calls));
    }
    events
}

fn bash_repeat(input: Value) -> Vec<Call> {
    vec![Call::bash(input)]
}

fn errored_round(n: i64) -> Vec<Call> {
    let mut call = Call::bash(json!({"command": format!("attempt-{n}")}));
    call.is_error = true;
    vec![call]
}

fn error_rounds(count: usize) -> Vec<Vec<Call>> {
    (0..count).map(|n| errored_round(n as i64)).collect()
}

#[test]
fn identical_repeats_soft_hint_then_hard_stop() {
    let config = LoopGuardConfig::default();
    let same = || bash_repeat(json!({"command": "cargo test"}));
    assert_eq!(
        evaluate(&rounds(&[same()]), &config),
        LoopGuardDecision::Allow,
        "one repeat is legal"
    );
    assert_eq!(
        evaluate(&rounds(&[same(), same()]), &config),
        LoopGuardDecision::Allow,
        "two identical calls remain legal"
    );
    let soft = evaluate(&rounds(&[same(), same(), same()]), &config);
    match &soft {
        LoopGuardDecision::Soft { reason } => {
            assert!(reason.contains("bash"), "{reason}");
            assert!(reason.contains("3"), "{reason}");
        }
        other => panic!("expected soft, got {other:?}"),
    }
    let hard = evaluate(&rounds(&[same(), same(), same(), same(), same()]), &config);
    assert!(matches!(hard, LoopGuardDecision::Stop { .. }), "{hard:?}");
}

#[test]
fn differing_arguments_and_alternating_tools_reset_streaks() {
    let config = LoopGuardConfig::default();
    let events = rounds(&[
        bash_repeat(json!({"command": "a"})),
        bash_repeat(json!({"command": "a"})),
        bash_repeat(json!({"command": "b"})),
        bash_repeat(json!({"command": "a"})),
        bash_repeat(json!({"command": "a"})),
    ]);
    assert_eq!(evaluate(&events, &config), LoopGuardDecision::Allow);

    let alternating = rounds(&[
        vec![Call::bash(json!({"command": "x"}))],
        vec![Call::custom("lookup", json!({"q": "x"}))],
        vec![Call::bash(json!({"command": "x"}))],
        vec![Call::custom("lookup", json!({"q": "x"}))],
        vec![Call::bash(json!({"command": "x"}))],
    ]);
    assert_eq!(evaluate(&alternating, &config), LoopGuardDecision::Allow);
}

#[test]
fn json_key_order_is_canonicalized_in_signatures() {
    let config = LoopGuardConfig::default();
    let events = rounds(&[
        bash_repeat(json!({"a": 1, "b": 2})),
        bash_repeat(json!({"b": 2, "a": 1})),
        bash_repeat(json!({"a": 1, "b": 2})),
    ]);
    match evaluate(&events, &config) {
        LoopGuardDecision::Soft { reason } => assert!(reason.contains("bash")),
        other => panic!("key order must not reset the streak, got {other:?}"),
    }
}

#[test]
fn custom_and_mcp_tools_use_their_canonical_names() {
    let config = LoopGuardConfig::default();
    let custom = rounds(&[
        vec![Call::custom("lookup", json!({}))],
        vec![Call::custom("lookup", json!({}))],
        vec![Call::custom("lookup", json!({}))],
    ]);
    match evaluate(&custom, &config) {
        LoopGuardDecision::Soft { reason } => assert!(reason.contains("lookup"), "{reason}"),
        other => panic!("expected soft, got {other:?}"),
    }

    let mcp = rounds(
        &(0..5)
            .map(|_| vec![Call::mcp("search", json!({"q": "x"}))])
            .collect::<Vec<_>>(),
    );
    match evaluate(&mcp, &config) {
        LoopGuardDecision::Stop { reason } => {
            assert!(reason.contains("docs_search"), "{reason}");
        }
        other => panic!("expected stop, got {other:?}"),
    }
}

#[test]
fn all_error_rounds_soft_then_stop() {
    let config = LoopGuardConfig::default();
    for count in 1..=4 {
        assert_eq!(
            evaluate(&rounds(&error_rounds(count)), &config),
            LoopGuardDecision::Allow,
            "{count} error rounds are tolerable"
        );
    }
    let soft = evaluate(&rounds(&error_rounds(5)), &config);
    match &soft {
        LoopGuardDecision::Soft { reason } => {
            assert!(reason.contains("failed"), "{reason}");
        }
        other => panic!("expected soft, got {other:?}"),
    }
    assert!(matches!(
        evaluate(&rounds(&error_rounds(7)), &config),
        LoopGuardDecision::Stop { .. }
    ));
}

#[test]
fn a_success_or_empty_round_resets_the_error_streak() {
    let config = LoopGuardConfig::default();
    let mut rounds_with_success = error_rounds(3);
    let mut successful = Call::bash(json!({"command": "attempt-fixed"}));
    successful.is_error = false;
    rounds_with_success.push(vec![successful]);
    rounds_with_success.extend(error_rounds(3));
    assert_eq!(
        evaluate(&rounds(&rounds_with_success), &config),
        LoopGuardDecision::Allow,
        "one successful round resets the streak"
    );

    let mut with_empty = error_rounds(6);
    with_empty.push(Vec::new());
    assert_eq!(
        evaluate(&rounds(&with_empty), &config),
        LoopGuardDecision::Allow,
        "a round with no calls resets the streak"
    );
}

#[test]
fn custom_thresholds_are_respected() {
    let config = LoopGuardConfig {
        repeat_soft: 2,
        repeat_hard: 4,
        error_rounds_soft: 3,
        error_rounds_hard: 6,
    };
    let same = || bash_repeat(json!({"command": "ls"}));
    assert_eq!(
        evaluate(&rounds(&[same()]), &config),
        LoopGuardDecision::Allow
    );
    assert!(matches!(
        evaluate(&rounds(&[same(), same()]), &config),
        LoopGuardDecision::Soft { .. }
    ));
    assert!(matches!(
        evaluate(&rounds(&[same(), same(), same(), same()]), &config),
        LoopGuardDecision::Stop { .. }
    ));
    assert!(matches!(
        evaluate(&rounds(&error_rounds(3)), &config),
        LoopGuardDecision::Soft { .. }
    ));
    assert_eq!(
        evaluate(&rounds(&error_rounds(2)), &config),
        LoopGuardDecision::Allow
    );
}

#[test]
fn hint_only_exists_for_soft_decisions() {
    let hint = LoopGuardDecision::Soft {
        reason: "repeated identical tool call bash 3 times in a row".to_owned(),
    };
    let hint_text = hint.hint().expect("soft hint");
    assert!(hint_text.starts_with("Loop guard:"));
    assert!(hint_text.contains("repeated identical tool call bash"));
    assert!(hint_text.contains("Change your approach"));
    assert!(LoopGuardDecision::Allow.hint().is_none());
    assert!(
        LoopGuardDecision::Stop {
            reason: "done".to_owned()
        }
        .hint()
        .is_none()
    );
}

/// One committed round whose call/result events belong to `thread`.
/// The span-start boundary stays thread-agnostic so every scoped view sees
/// the same round boundaries, mirroring context projection.
fn tagged_round(seq: &mut i64, thread: &str, calls: &[Call]) -> Vec<StoredEvent> {
    let mut events = round(seq, calls);
    for event in &mut events {
        if event.event_type != "span.model_request_start" {
            event.thread_id = Some(thread.to_owned());
        }
    }
    events
}

#[test]
fn thread_scoped_evaluation_ignores_foreign_thread_streaks() {
    let call = || Call::bash(json!({"command": "ls"}));
    let mut seq = 1i64;
    let mut events = tagged_round(&mut seq, "thread-a", &[call(), call()]);
    events.extend(tagged_round(&mut seq, "thread-b", &[call()]));
    events.extend(tagged_round(&mut seq, "thread-b", &[call()]));
    events.extend(tagged_round(&mut seq, "thread-b", &[call()]));

    // thread-a's two identical calls stay below the soft threshold even though
    // thread-b has a three-call streak of the same signature in the slice.
    assert_eq!(
        evaluate_for_thread(&events, "thread-a", &LoopGuardConfig::default()),
        LoopGuardDecision::Allow
    );
    assert!(matches!(
        evaluate_for_thread(&events, "thread-b", &LoopGuardConfig::default()),
        LoopGuardDecision::Soft { .. }
    ));
    // Unscoped evaluation aggregates all threads: five consecutive identical
    // calls cross the default hard threshold.
    assert!(matches!(
        evaluate(&events, &LoopGuardConfig::default()),
        LoopGuardDecision::Stop { .. }
    ));
}

// ---------------------------------------------------------------------------
// NativeHarnessDriver integration

struct CapturingRoute {
    wire_model: &'static str,
    captured: std::sync::Mutex<Option<Arc<ModelRequest>>>,
}

impl CapturingRoute {
    fn new(wire_model: &'static str) -> Arc<Self> {
        Arc::new(Self {
            wire_model,
            captured: std::sync::Mutex::new(None),
        })
    }
}

#[async_trait]
impl ModelProviderRoute for CapturingRoute {
    fn provider_id(&self) -> &str {
        "mock"
    }

    fn route(&self) -> &str {
        "mock://loop-guard"
    }

    fn wire_model(&self) -> &str {
        self.wire_model
    }

    async fn stream(
        &self,
        request: Arc<ModelRequest>,
    ) -> Result<ModelEventStream, ProviderFailure> {
        *self.captured.lock().expect("capture lock") = Some(request);
        Ok(ModelEventStream::new(stream::iter(vec![Ok(
            ModelStreamEvent::Finish(FinishEvent {
                finish: FinishDetails::new(FinishReason::Stop),
                usage: None,
                message: None,
                native: None,
            }),
        )])))
    }
}

struct MockHost {
    route: Arc<dyn ModelProviderRoute>,
    begin_calls: AtomicUsize,
}

impl MockHost {
    fn new(route: Arc<dyn ModelProviderRoute>) -> Self {
        Self {
            route,
            begin_calls: AtomicUsize::new(0),
        }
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
        Duration::from_secs(1)
    }

    async fn emit_preview(&self, _event: &str, _data: Value) {}

    async fn begin_attempt(
        &self,
        start: DriverAttemptStart,
    ) -> Result<AttemptStartOutcome, DriverError> {
        let index = self.begin_calls.fetch_add(1, Ordering::SeqCst);
        Ok(AttemptStartOutcome::Started(DriverAttemptRef {
            start_id: format!("start_{index}"),
            attempt_id: format!("attempt_{index}"),
            provider_id: start.provider_id,
            wire_model: start.wire_model,
            manifest: json!({"system_hash": "test", "message_count": start.message_count}),
        }))
    }

    async fn record_attempt_retry(&self, _retry: DriverAttemptRetry) -> Result<(), DriverError> {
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
        agent_snapshot: Arc::new(
            json!({"model": "mock-model", "system": "", "tools": [{"type": "agent_toolset_20260401"}]}),
        ),
        events: Arc::new(events),
        attempts: Arc::new(HashMap::new()),
        discovered_mcp: Arc::new(BTreeMap::new()),
        mcp_exposure: crate::policy::McpExposurePlan::default(),
        memory_stores: Vec::new(),
        skills: Vec::new(),
        max_attempts: 1,
        step_timeout: Duration::from_secs(5),
    }
}

#[tokio::test]
async fn hard_stop_fails_the_step_without_starting_an_attempt() {
    let route = CapturingRoute::new("mock-model");
    let host = MockHost::new(Arc::clone(&route) as Arc<dyn ModelProviderRoute>);
    let same = || bash_repeat(json!({"command": "cargo test"}));
    let input = step_input(rounds(&[same(), same(), same(), same(), same()]));

    let outcome = NativeHarnessDriver::default()
        .execute_step(&host, &input)
        .await
        .expect("step");
    match outcome {
        DriverStepOutcome::Failed(failure) => {
            assert!(failure.attempt.is_none());
            assert!(!failure.failure.retryable);
            assert!(!failure.failure.context_overflow);
            assert!(
                failure.failure.message.contains("runaway tool loop"),
                "{}",
                failure.failure.message
            );
        }
        other => panic!("expected failed outcome, got {other:?}"),
    }
    assert_eq!(host.begin_calls.load(Ordering::SeqCst), 0);
    assert!(route.captured.lock().expect("lock").is_none());
}

#[tokio::test]
async fn soft_hint_is_injected_into_the_projected_request() {
    let route = CapturingRoute::new("mock-model");
    let host = MockHost::new(Arc::clone(&route) as Arc<dyn ModelProviderRoute>);
    let same = || bash_repeat(json!({"command": "cargo test"}));
    let input = step_input(rounds(&[same(), same(), same()]));

    let outcome = NativeHarnessDriver::default()
        .execute_step(&host, &input)
        .await
        .expect("step");
    assert!(
        matches!(outcome, DriverStepOutcome::Completed(_)),
        "expected completed outcome, got {outcome:?}"
    );
    assert_eq!(host.begin_calls.load(Ordering::SeqCst), 1);
    let captured = route
        .captured
        .lock()
        .expect("lock")
        .clone()
        .expect("request captured");
    let last = captured.messages.last().expect("hint message");
    match last {
        Message::User(user) => {
            let text = format!("{:?}", user.content);
            assert!(text.contains("Loop guard:"), "{text}");
        }
        other => panic!("expected trailing user hint, got {other:?}"),
    }
}

#[tokio::test]
async fn context_overflow_fails_before_begin_attempt() {
    let route = CapturingRoute::new("claude-haiku-4-5");
    let host = MockHost::new(Arc::clone(&route) as Arc<dyn ModelProviderRoute>);
    let events = vec![
        event(
            1,
            "s1",
            "span.model_request_start",
            json!({"type": "span.model_request_start"}),
        ),
        event(
            2,
            "e1",
            "span.model_request_end",
            json!({
                "type": "span.model_request_end",
                "model_request_start_id": "s1",
                "is_error": false,
                "model_usage": {"input_tokens": 199_500, "output_tokens": 100},
            }),
        ),
    ];
    let mut input = step_input(events);
    let catalog = crate::policy::ToolCatalog::from_snapshot(&input.agent_snapshot);
    Arc::make_mut(&mut input.attempts).insert(
        "s1".to_owned(),
        AttemptState {
            provider_id: "mock".to_owned(),
            wire_model: "claude-haiku-4-5".to_owned(),
            message: None,
            manifest: Some(AttemptManifest {
                system_sha256: Some(crate::manifest::system_sha256("")),
                tool_count: Some(catalog.tools.len()),
                tools_sha256: Some(crate::manifest::tools_sha256(&catalog.tools)),
            }),
        },
    );

    let outcome = NativeHarnessDriver::default()
        .execute_step(&host, &input)
        .await
        .expect("step");
    match outcome {
        DriverStepOutcome::Failed(failure) => {
            assert!(failure.attempt.is_none());
            assert!(!failure.failure.retryable);
            assert!(failure.failure.context_overflow);
            assert!(
                failure.failure.message.contains("context window exhausted"),
                "{}",
                failure.failure.message
            );
        }
        other => panic!("expected failed outcome, got {other:?}"),
    }
    assert_eq!(host.begin_calls.load(Ordering::SeqCst), 0);
}

#[test]
fn long_history_decisions_only_depend_on_trailing_rounds() {
    let config = LoopGuardConfig::default();
    let same = || bash_repeat(json!({"command": "cargo test"}));
    let history: Vec<Vec<Call>> = (0..1_500)
        .map(|n| bash_repeat(json!({"command": format!("step-{n}")})))
        .collect();
    assert_eq!(
        evaluate(&rounds(&history), &config),
        LoopGuardDecision::Allow
    );

    let mut soft = history.clone();
    soft.extend([same(), same(), same()]);
    assert!(matches!(
        evaluate(&rounds(&soft), &config),
        LoopGuardDecision::Soft { .. }
    ));

    let mut hard = history;
    hard.extend([same(), same(), same(), same(), same()]);
    assert!(matches!(
        evaluate(&rounds(&hard), &config),
        LoopGuardDecision::Stop { .. }
    ));

    let mut stale_streak: Vec<Vec<Call>> = (0..1_500).map(|_| same()).collect();
    stale_streak.push(bash_repeat(json!({"command": "fresh"})));
    assert_eq!(
        evaluate(&rounds(&stale_streak), &config),
        LoopGuardDecision::Allow,
        "a long expired streak outside the trailing window cannot trigger"
    );

    let mut seq = 1i64;
    let mut scoped = Vec::new();
    for n in 0..500 {
        let calls = bash_repeat(json!({"command": format!("a-{n}")}));
        scoped.extend(tagged_round(&mut seq, "thread-a", &calls));
    }
    let repeated_call = || Call::bash(json!({"command": "cargo test"}));
    for _ in 0..3 {
        scoped.extend(tagged_round(&mut seq, "thread-b", &[repeated_call()]));
    }
    assert_eq!(
        evaluate_for_thread(&scoped, "thread-a", &config),
        LoopGuardDecision::Allow
    );
    assert!(matches!(
        evaluate_for_thread(&scoped, "thread-b", &config),
        LoopGuardDecision::Soft { .. }
    ));
}
