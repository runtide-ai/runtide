// SPDX-License-Identifier: Apache-2.0

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{Value, json};

use super::enabled;
use crate::StoredEvent;
use crate::events::RUNTIDE_THINKING_EVENT_TYPE;
use crate::local_runner::{InMemoryHost, RunOutcome};
use crate::model::{
    AssistantContentPart, FinishDetails, FinishEvent, FinishReason, ModelEventStream,
    ModelStreamEvent, ModelUsage, ReasoningDeltaEvent, ReasoningEndEvent, ReasoningStartEvent,
    TextDeltaEvent, TextEndEvent, TextStartEvent,
};
use crate::provider::{ModelProviderRoute, ModelRequest, ProviderFailure};
use crate::thinking::ThinkingContentPolicy;

#[cfg(feature = "local-runner")]
enum Step {
    Events(Vec<ModelStreamEvent>),
    FinishAfter(Vec<ModelStreamEvent>),
    Fail(ProviderFailure),
}

#[cfg(feature = "local-runner")]
struct QueueRoute {
    steps: Mutex<VecDeque<Step>>,
    calls: AtomicUsize,
}

#[cfg(feature = "local-runner")]
impl QueueRoute {
    fn new(steps: Vec<Step>) -> Arc<Self> {
        Arc::new(Self {
            steps: Mutex::new(steps.into()),
            calls: AtomicUsize::new(0),
        })
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[cfg(feature = "local-runner")]
#[async_trait]
impl ModelProviderRoute for QueueRoute {
    fn provider_id(&self) -> &str {
        "mock"
    }

    fn route(&self) -> &str {
        "mock://thinking"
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
            .expect("steps")
            .pop_front()
            .ok_or_else(|| ProviderFailure {
                message: "scripted route exhausted".to_owned(),
                retryable: false,
                retry_after: None,
                error_type: "model_request_failed_error".to_owned(),
                context_overflow: false,
            })?;
        match step {
            Step::Fail(failure) => Err(failure),
            Step::Events(events) => Ok(ModelEventStream::new(futures_util::stream::iter(
                events.into_iter().map(Ok),
            ))),
            Step::FinishAfter(mut events) => {
                events.push(finish_event());
                Ok(ModelEventStream::new(futures_util::stream::iter(
                    events.into_iter().map(Ok),
                )))
            }
        }
    }
}

#[cfg(feature = "local-runner")]
fn finish_event() -> ModelStreamEvent {
    ModelStreamEvent::Finish(FinishEvent {
        finish: FinishDetails::new(FinishReason::Stop),
        usage: Some(ModelUsage {
            input_tokens: Some(10),
            output_tokens: Some(4),
            ..Default::default()
        }),
        message: None,
        native: None,
    })
}

#[cfg(feature = "local-runner")]
fn reasoning_block(id: &str, chunks: &[&str], native: Option<Value>) -> Vec<ModelStreamEvent> {
    let mut events = vec![ModelStreamEvent::ReasoningStart(ReasoningStartEvent {
        id: id.to_owned(),
        native,
    })];
    events.extend(chunks.iter().map(|chunk| {
        ModelStreamEvent::ReasoningDelta(ReasoningDeltaEvent {
            id: id.to_owned(),
            text: (*chunk).to_owned(),
            native: None,
        })
    }));
    events.push(ModelStreamEvent::ReasoningEnd(ReasoningEndEvent {
        id: id.to_owned(),
        text: None,
        native: None,
    }));
    events
}

#[cfg(feature = "local-runner")]
fn reasoning_with_final(id: &str, chunks: &[&str], final_text: &str) -> Vec<ModelStreamEvent> {
    let mut events = reasoning_block(id, chunks, None);
    if let Some(ModelStreamEvent::ReasoningEnd(end)) = events.last_mut() {
        end.text = Some(final_text.to_owned());
    }
    events
}

#[cfg(feature = "local-runner")]
fn text_block(id: &str, text: &str) -> Vec<ModelStreamEvent> {
    vec![
        ModelStreamEvent::TextStart(TextStartEvent {
            id: id.to_owned(),
            native: None,
        }),
        ModelStreamEvent::TextDelta(TextDeltaEvent {
            id: id.to_owned(),
            text: text.to_owned(),
            native: None,
        }),
        ModelStreamEvent::TextEnd(TextEndEvent {
            id: id.to_owned(),
            text: None,
            native: None,
        }),
    ]
}

#[cfg(feature = "local-runner")]
fn frames(
    receiver: &mut tokio::sync::broadcast::Receiver<crate::local_runner::PreviewFrame>,
) -> Vec<(String, Value)> {
    let mut out = Vec::new();
    while let Ok(frame) = receiver.try_recv() {
        out.push((frame.event, frame.data));
    }
    out
}

#[cfg(feature = "local-runner")]
fn extension_preview(frames: &[(String, Value)]) -> (Vec<&str>, Vec<(&str, &str)>) {
    let starts = frames
        .iter()
        .filter(|(event, data)| {
            event == "event_start" && data["event"]["type"] == RUNTIDE_THINKING_EVENT_TYPE
        })
        .filter_map(|(_, data)| data["event"]["id"].as_str())
        .collect();
    let deltas = frames
        .iter()
        .filter(|(event, data)| {
            event == "event_delta" && data["delta"]["content"]["type"] == "thinking"
        })
        .filter_map(|(_, data)| {
            Some((
                data["event_id"].as_str()?,
                data["delta"]["content"]["text"].as_str()?,
            ))
        })
        .collect();
    (starts, deltas)
}

#[cfg(feature = "local-runner")]
fn only_event<'a>(events: &'a [StoredEvent], event_type: &str) -> Vec<&'a StoredEvent> {
    events
        .iter()
        .filter(|event| event.event_type == event_type)
        .collect()
}

#[cfg(feature = "local-runner")]
fn event_position(events: &[StoredEvent], event_type: &str) -> usize {
    events
        .iter()
        .position(|event| event.event_type == event_type)
        .unwrap_or_else(|| panic!("no {event_type} event: {events:?}"))
}

#[cfg(feature = "local-runner")]
fn snapshot() -> Value {
    json!({"system": "be helpful", "tools": []})
}

#[cfg(feature = "local-runner")]
struct Silent;

#[cfg(feature = "local-runner")]
#[async_trait]
impl crate::local_runner::ToolExecutor for Silent {
    async fn execute(
        &self,
        _call: &crate::provider::ToolCallOutput,
    ) -> crate::local_runner::ToolExecutionResult {
        crate::local_runner::ToolExecutionResult::success("unused")
    }
}

#[cfg(feature = "local-runner")]
fn silent_runner(host: Arc<InMemoryHost>) -> crate::local_runner::AgentRunner {
    crate::local_runner::AgentRunner::new(
        host,
        Arc::new(Silent) as Arc<dyn crate::local_runner::ToolExecutor>,
    )
}

#[cfg(feature = "local-runner")]
async fn run_with_policy(
    steps: Vec<Step>,
    policy: ThinkingContentPolicy,
) -> (Arc<InMemoryHost>, Vec<(String, Value)>, RunOutcome) {
    let route = QueueRoute::new(steps);
    let host = Arc::new(
        InMemoryHost::new(Arc::clone(&route) as Arc<dyn ModelProviderRoute>)
            .with_thinking_content_policy(policy),
    );
    let mut previews = host.subscribe_previews();
    let outcome = silent_runner(Arc::clone(&host))
        .run(snapshot(), "thread_1", "explain")
        .await
        .expect("run");
    (host, frames(&mut previews), outcome)
}

#[cfg(feature = "local-runner")]
#[tokio::test]
async fn native_extension_commits_in_block_order_and_reuses_preview_ids() {
    let mut events = reasoning_block(
        "r0",
        &["first ", "block"],
        Some(json!({"anthropic": {"signature": "sig-secret"}})),
    );
    events.extend(reasoning_block("r1", &["second block"], None));
    events.extend(reasoning_block(
        "opaque",
        &[],
        Some(json!({"signature": "opaque-secret"})),
    ));
    events.extend(text_block("t0", "answer"));
    let (host, frames, outcome) =
        run_with_policy(vec![Step::FinishAfter(events)], enabled(1024)).await;
    assert!(matches!(
        outcome,
        RunOutcome::Completed {
            final_message: Some(_)
        }
    ));
    let extension_starts: Vec<&Value> = frames
        .iter()
        .filter(|(event, data)| {
            event == "event_start" && data["event"]["type"] == RUNTIDE_THINKING_EVENT_TYPE
        })
        .map(|(_, data)| data)
        .collect();
    assert_eq!(extension_starts.len(), 2, "{frames:?}");
    let extension_ids: Vec<&str> = extension_starts
        .iter()
        .map(|data| data["event"]["id"].as_str().expect("event id"))
        .collect();

    let events = host.events();
    let thinking_events = only_event(&events, RUNTIDE_THINKING_EVENT_TYPE);
    assert_eq!(thinking_events.len(), 2, "{events:?}");
    assert_eq!(thinking_events[0].data["text"], "first block");
    assert_eq!(thinking_events[1].data["text"], "second block");
    assert_eq!(thinking_events[0].id, extension_ids[0]);
    assert_eq!(thinking_events[1].id, extension_ids[1]);
    assert_eq!(thinking_events[0].data["truncated"], false);
    assert_eq!(thinking_events[1].data["truncated"], false);
    let first = event_position(&events, "agent.thinking");
    let second = event_position(&events, RUNTIDE_THINKING_EVENT_TYPE);
    let message = event_position(&events, "agent.message");
    assert!(
        first < second && second < message,
        "{:?}",
        events.iter().map(|e| &e.event_type).collect::<Vec<_>>()
    );
    let serialized: String = events
        .iter()
        .map(|event| event.data.to_string())
        .collect::<Vec<_>>()
        .join("\n");
    for leaked in ["sig-secret", "opaque-secret"] {
        assert!(
            !serialized.contains(leaked),
            "{leaked} leaked in {serialized}"
        );
    }

    let thinking_id = only_event(&events, "agent.thinking")[0].id.clone();
    assert!(
        frames
            .iter()
            .filter(
                |(event, data)| event == "event_delta" && data["event_id"] == thinking_id.as_str()
            )
            .count()
            == 0,
        "official agent.thinking previews stay start-only: {frames:?}"
    );
    let extension_deltas: Vec<&Value> = frames
        .iter()
        .filter(|(event, data)| {
            event == "event_delta"
                && extension_ids.contains(&data["event_id"].as_str().expect("delta id"))
        })
        .map(|(_, data)| data)
        .collect();
    assert_eq!(extension_deltas.len(), 3, "{frames:?}");
    assert_eq!(extension_deltas[0]["delta"]["content"]["type"], "thinking");
    assert_eq!(extension_deltas[0]["delta"]["content"]["text"], "first ");
    assert_eq!(extension_deltas[1]["delta"]["content"]["text"], "block");
    assert_eq!(extension_deltas[1]["delta"]["index"], 0);
    assert!(
        extension_deltas
            .iter()
            .all(|data| data["delta"]["content"].get("truncated").is_none())
    );

    let start = only_event(&events, "span.model_request_start")[0].clone();
    let attempt = host.attempts();
    let provider = attempt[&start.id]
        .message
        .as_ref()
        .expect("provider message");
    assert!(matches!(
        &provider.content[0],
        AssistantContentPart::Reasoning(reasoning)
            if reasoning.text == "first block"
                && reasoning.native == Some(json!({"anthropic": {"signature": "sig-secret"}}))
    ));
}

#[cfg(feature = "local-runner")]
#[tokio::test]
async fn native_thinking_only_step_truncates_utf8_and_ends_turn() {
    let mut step_events = reasoning_block("r0", &["éé", "éé"], None);
    step_events.push(ModelStreamEvent::ReasoningStart(ReasoningStartEvent {
        id: "r1".to_owned(),
        native: None,
    }));
    step_events.push(ModelStreamEvent::ReasoningDelta(ReasoningDeltaEvent {
        id: "r1".to_owned(),
        text: "incomplete".to_owned(),
        native: None,
    }));
    let (host, frames, outcome) =
        run_with_policy(vec![Step::FinishAfter(step_events)], enabled(4)).await;
    assert_eq!(
        outcome,
        RunOutcome::Completed {
            final_message: None
        }
    );

    let events = host.events();
    assert!(
        !events
            .iter()
            .any(|event| event.event_type == "agent.message")
    );
    let extension = only_event(&events, RUNTIDE_THINKING_EVENT_TYPE);
    assert_eq!(extension.len(), 1, "{events:?}");
    assert_eq!(extension[0].data["text"], "éé");
    assert_eq!(extension[0].data["truncated"], true);
    assert!(only_event(&events, "agent.thinking").len() == 1);
    assert!(
        !events
            .iter()
            .any(|event| event.data.to_string().contains("incomplete")),
        "incomplete reasoning blocks must not become canonical events: {events:?}"
    );

    let id = extension[0].id.as_str();
    let (starts, deltas) = extension_preview(&frames);
    assert_eq!(starts.first(), Some(&id));
    let own: Vec<(&str, &str)> = deltas
        .into_iter()
        .filter(|(event_id, _)| *event_id == id)
        .collect();
    assert_eq!(
        own,
        [(id, "éé")],
        "deltas stop at the byte limit: {frames:?}"
    );
}

#[cfg(feature = "local-runner")]
#[tokio::test]
async fn disabled_policy_emits_no_extension_events_or_previews() {
    let mut events = reasoning_block("r0", &["hidden reasoning"], None);
    events.extend(text_block("t0", "answer"));
    let (host, frames, _) = run_with_policy(
        vec![Step::FinishAfter(events)],
        ThinkingContentPolicy::default(),
    )
    .await;

    let events = host.events();
    assert!(only_event(&events, RUNTIDE_THINKING_EVENT_TYPE).is_empty());
    assert!(
        frames
            .iter()
            .all(|(_, data)| data.to_string().find(RUNTIDE_THINKING_EVENT_TYPE).is_none()),
        "{frames:?}"
    );
    let thinking_id = only_event(&events, "agent.thinking")[0].id.clone();
    assert!(
        frames
            .iter()
            .all(|(event, data)| !(event == "event_delta"
                && data["event_id"] == thinking_id.as_str())),
        "{frames:?}"
    );
}

#[cfg(feature = "local-runner")]
#[tokio::test]
async fn failed_attempt_previews_do_not_become_canonical_and_retry_only_commits_success() {
    let failed = reasoning_block("r0", &["partial reasoning"], None);
    let success = reasoning_block("r0", &["final reasoning"], None);
    let route = QueueRoute::new(vec![Step::Events(failed), Step::FinishAfter(success)]);
    let host = Arc::new(
        InMemoryHost::new(Arc::clone(&route) as Arc<dyn ModelProviderRoute>)
            .with_thinking_content_policy(enabled(1024)),
    );
    let mut previews = host.subscribe_previews();
    let runner = silent_runner(host.clone());
    let outcome = runner
        .run(snapshot(), "thread_1", "hello")
        .await
        .expect("run");
    assert_eq!(
        outcome,
        RunOutcome::Completed {
            final_message: None
        }
    );
    assert_eq!(route.calls(), 2);

    let frames = frames(&mut previews);
    assert!(
        frames
            .iter()
            .any(|(_, data)| data.to_string().contains("partial reasoning")),
        "the failed attempt may emit ephemeral previews: {frames:?}"
    );
    let events = host.events();
    let extension = only_event(&events, RUNTIDE_THINKING_EVENT_TYPE);
    assert_eq!(extension.len(), 1, "{events:?}");
    assert_eq!(extension[0].data["text"], "final reasoning");
    assert!(
        !events
            .iter()
            .any(|event| event.data.to_string().contains("partial reasoning")),
        "failed attempt reasoning must not be persisted"
    );
}

#[cfg(feature = "local-runner")]
#[tokio::test]
async fn saturated_preview_subscriber_does_not_block_commit() {
    let chunks: Vec<&str> = std::iter::repeat_n("x", 100).collect();
    let route = QueueRoute::new(vec![Step::FinishAfter(reasoning_block(
        "r0", &chunks, None,
    ))]);
    let host = Arc::new(
        InMemoryHost::new(Arc::clone(&route) as Arc<dyn ModelProviderRoute>)
            .with_thinking_content_policy(enabled(4096)),
    );
    // Hold a preview receiver without reading it; broadcast fan-out must drop/lag instead
    // of applying backpressure to the provider stream or canonical commit.
    let _slow = host.subscribe_previews();
    let runner = silent_runner(host.clone());
    let outcome = runner
        .run(snapshot(), "thread_1", "stream")
        .await
        .expect("run");
    assert_eq!(
        outcome,
        RunOutcome::Completed {
            final_message: None
        }
    );
    let events = host.events();
    let extension = only_event(&events, RUNTIDE_THINKING_EVENT_TYPE);
    assert_eq!(
        extension.len(),
        1,
        "one canonical event per completed block"
    );
    assert_eq!(extension[0].data["text"].as_str().expect("text").len(), 100);
    assert_eq!(extension[0].data["truncated"], false);
}

#[cfg(feature = "local-runner")]
#[tokio::test]
async fn terminal_failure_emits_no_canonical_extension() {
    use crate::driver::{DriverStepOutcome, HarnessDriver};
    use crate::native::NativeHarnessDriver;

    let route = QueueRoute::new(vec![Step::Fail(ProviderFailure {
        message: "boom".to_owned(),
        retryable: false,
        retry_after: None,
        error_type: "model_request_failed_error".to_owned(),
        context_overflow: false,
    })]);
    let host = Arc::new(
        InMemoryHost::new(Arc::clone(&route) as Arc<dyn ModelProviderRoute>)
            .with_thinking_content_policy(enabled(1024)),
    );
    let input = crate::tests::native_retry::step_input(vec![crate::tests::compaction::user_event(
        1, "u1", "hello",
    )]);
    let outcome = NativeHarnessDriver::default()
        .execute_step(host.as_ref(), &input)
        .await
        .expect("step");
    assert!(matches!(outcome, DriverStepOutcome::Failed(_)));
    assert!(
        only_event(&host.events(), RUNTIDE_THINKING_EVENT_TYPE).is_empty(),
        "{:?}",
        host.events()
    );
}

// Native/local-runner `ReasoningEnd` carries an optional authoritative final
// text override. ACP has no final-text override event: its readable blocks
// complete from accumulated thought chunks at prompt finish (see ACP tests).
#[cfg(feature = "local-runner")]
#[tokio::test]
async fn reasoning_end_authoritative_text_overrides_preview_deltas() {
    let step = reasoning_with_final("r0", &["partial"], "authoritative final");
    let (host, frames, outcome) =
        run_with_policy(vec![Step::FinishAfter(step)], enabled(1024)).await;
    assert_eq!(
        outcome,
        RunOutcome::Completed {
            final_message: None
        }
    );
    let events = host.events();
    let thinking = only_event(&events, RUNTIDE_THINKING_EVENT_TYPE);
    assert_eq!(thinking.len(), 1, "{events:?}");
    assert_eq!(thinking[0].data["text"], "authoritative final");
    let id = thinking[0].id.as_str();
    let (starts, deltas) = extension_preview(&frames);
    assert_eq!(starts, [id]);
    assert_eq!(deltas, [(id, "partial")], "preview stays incremental");
    assert_ne!(thinking[0].data["text"], "partial");
}

#[cfg(feature = "local-runner")]
#[tokio::test]
async fn reasoning_end_without_deltas_starts_preview_from_final_text() {
    let step = reasoning_with_final("r0", &[], "first read final");
    let (host, frames, outcome) =
        run_with_policy(vec![Step::FinishAfter(step)], enabled(1024)).await;
    assert_eq!(
        outcome,
        RunOutcome::Completed {
            final_message: None
        }
    );
    let events = host.events();
    let thinking = only_event(&events, RUNTIDE_THINKING_EVENT_TYPE);
    assert_eq!(thinking.len(), 1, "{events:?}");
    assert_eq!(thinking[0].data["text"], "first read final");
    let id = thinking[0].id.as_str();
    let (starts, deltas) = extension_preview(&frames);
    assert_eq!(starts, [id], "first readable text emits the preview start");
    assert_eq!(deltas, [(id, "first read final")]);
}
