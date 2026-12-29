// SPDX-License-Identifier: Apache-2.0

//! `native@1` streaming side of the local run: reasoning assembly into the `agent.thinking`
//! progress event, the preview event id shared with the persisted event, the canonical
//! `event_start`/`event_delta` preview frame shapes, and the sequence watermark a resumed run
//! continues from. Uses the step doubles in [`super::native_retry`].

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{Value, json};

use super::compaction::snapshot;
use super::native_retry::{SilentExecutor, scripted_route};
use super::support::ScriptedReply;
use crate::StoredEvent;
use crate::events;
use crate::local_runner::{
    AgentRunner, InMemoryHost, PreviewFrame, RunOutcome, ToolExecutionResult, ToolExecutor,
};
use crate::model::{
    AssistantContentPart, FinishDetails, FinishEvent, FinishReason, ModelEventStream,
    ModelStreamEvent, TextDeltaEvent, TextEndEvent, TextStartEvent, ToolCallEvent,
    ToolInputErrorEvent,
};
use crate::provider::{ModelProviderRoute, ModelRequest, ProviderFailure, ToolCallOutput};
use crate::{EventDraft, stored_event};
use tokio::sync::broadcast::Receiver;

mod end_only;

const THREAD: &str = "thread_1";

fn draft_event(seq: i64, draft: EventDraft) -> StoredEvent {
    stored_event(seq, draft.id, None, draft.event_type, draft.payload)
}

/// A completed turn whose sequences start at `first_seq`, standing in for a session log
/// that already carried earlier turns before it was summarized away.
fn persisted_turn(first_seq: i64) -> Vec<StoredEvent> {
    let timestamp = "2026-01-02T03:04:05.678Z";
    let start = events::model_request_start(timestamp);
    let start_id = start.id.clone();
    vec![
        draft_event(
            first_seq,
            events::user_message(&["first question".to_owned()], timestamp),
        ),
        draft_event(first_seq + 1, events::status_running(timestamp)),
        draft_event(first_seq + 2, start),
        draft_event(
            first_seq + 3,
            events::agent_message(&["first answer".to_owned()], timestamp),
        ),
        draft_event(
            first_seq + 4,
            events::model_request_end(
                &start_id,
                false,
                &json!({"input_tokens": 20, "output_tokens": 5}),
                timestamp,
            ),
        ),
        draft_event(
            first_seq + 5,
            events::status_idle(events::stop_reason("end_turn"), timestamp),
        ),
    ]
}

fn runner(host: Arc<InMemoryHost>) -> AgentRunner {
    AgentRunner::new(host, Arc::new(SilentExecutor) as Arc<dyn ToolExecutor>)
}

fn frames(previews: &mut Receiver<PreviewFrame>) -> Vec<(String, Value)> {
    let mut frames = Vec::new();
    while let Ok(frame) = previews.try_recv() {
        frames.push((frame.event, frame.data));
    }
    frames
}

/// The `event_start` preview frame that opened the given canonical event type.
fn start_frame<'a>(frames: &'a [(String, Value)], event_type: &str) -> &'a Value {
    frames
        .iter()
        .find(|(event, data)| event == "event_start" && data["event"]["type"] == event_type)
        .map(|(_, data)| data)
        .unwrap_or_else(|| panic!("no event_start frame for {event_type} in {frames:?}"))
}

fn preview_id_of(frames: &[(String, Value)], event_type: &str) -> Value {
    start_frame(frames, event_type)["event"]["id"].clone()
}

fn only(events: &[StoredEvent], event_type: &str) -> StoredEvent {
    events
        .iter()
        .find(|event| event.event_type == event_type)
        .unwrap_or_else(|| panic!("no {event_type} event"))
        .clone()
}

fn position(events: &[StoredEvent], event_type: &str) -> usize {
    events
        .iter()
        .position(|event| event.event_type == event_type)
        .unwrap_or_else(|| panic!("no {event_type} event"))
}

#[tokio::test]
async fn reasoning_stream_persists_agent_thinking_with_the_preview_event_id() {
    let route = scripted_route(vec![ScriptedReply::reasoning(
        "weighing the tradeoffs",
        "final answer",
    )]);
    let host = Arc::new(InMemoryHost::new(
        Arc::clone(&route) as Arc<dyn ModelProviderRoute>
    ));
    let mut previews = host.subscribe_previews();

    let outcome = runner(Arc::clone(&host))
        .run(snapshot(), THREAD, "explain the design")
        .await
        .expect("run");
    assert!(
        matches!(
            outcome,
            RunOutcome::Completed {
                final_message: Some(_),
            }
        ),
        "{outcome:?}"
    );

    let frames = frames(&mut previews);
    let thinking_preview_id = preview_id_of(&frames, "agent.thinking")
        .as_str()
        .expect("preview event id")
        .to_owned();

    let events = host.events();
    let thinking = only(&events, "agent.thinking");
    assert_eq!(
        thinking.id, thinking_preview_id,
        "the persisted progress event reuses the id preview subscribers already saw"
    );
    assert_eq!(thinking.data["id"], thinking_preview_id);
    assert_eq!(thinking.data["type"], "agent.thinking");
    assert!(
        !serde_json::to_string(&thinking.data)
            .expect("payload json")
            .contains("weighing the tradeoffs"),
        "the official progress event carries no reasoning content: {thinking:?}"
    );
    assert!(
        position(&events, "agent.thinking") < position(&events, "agent.message"),
        "thinking precedes the answer it produced"
    );
    assert_eq!(
        only(&events, "agent.message").data["content"][0]["text"],
        "final answer"
    );

    // Reasoning never previews as message content.
    let message_id = preview_id_of(&frames, "agent.message");
    for (event, data) in &frames {
        if event == "event_delta" {
            assert_eq!(
                data["event_id"], message_id,
                "delta attributed to agent.message"
            );
        }
    }
}

#[tokio::test]
async fn preview_frames_carry_canonical_start_and_delta_shapes() {
    let route = scripted_route(vec![ScriptedReply::blocks(&["alpha", "beta"])]);
    let host = Arc::new(InMemoryHost::new(
        Arc::clone(&route) as Arc<dyn ModelProviderRoute>
    ));
    let mut previews = host.subscribe_previews();

    let outcome = runner(Arc::clone(&host))
        .run(snapshot(), THREAD, "say two things")
        .await
        .expect("run");
    assert_eq!(
        outcome,
        RunOutcome::Completed {
            final_message: Some("alpha\nbeta".to_owned()),
        }
    );

    let frames = frames(&mut previews);
    let message_id = preview_id_of(&frames, "agent.message");
    let shapes: Vec<Value> = frames
        .iter()
        .map(|(event, data)| {
            if event == "event_start" {
                json!({"event": event, "type": data["event"]["type"]})
            } else {
                json!({
                    "event": event,
                    "event_id": data["event_id"],
                    "delta_type": data["delta"]["type"],
                    "index": data["delta"]["index"],
                    "content": data["delta"]["content"],
                })
            }
        })
        .collect();
    assert_eq!(
        shapes,
        vec![
            json!({"event": "event_start", "type": "agent.message"}),
            json!({
                "event": "event_delta",
                "event_id": message_id,
                "delta_type": "content_delta",
                "index": 0,
                "content": {"type": "text", "text": "alpha"},
            }),
            json!({
                "event": "event_delta",
                "event_id": message_id,
                "delta_type": "content_delta",
                "index": 1,
                "content": {"type": "text", "text": "beta"},
            }),
        ]
    );

    let stored = only(&host.events(), "agent.message");
    assert_eq!(
        stored.data["id"], message_id,
        "one preview stream per message"
    );
    assert_eq!(stored.data["content"][0]["text"], "alpha");
    assert_eq!(stored.data["content"][1]["text"], "beta");
}

#[tokio::test]
async fn resume_continues_the_sequence_watermark() {
    let persisted = persisted_turn(41);
    let route = scripted_route(vec![ScriptedReply::text("continues")]);
    let host = Arc::new(InMemoryHost::with_events(
        persisted.clone(),
        Arc::clone(&route) as Arc<dyn ModelProviderRoute>,
    ));

    let outcome = runner(Arc::clone(&host))
        .run(snapshot(), THREAD, "and now?")
        .await
        .expect("resume run");
    assert!(
        matches!(outcome, RunOutcome::Completed { .. }),
        "{outcome:?}"
    );

    let events = host.events();
    assert!(events.len() > persisted.len());
    let restored_seqs: Vec<i64> = events[..persisted.len()]
        .iter()
        .map(|event| event.seq)
        .collect();
    let persisted_seqs: Vec<i64> = persisted.iter().map(|event| event.seq).collect();
    assert_eq!(
        restored_seqs, persisted_seqs,
        "a restored log keeps its own sequence numbers"
    );

    let appended = &events[persisted.len()..];
    let watermark = *persisted_seqs.last().expect("persisted turn has events");
    let appended_seqs: Vec<i64> = appended.iter().map(|event| event.seq).collect();
    assert_eq!(
        appended_seqs,
        (watermark + 1..).take(appended.len()).collect::<Vec<i64>>(),
        "the watermark continues from the highest stored sequence, not the row count"
    );
    assert_eq!(appended[0].event_type, "user.message");
}

#[tokio::test]
async fn invalid_tool_arguments_produce_bounded_error_without_raw_payload() {
    let secret = "SENSITIVE-RAW-TOOL-ARGUMENTS";
    let raw = format!("{secret}{}", "x".repeat(64 * 1024));
    let route = scripted_route(vec![
        ScriptedReply::invalid_tool("bash", raw),
        ScriptedReply::text("recovered"),
    ]);
    let host = Arc::new(InMemoryHost::new(
        Arc::clone(&route) as Arc<dyn ModelProviderRoute>
    ));

    let outcome = runner(Arc::clone(&host))
        .run(snapshot(), THREAD, "call bash with malformed arguments")
        .await
        .expect("run");
    assert_eq!(
        outcome,
        RunOutcome::Completed {
            final_message: Some("recovered".to_owned()),
        }
    );

    let events = host.events();
    let tool_use = only(&events, "agent.tool_use");
    assert_eq!(tool_use.data["name"], "bash");
    assert_eq!(tool_use.data["input"], json!({}));
    assert_eq!(tool_use.data["evaluated_permission"], "deny");

    let result = only(&events, "agent.tool_result");
    assert_eq!(result.data["is_error"], true);
    let text = result.data["content"][0]["text"]
        .as_str()
        .expect("tool result text");
    assert!(text.contains("Invalid tool arguments"), "{text}");
    assert!(text.contains("bash"), "{text}");
    assert!(text.contains("line 1 column"), "{text}");
    assert!(!text.contains(secret), "{text}");
    assert!(!text.contains(&"x".repeat(64)), "{text}");
    assert!(text.len() <= crate::truncation::MAX_TOOL_ERROR_TEXT_BYTES);
    let payload = serde_json::to_string(&result.data).expect("error payload");
    assert!(
        payload.len() <= 4 * 1024,
        "error event payload must stay bounded, got {} bytes",
        payload.len()
    );
}

struct OutOfOrderRoute {
    calls: AtomicUsize,
}

impl OutOfOrderRoute {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
        })
    }
}

#[async_trait]
impl ModelProviderRoute for OutOfOrderRoute {
    fn provider_id(&self) -> &str {
        "mock"
    }

    fn route(&self) -> &str {
        "mock://out-of-order"
    }

    fn wire_model(&self) -> &str {
        "mock-model"
    }

    async fn stream(
        &self,
        _request: Arc<ModelRequest>,
    ) -> Result<ModelEventStream, ProviderFailure> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        use crate::model::{ReasoningDeltaEvent, ReasoningEndEvent, ReasoningStartEvent};
        let events = vec![
            ModelStreamEvent::TextDelta(TextDeltaEvent {
                id: "b0".to_owned(),
                text: "answer first".to_owned(),
                native: None,
            }),
            ModelStreamEvent::TextStart(TextStartEvent {
                id: "b0".to_owned(),
                native: None,
            }),
            ModelStreamEvent::TextEnd(TextEndEvent {
                id: "b0".to_owned(),
                text: None,
                native: None,
            }),
            ModelStreamEvent::ReasoningDelta(ReasoningDeltaEvent {
                id: "r0".to_owned(),
                text: "thought first".to_owned(),
                native: None,
            }),
            ModelStreamEvent::ReasoningStart(ReasoningStartEvent {
                id: "r0".to_owned(),
                native: Some(json!({"signature": "sig-late"})),
            }),
            ModelStreamEvent::ReasoningEnd(ReasoningEndEvent {
                id: "r0".to_owned(),
                text: None,
                native: None,
            }),
            ModelStreamEvent::Finish(FinishEvent {
                finish: FinishDetails::new(FinishReason::Stop),
                usage: None,
                message: None,
                native: None,
            }),
        ];
        Ok(ModelEventStream::new(futures_util::stream::iter(
            events.into_iter().map(Ok),
        )))
    }
}

#[tokio::test]
async fn out_of_order_start_events_do_not_duplicate_or_override_delta_parts() {
    use crate::model::AssistantContentPart;
    let route = OutOfOrderRoute::new();
    let host = Arc::new(InMemoryHost::new(
        Arc::clone(&route) as Arc<dyn ModelProviderRoute>
    ));
    let mut previews = host.subscribe_previews();

    let outcome = runner(Arc::clone(&host))
        .run(snapshot(), THREAD, "stream out of order")
        .await
        .expect("run");
    assert_eq!(
        outcome,
        RunOutcome::Completed {
            final_message: Some("answer first".to_owned()),
        }
    );
    assert_eq!(route.calls.load(Ordering::SeqCst), 1);

    let frames = frames(&mut previews);
    let message_id = preview_id_of(&frames, "agent.message");
    let thinking_starts = frames
        .iter()
        .filter(|(event, data)| event == "event_start" && data["event"]["type"] == "agent.thinking")
        .count();
    assert_eq!(thinking_starts, 1);
    let deltas: Vec<&Value> = frames
        .iter()
        .filter(|(event, data)| event == "event_delta" && data["event_id"] == message_id)
        .map(|(_, data)| data)
        .collect();
    assert_eq!(deltas.len(), 1);
    assert_eq!(deltas[0]["delta"]["index"], 0);
    assert_eq!(deltas[0]["delta"]["content"]["text"], "answer first");

    let events = host.events();
    let message = only(&events, "agent.message");
    assert_eq!(message.id, message_id);
    assert_eq!(
        message.data["content"],
        json!([{"type": "text", "text": "answer first"}]),
        "the late TextStart must not append an empty part"
    );
    let start = only(&events, "span.model_request_start");
    let attempt = host.attempts();
    let provider = attempt[&start.id]
        .message
        .as_ref()
        .expect("replayable provider message");
    assert_eq!(provider.content.len(), 2, "{:?}", provider.content);
    assert!(matches!(
        &provider.content[0],
        AssistantContentPart::Text(text) if text.text == "answer first"
    ));
    assert!(matches!(
        &provider.content[1],
        AssistantContentPart::Reasoning(reasoning)
            if reasoning.text == "thought first"
                && reasoning.native == Some(json!({"signature": "sig-late"}))
    ));
}

struct DuplicateToolRoute {
    tool_events: Vec<ModelStreamEvent>,
    calls: AtomicUsize,
}

impl DuplicateToolRoute {
    fn new(tool_events: Vec<ModelStreamEvent>) -> Arc<Self> {
        Arc::new(Self {
            tool_events,
            calls: AtomicUsize::new(0),
        })
    }
}

#[async_trait]
impl ModelProviderRoute for DuplicateToolRoute {
    fn provider_id(&self) -> &str {
        "mock"
    }

    fn route(&self) -> &str {
        "mock://duplicate-tool"
    }

    fn wire_model(&self) -> &str {
        "mock-model"
    }

    async fn stream(
        &self,
        _request: Arc<ModelRequest>,
    ) -> Result<ModelEventStream, ProviderFailure> {
        let events = if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            let mut events = self.tool_events.clone();
            events.push(ModelStreamEvent::Finish(FinishEvent {
                finish: FinishDetails::new(FinishReason::ToolCalls),
                usage: None,
                message: None,
                native: None,
            }));
            events
        } else {
            vec![
                ModelStreamEvent::TextStart(TextStartEvent {
                    id: "t0".to_owned(),
                    native: None,
                }),
                ModelStreamEvent::TextDelta(TextDeltaEvent {
                    id: "t0".to_owned(),
                    text: "done".to_owned(),
                    native: None,
                }),
                ModelStreamEvent::TextEnd(TextEndEvent {
                    id: "t0".to_owned(),
                    text: None,
                    native: None,
                }),
                ModelStreamEvent::Finish(FinishEvent {
                    finish: FinishDetails::new(FinishReason::Stop),
                    usage: None,
                    message: None,
                    native: None,
                }),
            ]
        };
        Ok(ModelEventStream::new(futures_util::stream::iter(
            events.into_iter().map(Ok),
        )))
    }
}

struct RecordingExecutor {
    calls: Mutex<Vec<(String, Value)>>,
}

impl RecordingExecutor {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::new(Vec::new()),
        })
    }

    fn calls(&self) -> Vec<(String, Value)> {
        self.calls.lock().expect("calls lock").clone()
    }
}

#[async_trait]
impl ToolExecutor for RecordingExecutor {
    async fn execute(&self, call: &ToolCallOutput) -> ToolExecutionResult {
        self.calls
            .lock()
            .expect("calls lock")
            .push((call.name.clone(), call.input.clone()));
        ToolExecutionResult::success(format!("{} executed", call.name))
    }
}

fn tool_call_event(id: &str, name: &str, input: Value) -> ModelStreamEvent {
    ModelStreamEvent::ToolCall(ToolCallEvent {
        id: id.to_owned(),
        name: name.to_owned(),
        namespace: None,
        input,
        provider_executed: None,
        native: None,
    })
}

fn tool_input_error_event(id: &str, name: &str, raw: &str) -> ModelStreamEvent {
    ModelStreamEvent::ToolInputError(ToolInputErrorEvent {
        id: id.to_owned(),
        name: name.to_owned(),
        namespace: None,
        raw: raw.to_owned(),
    })
}

async fn run_duplicate_tool_route(
    events: Vec<ModelStreamEvent>,
) -> (
    Arc<DuplicateToolRoute>,
    Arc<InMemoryHost>,
    Vec<(String, Value)>,
) {
    let route = DuplicateToolRoute::new(events);
    let host = Arc::new(InMemoryHost::new(
        Arc::clone(&route) as Arc<dyn ModelProviderRoute>
    ));
    let executor = RecordingExecutor::new();
    let outcome = AgentRunner::new(
        Arc::clone(&host),
        Arc::clone(&executor) as Arc<dyn ToolExecutor>,
    )
    .run(snapshot(), THREAD, "call the tool")
    .await
    .expect("run");
    assert_eq!(
        outcome,
        RunOutcome::Completed {
            final_message: Some("done".to_owned()),
        }
    );
    assert_eq!(route.calls.load(Ordering::SeqCst), 2);
    (route, host, executor.calls())
}

#[tokio::test]
async fn repeated_tool_call_id_keeps_only_the_last_call_and_executes_once() {
    let (_route, host, calls) = run_duplicate_tool_route(vec![
        tool_call_event("call_repeat", "read", json!({"file_path": "stale.txt"})),
        tool_call_event("call_repeat", "read", json!({"file_path": "fresh.txt"})),
    ])
    .await;
    assert_eq!(
        calls,
        vec![("read".to_owned(), json!({"file_path": "fresh.txt"}))],
        "the duplicate tool call executes once with the last input"
    );

    let events = host.events();
    let tool_uses: Vec<&StoredEvent> = events
        .iter()
        .filter(|event| event.event_type == "agent.tool_use")
        .collect();
    assert_eq!(
        tool_uses.len(),
        1,
        "duplicate tool call ids produce one canonical tool_use event"
    );
    assert_eq!(
        tool_uses[0].data["input"],
        json!({"file_path": "fresh.txt"})
    );
    assert_eq!(tool_uses[0].data["evaluated_permission"], "allow");
    let results: Vec<&StoredEvent> = events
        .iter()
        .filter(|event| event.event_type == "agent.tool_result")
        .collect();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].data["tool_use_id"], tool_uses[0].id.as_str());

    let start = only(&events, "span.model_request_start");
    let attempts = host.attempts();
    let provider = attempts[&start.id]
        .message
        .as_ref()
        .expect("replayable provider message");
    assert_eq!(provider.content.len(), 1, "{:?}", provider.content);
    assert!(matches!(
        &provider.content[0],
        AssistantContentPart::ToolCall(call)
            if call.id == "call_repeat" && call.input == json!({"file_path": "fresh.txt"})
    ));
}

#[tokio::test]
async fn valid_tool_call_replaces_an_earlier_input_error_for_the_same_id() {
    let (_route, host, calls) = run_duplicate_tool_route(vec![
        tool_input_error_event("call_recover", "read", "{not json"),
        tool_call_event("call_recover", "read", json!({"file_path": "fresh.txt"})),
    ])
    .await;
    assert_eq!(
        calls,
        vec![("read".to_owned(), json!({"file_path": "fresh.txt"}))],
        "the superseding valid call executes once"
    );

    let events = host.events();
    let tool_uses: Vec<&StoredEvent> = events
        .iter()
        .filter(|event| event.event_type == "agent.tool_use")
        .collect();
    assert_eq!(tool_uses.len(), 1);
    assert_eq!(
        tool_uses[0].data["input"],
        json!({"file_path": "fresh.txt"})
    );
    assert_eq!(tool_uses[0].data["evaluated_permission"], "allow");
    let result = only(&events, "agent.tool_result");
    assert_eq!(result.data["is_error"], false);
}

#[tokio::test]
async fn input_error_for_an_already_seen_tool_id_replaces_the_call_and_denies_it() {
    let (_route, host, calls) = run_duplicate_tool_route(vec![
        tool_call_event("call_broken", "read", json!({"file_path": "fresh.txt"})),
        tool_input_error_event("call_broken", "read", "{not json"),
    ])
    .await;
    assert!(calls.is_empty(), "the malformed call must not execute");

    let events = host.events();
    let tool_uses: Vec<&StoredEvent> = events
        .iter()
        .filter(|event| event.event_type == "agent.tool_use")
        .collect();
    assert_eq!(tool_uses.len(), 1);
    assert_eq!(tool_uses[0].data["input"], json!({}));
    assert_eq!(tool_uses[0].data["evaluated_permission"], "deny");
    let result = only(&events, "agent.tool_result");
    assert_eq!(result.data["is_error"], true);
    let text = result.data["content"][0]["text"]
        .as_str()
        .expect("tool result text");
    assert!(text.contains("Invalid tool arguments"), "{text}");
}
