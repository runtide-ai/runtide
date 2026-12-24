// SPDX-License-Identifier: Apache-2.0

//! `native@1` streaming side of the local run: reasoning assembly into the `agent.thinking`
//! progress event, the preview event id shared with the persisted event, the canonical
//! `event_start`/`event_delta` preview frame shapes, and the sequence watermark a resumed run
//! continues from. Uses the step doubles in [`super::native_retry`].

use std::sync::Arc;

use serde_json::{Value, json};

use super::compaction::snapshot;
use super::native_retry::{Scripted, ScriptedRoute, SilentExecutor};
use crate::StoredEvent;
use crate::events;
use crate::local_runner::{AgentRunner, InMemoryHost, PreviewFrame, RunOutcome, ToolExecutor};
use crate::provider::ModelProviderRoute;
use crate::{EventDraft, stored_event};
use tokio::sync::broadcast::Receiver;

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
    let route = ScriptedRoute::new(vec![Scripted::Reasoning {
        reasoning: "weighing the tradeoffs",
        text: "final answer",
    }]);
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
    let route = ScriptedRoute::new(vec![Scripted::Blocks(&["alpha", "beta"])]);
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
    let route = ScriptedRoute::new(vec![Scripted::Text("continues")]);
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
    let route = ScriptedRoute::new(vec![
        Scripted::InvalidTool {
            name: "bash".to_owned(),
            raw,
        },
        Scripted::Text("recovered"),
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
    calls: std::sync::atomic::AtomicUsize,
}

impl OutOfOrderRoute {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: std::sync::atomic::AtomicUsize::new(0),
        })
    }
}

#[async_trait::async_trait]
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
        _request: Arc<crate::provider::ModelRequest>,
    ) -> Result<crate::model::ModelEventStream, crate::provider::ProviderFailure> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        use crate::model::{
            FinishDetails, FinishEvent, FinishReason, ModelStreamEvent, ReasoningDeltaEvent,
            ReasoningEndEvent, ReasoningStartEvent, TextDeltaEvent, TextEndEvent, TextStartEvent,
        };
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
        Ok(crate::model::ModelEventStream::new(
            futures_util::stream::iter(events.into_iter().map(Ok)),
        ))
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
    assert_eq!(route.calls.load(std::sync::atomic::Ordering::SeqCst), 1);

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
