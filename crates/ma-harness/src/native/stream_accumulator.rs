// SPDX-License-Identifier: Apache-2.0

//! Shared streaming response accumulator for `native@1` preview emission and response collection.

use std::collections::HashMap;

use async_trait::async_trait;
use ma_api::ids::{IdPrefix, new_id};
use serde_json::{Value, json};

use crate::driver::HarnessHost;
use crate::model::{
    AssistantContentPart, AssistantMessage, CollectedModelResponse, FinishDetails,
    ModelEventStream, ModelStreamEvent, ModelUsage, ReasoningPart, TextPart, ToolCallPart,
};
use crate::provider::ProviderFailure;
use crate::thinking::{ThinkingContentPolicy, truncate_utf8_bytes};

/// Minimal preview sink consumed by [`StreamAccumulator`].
#[async_trait]
pub(crate) trait PreviewSink: Send + Sync {
    /// Publishes a best-effort lossy SSE preview frame.
    async fn emit_preview(&self, event: &str, data: Value);
}

#[async_trait]
impl<T: HarnessHost + ?Sized> PreviewSink for T {
    async fn emit_preview(&self, event: &str, data: Value) {
        HarnessHost::emit_preview(self, event, data).await;
    }
}

/// Classified failure for streams that end without a terminal finish event.
pub(super) fn missing_finish_failure() -> ProviderFailure {
    ProviderFailure {
        message: "stream ended without terminal finish event".to_owned(),
        retryable: true,
        retry_after: None,
        error_type: "model_request_failed_error".to_owned(),
        context_overflow: false,
    }
}

struct ReasoningSlot {
    content_index: usize,
    block_index: usize,
    preview_event_id: String,
    preview_started: bool,
    preview_bytes: usize,
}

pub(super) struct StreamAccumulator {
    pub(super) policy: ThinkingContentPolicy,
    pub(super) content: Vec<AssistantContentPart>,
    text_slots: HashMap<String, (usize, usize)>,
    reasoning_slots: HashMap<String, ReasoningSlot>,
    tool_slots: HashMap<String, usize>,
    pub(super) reasoning_event_ids: Vec<String>,
    pub(super) reasoning_completed: Vec<bool>,
    text_block_count: usize,
    pub(super) message_event_id: Option<String>,
    pub(super) thinking_event_id: Option<String>,
    pub(super) finish: Option<FinishDetails>,
    pub(super) usage: Option<ModelUsage>,
    pub(super) invalid_tool_inputs: HashMap<String, String>,
}

impl StreamAccumulator {
    pub(super) fn new(policy: ThinkingContentPolicy) -> Self {
        Self {
            policy,
            content: Vec::new(),
            text_slots: HashMap::new(),
            reasoning_slots: HashMap::new(),
            tool_slots: HashMap::new(),
            reasoning_event_ids: Vec::new(),
            reasoning_completed: Vec::new(),
            text_block_count: 0,
            message_event_id: None,
            thinking_event_id: None,
            finish: None,
            usage: None,
            invalid_tool_inputs: HashMap::new(),
        }
    }

    fn ensure_reasoning_slot(&mut self, stream_id: &str, native: Option<Value>) -> usize {
        if let Some(slot) = self.reasoning_slots.get(stream_id) {
            return slot.content_index;
        }
        let content_index = self.content.len();
        let preview_event_id = if self.policy.enabled {
            new_id(IdPrefix::Event)
        } else {
            String::new()
        };
        let mut reasoning = ReasoningPart::new("");
        reasoning.native = native;
        self.content
            .push(AssistantContentPart::Reasoning(reasoning));
        let block_index = self.reasoning_event_ids.len();
        self.reasoning_event_ids.push(preview_event_id.clone());
        self.reasoning_completed.push(false);
        self.reasoning_slots.insert(
            stream_id.to_owned(),
            ReasoningSlot {
                content_index,
                block_index,
                preview_event_id,
                preview_started: false,
                preview_bytes: 0,
            },
        );
        content_index
    }

    fn upsert_tool_call(&mut self, part: ToolCallPart) {
        if let Some(index) = self.tool_slots.get(&part.id).copied() {
            if let Some(slot) = self.content.get_mut(index) {
                *slot = AssistantContentPart::ToolCall(part);
            }
            return;
        }
        self.tool_slots.insert(part.id.clone(), self.content.len());
        self.content.push(AssistantContentPart::ToolCall(part));
    }

    async fn emit_thinking_chunk<H: PreviewSink + ?Sized>(
        &mut self,
        host: &H,
        stream_id: &str,
        chunk: &str,
    ) {
        let policy = self.policy;
        if !policy.enabled || chunk.is_empty() {
            return;
        }
        let Some(slot) = self.reasoning_slots.get_mut(stream_id) else {
            return;
        };
        let remaining = policy.max_bytes.saturating_sub(slot.preview_bytes);
        if remaining == 0 {
            return;
        }
        let (piece, _) = truncate_utf8_bytes(chunk, remaining);
        if piece.is_empty() {
            return;
        }
        let event_id = slot.preview_event_id.clone();
        let first = !slot.preview_started;
        slot.preview_started = true;
        slot.preview_bytes = slot.preview_bytes.saturating_add(piece.len());
        let piece = piece.to_owned();
        if first {
            host.emit_preview(
                "event_start",
                json!({
                    "type": "event_start",
                    "event": {"id": event_id, "type": "runtide.thinking"},
                }),
            )
            .await;
        }
        host.emit_preview(
            "event_delta",
            json!({
                "type": "event_delta",
                "event_id": event_id,
                "delta": {
                    "type": "content_delta",
                    "index": 0,
                    "content": {"type": "thinking", "text": piece},
                },
            }),
        )
        .await;
    }

    async fn ensure_message_started<H: PreviewSink + ?Sized>(&mut self, host: &H) -> String {
        let newly_started = self.message_event_id.is_none();
        let event_id = self
            .message_event_id
            .get_or_insert_with(|| new_id(IdPrefix::Event))
            .clone();
        if newly_started {
            host.emit_preview(
                "event_start",
                json!({
                    "type": "event_start",
                    "event": {"id": event_id, "type": "agent.message"},
                }),
            )
            .await;
        }
        event_id
    }

    async fn ensure_thinking_started<H: PreviewSink + ?Sized>(&mut self, host: &H) {
        if self.thinking_event_id.is_none() {
            let event_id = self
                .thinking_event_id
                .get_or_insert_with(|| new_id(IdPrefix::Event))
                .clone();
            host.emit_preview(
                "event_start",
                json!({
                    "type": "event_start",
                    "event": {"id": event_id, "type": "agent.thinking"},
                }),
            )
            .await;
        }
    }

    pub(super) async fn apply<H: PreviewSink + ?Sized>(
        &mut self,
        host: &H,
        event: ModelStreamEvent,
    ) {
        match event {
            ModelStreamEvent::TextStart(ev) => {
                if !self.text_slots.contains_key(&ev.id) {
                    let index = self.content.len();
                    let block_index = self.text_block_count;
                    self.text_block_count += 1;
                    self.content
                        .push(AssistantContentPart::Text(TextPart::new("")));
                    self.text_slots.insert(ev.id, (index, block_index));
                }
                self.ensure_message_started(host).await;
            }
            ModelStreamEvent::TextDelta(ev) => {
                let (index, block_index) = *self.text_slots.entry(ev.id).or_insert_with(|| {
                    let index = self.content.len();
                    let block_index = self.text_block_count;
                    self.text_block_count += 1;
                    self.content
                        .push(AssistantContentPart::Text(TextPart::new("")));
                    (index, block_index)
                });
                if let Some(AssistantContentPart::Text(text)) = self.content.get_mut(index) {
                    text.text.push_str(&ev.text);
                }
                let event_id = self.ensure_message_started(host).await;
                host.emit_preview(
                    "event_delta",
                    json!({
                        "type": "event_delta",
                        "event_id": event_id,
                        "delta": {
                            "type": "content_delta",
                            "index": block_index,
                            "content": {"type": "text", "text": ev.text},
                        },
                    }),
                )
                .await;
            }
            ModelStreamEvent::TextEnd(ev) => {
                if let Some(full) = ev.text
                    && let Some(&(index, _)) = self.text_slots.get(&ev.id)
                    && let Some(AssistantContentPart::Text(text)) = self.content.get_mut(index)
                {
                    text.text = full;
                }
            }
            ModelStreamEvent::ReasoningStart(ev) => {
                if let Some(slot) = self.reasoning_slots.get(&ev.id).map(|s| s.content_index) {
                    if let Some(native) = ev.native
                        && let Some(AssistantContentPart::Reasoning(reasoning)) =
                            self.content.get_mut(slot)
                    {
                        reasoning.native = Some(native);
                    }
                } else {
                    self.ensure_reasoning_slot(&ev.id, ev.native);
                }
                self.ensure_thinking_started(host).await;
            }
            ModelStreamEvent::ReasoningDelta(ev) => {
                let index = self.ensure_reasoning_slot(&ev.id, None);
                if let Some(AssistantContentPart::Reasoning(reasoning)) =
                    self.content.get_mut(index)
                {
                    reasoning.text.push_str(&ev.text);
                    if ev.native.is_some() {
                        reasoning.native = ev.native;
                    }
                }
                self.ensure_thinking_started(host).await;
                self.emit_thinking_chunk(host, &ev.id, &ev.text).await;
            }
            ModelStreamEvent::ReasoningEnd(ev) => {
                let preview_started = self
                    .reasoning_slots
                    .get(&ev.id)
                    .is_some_and(|slot| slot.preview_started);
                let mut final_text = None;
                if let Some(reasoning_slot) = self.reasoning_slots.get(&ev.id) {
                    let block_index = reasoning_slot.block_index;
                    if let Some(completed) = self.reasoning_completed.get_mut(block_index) {
                        *completed = true;
                    }
                }
                if let Some(slot) = self.reasoning_slots.get(&ev.id).map(|s| s.content_index)
                    && let Some(AssistantContentPart::Reasoning(reasoning)) =
                        self.content.get_mut(slot)
                {
                    if let Some(full) = ev.text {
                        reasoning.text = full.clone();
                        final_text = Some(full);
                    }
                    if ev.native.is_some() {
                        reasoning.native = ev.native;
                    }
                }
                if let Some(text) = final_text
                    && !preview_started
                {
                    self.emit_thinking_chunk(host, &ev.id, &text).await;
                }
            }
            ModelStreamEvent::ToolCall(ev) => {
                self.invalid_tool_inputs.remove(&ev.id);
                self.upsert_tool_call(ToolCallPart {
                    id: ev.id,
                    name: ev.name,
                    namespace: ev.namespace,
                    input: ev.input,
                    provider_executed: ev.provider_executed,
                    cache: None,
                    native: ev.native,
                });
            }
            ModelStreamEvent::ToolInputError(ev) => {
                self.invalid_tool_inputs.insert(
                    ev.id.clone(),
                    crate::truncation::tool_input_error_message(&ev.name, &ev.raw),
                );
                self.upsert_tool_call(ToolCallPart {
                    id: ev.id,
                    name: ev.name,
                    namespace: ev.namespace,
                    input: json!({}),
                    provider_executed: None,
                    cache: None,
                    native: None,
                });
            }
            ModelStreamEvent::StepFinish(ev) => {
                if ev.usage.is_some() {
                    self.usage = ev.usage;
                }
            }
            ModelStreamEvent::Finish(ev) => {
                if ev.usage.is_some() {
                    self.usage = ev.usage;
                }
                self.finish = Some(ev.finish);
            }
            ModelStreamEvent::Other => {}
        }
    }
}

struct NoopPreviewSink;

#[async_trait]
impl PreviewSink for NoopPreviewSink {
    async fn emit_preview(&self, _event: &str, _data: Value) {}
}

/// Drains `stream` through the production accumulator and assembles the collected response.
pub(crate) async fn collect_response(
    mut stream: ModelEventStream,
) -> Result<CollectedModelResponse, ProviderFailure> {
    let mut accumulator = StreamAccumulator::new(ThinkingContentPolicy::disabled());
    while let Some(item) = stream.next().await {
        accumulator.apply(&NoopPreviewSink, item?).await;
    }
    let Some(finish) = accumulator.finish.take() else {
        return Err(missing_finish_failure());
    };
    Ok(CollectedModelResponse {
        message: AssistantMessage::new(accumulator.content),
        usage: accumulator.usage,
        finish,
    })
}
