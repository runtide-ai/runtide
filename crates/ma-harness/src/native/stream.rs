// SPDX-License-Identifier: Apache-2.0

//! Streaming model response assembly and preview frame emission for `native@1`.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use ma_api::ids::{IdPrefix, new_id};
use serde_json::json;

use crate::driver::{DriverError, HarnessHost};
use crate::model::{
    AssistantContentPart, AssistantMessage, FinishDetails, ModelEventStream, ModelStreamEvent,
    ModelUsage, ReasoningPart, TextPart, ToolCallPart,
};
use crate::provider::{
    ModelOutput, ModelProviderRoute, ModelRequest, ProviderFailure, extract_model_output,
};
use crate::thinking::{
    ThinkingContentBlock, ThinkingContentPolicy, extract_completed_thinking_blocks,
    truncate_utf8_bytes,
};

const INTERRUPT_POLL_INTERVAL: Duration = Duration::from_millis(250);

pub(super) struct AssembledStream {
    pub(super) output: ModelOutput,
    pub(super) thinking_event_id: Option<String>,
    pub(super) thinking_blocks: Vec<ThinkingContentBlock>,
    pub(super) message_event_id: Option<String>,
    pub(super) invalid_tool_inputs: HashMap<String, String>,
}

pub(super) enum NativeStreamOutcome {
    Output(Box<AssembledStream>),
    Interrupted {
        usage: Option<ModelUsage>,
    },
    Failed {
        failure: ProviderFailure,
        usage: Option<ModelUsage>,
    },
    LeaseLost {
        stage: &'static str,
        usage: Option<ModelUsage>,
    },
}

pub(super) fn model_timeout_failure() -> ProviderFailure {
    ProviderFailure {
        message: "model request timed out".to_owned(),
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

struct StreamAccumulator {
    policy: ThinkingContentPolicy,
    content: Vec<AssistantContentPart>,
    text_slots: HashMap<String, (usize, usize)>,
    reasoning_slots: HashMap<String, ReasoningSlot>,
    reasoning_event_ids: Vec<String>,
    reasoning_completed: Vec<bool>,
    text_block_count: usize,
    message_event_id: Option<String>,
    thinking_event_id: Option<String>,
    finish: Option<FinishDetails>,
    usage: Option<ModelUsage>,
    invalid_tool_inputs: HashMap<String, String>,
}

impl StreamAccumulator {
    fn new(policy: ThinkingContentPolicy) -> Self {
        Self {
            policy,
            content: Vec::new(),
            text_slots: HashMap::new(),
            reasoning_slots: HashMap::new(),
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

    fn ensure_reasoning_slot(
        &mut self,
        stream_id: &str,
        native: Option<serde_json::Value>,
    ) -> usize {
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

    async fn emit_thinking_chunk(&mut self, host: &dyn HarnessHost, stream_id: &str, chunk: &str) {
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
    async fn ensure_message_started(&mut self, host: &dyn HarnessHost) -> String {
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

    async fn ensure_thinking_started(&mut self, host: &dyn HarnessHost) {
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

    async fn apply(&mut self, host: &dyn HarnessHost, event: ModelStreamEvent) {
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
                self.content
                    .push(AssistantContentPart::ToolCall(ToolCallPart {
                        id: ev.id,
                        name: ev.name,
                        namespace: ev.namespace,
                        input: ev.input,
                        provider_executed: ev.provider_executed,
                        cache: None,
                        native: ev.native,
                    }));
            }
            ModelStreamEvent::ToolInputError(ev) => {
                self.invalid_tool_inputs.insert(
                    ev.id.clone(),
                    crate::truncation::tool_input_error_message(&ev.name, &ev.raw),
                );
                self.content
                    .push(AssistantContentPart::ToolCall(ToolCallPart {
                        id: ev.id,
                        name: ev.name,
                        namespace: ev.namespace,
                        input: json!({}),
                        provider_executed: None,
                        cache: None,
                        native: None,
                    }));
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

pub(super) async fn stream_model_output(
    host: &dyn HarnessHost,
    route: &dyn ModelProviderRoute,
    request: Arc<ModelRequest>,
    policy: ThinkingContentPolicy,
    timeout: Duration,
) -> Result<NativeStreamOutcome, DriverError> {
    let timeout = tokio::time::sleep(timeout);
    tokio::pin!(timeout);
    let mut interrupt_check = tokio::time::interval(INTERRUPT_POLL_INTERVAL);
    interrupt_check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    interrupt_check.tick().await;
    let mut lease_renew = tokio::time::interval(host.lease_renew_interval());
    lease_renew.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    lease_renew.tick().await;

    let connect = route.stream(request);
    tokio::pin!(connect);
    let connect_result = loop {
        tokio::select! {
            biased;
            result = &mut connect => break result,
            () = &mut timeout => {
                return Ok(NativeStreamOutcome::Failed {
                    failure: model_timeout_failure(),
                    usage: None,
                });
            }
            _ = interrupt_check.tick() => {
                if host.check_interrupt().await? {
                    return Ok(NativeStreamOutcome::Interrupted { usage: None });
                }
            }
            _ = lease_renew.tick() => {
                if !host.renew_lease().await? {
                    return Ok(NativeStreamOutcome::LeaseLost {
                        stage: "while connecting to provider",
                        usage: None,
                    });
                }
            }
        }
    };
    let mut stream: ModelEventStream = match connect_result {
        Ok(stream) => stream,
        Err(failure) => {
            return Ok(NativeStreamOutcome::Failed {
                failure,
                usage: None,
            });
        }
    };

    let mut acc = StreamAccumulator::new(policy);
    loop {
        let next = tokio::select! {
            biased;
            item = stream.next() => item,
            () = &mut timeout => {
                return Ok(NativeStreamOutcome::Failed {
                    failure: model_timeout_failure(),
                    usage: acc.usage,
                });
            }
            _ = interrupt_check.tick() => {
                if host.check_interrupt().await? {
                    return Ok(NativeStreamOutcome::Interrupted { usage: acc.usage });
                }
                continue;
            }
            _ = lease_renew.tick() => {
                if !host.renew_lease().await? {
                    return Ok(NativeStreamOutcome::LeaseLost {
                        stage: "while streaming",
                        usage: acc.usage,
                    });
                }
                continue;
            }
        };
        let Some(item) = next else {
            break;
        };
        let event = match item {
            Ok(event) => event,
            Err(failure) => {
                return Ok(NativeStreamOutcome::Failed {
                    failure,
                    usage: acc.usage,
                });
            }
        };
        acc.apply(host, event).await;
    }

    let Some(finish) = acc.finish.take() else {
        return Ok(NativeStreamOutcome::Failed {
            failure: ProviderFailure {
                message: "stream ended without terminal finish event".to_owned(),
                retryable: true,
                retry_after: None,
                error_type: "model_request_failed_error".to_owned(),
                context_overflow: false,
            },
            usage: acc.usage,
        });
    };

    let message = AssistantMessage::new(acc.content);
    let thinking_blocks = extract_completed_thinking_blocks(
        &message.content,
        &acc.reasoning_event_ids,
        &acc.reasoning_completed,
        acc.policy,
    );
    Ok(NativeStreamOutcome::Output(Box::new(AssembledStream {
        output: extract_model_output(message, acc.usage, finish),
        thinking_event_id: acc.thinking_event_id,
        thinking_blocks,
        message_event_id: acc.message_event_id,
        invalid_tool_inputs: acc.invalid_tool_inputs,
    })))
}
