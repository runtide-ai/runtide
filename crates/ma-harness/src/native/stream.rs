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

const INTERRUPT_POLL_INTERVAL: Duration = Duration::from_millis(250);

pub(super) struct AssembledStream {
    pub(super) output: ModelOutput,
    pub(super) thinking_event_id: Option<String>,
    pub(super) message_event_id: Option<String>,
    pub(super) invalid_tool_inputs: HashMap<String, String>,
}

pub(super) enum NativeStreamOutcome {
    Output(Box<AssembledStream>),
    Interrupted,
}

async fn connect_stream(
    host: &dyn HarnessHost,
    route: &dyn ModelProviderRoute,
    request: Arc<ModelRequest>,
    interrupt_check: &mut tokio::time::Interval,
    lease_renew: &mut tokio::time::Interval,
) -> Result<Result<Option<ModelEventStream>, ProviderFailure>, DriverError> {
    let connect = route.stream(request);
    tokio::pin!(connect);
    loop {
        tokio::select! {
            result = &mut connect => return Ok(result.map(Some)),
            _ = interrupt_check.tick() => {
                if host.check_interrupt().await? {
                    return Ok(Ok(None));
                }
            }
            _ = lease_renew.tick() => {
                if !host.renew_lease().await? {
                    return Err(DriverError::LeaseLost {
                        stage: "while connecting to provider",
                    });
                }
            }
        }
    }
}

#[derive(Default)]
struct StreamAccumulator {
    content: Vec<AssistantContentPart>,
    text_slots: HashMap<String, (usize, usize)>,
    reasoning_slots: HashMap<String, (usize, usize)>,
    text_block_count: usize,
    reasoning_block_count: usize,
    message_event_id: Option<String>,
    thinking_event_id: Option<String>,
    finish: Option<FinishDetails>,
    usage: Option<ModelUsage>,
    invalid_tool_inputs: HashMap<String, String>,
}

impl StreamAccumulator {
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
                if let Some(&(index, _)) = self.reasoning_slots.get(&ev.id) {
                    if let Some(native) = ev.native
                        && let Some(AssistantContentPart::Reasoning(reasoning)) =
                            self.content.get_mut(index)
                    {
                        reasoning.native = Some(native);
                    }
                } else {
                    let index = self.content.len();
                    let block_index = self.reasoning_block_count;
                    self.reasoning_block_count += 1;
                    let mut reasoning = ReasoningPart::new("");
                    reasoning.native = ev.native;
                    self.content
                        .push(AssistantContentPart::Reasoning(reasoning));
                    self.reasoning_slots.insert(ev.id, (index, block_index));
                }
                self.ensure_thinking_started(host).await;
            }
            ModelStreamEvent::ReasoningDelta(ev) => {
                let (index, _) = *self.reasoning_slots.entry(ev.id).or_insert_with(|| {
                    let index = self.content.len();
                    let block_index = self.reasoning_block_count;
                    self.reasoning_block_count += 1;
                    self.content
                        .push(AssistantContentPart::Reasoning(ReasoningPart::new("")));
                    (index, block_index)
                });
                if let Some(AssistantContentPart::Reasoning(reasoning)) =
                    self.content.get_mut(index)
                {
                    reasoning.text.push_str(&ev.text);
                    if ev.native.is_some() {
                        reasoning.native = ev.native;
                    }
                }
                self.ensure_thinking_started(host).await;
            }
            ModelStreamEvent::ReasoningEnd(ev) => {
                if let Some(&(index, _)) = self.reasoning_slots.get(&ev.id)
                    && let Some(AssistantContentPart::Reasoning(reasoning)) =
                        self.content.get_mut(index)
                {
                    if let Some(full) = ev.text {
                        reasoning.text = full;
                    }
                    if ev.native.is_some() {
                        reasoning.native = ev.native;
                    }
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
                    format!(
                        "Invalid tool arguments: the input is not valid JSON. Received: {}",
                        ev.raw
                    ),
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
) -> Result<Result<NativeStreamOutcome, ProviderFailure>, DriverError> {
    let mut interrupt_check = tokio::time::interval(INTERRUPT_POLL_INTERVAL);
    interrupt_check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    interrupt_check.tick().await;
    let mut lease_renew = tokio::time::interval(host.lease_renew_interval());
    lease_renew.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    lease_renew.tick().await;

    let mut stream =
        match connect_stream(host, route, request, &mut interrupt_check, &mut lease_renew).await? {
            Ok(Some(stream)) => stream,
            Ok(None) => return Ok(Ok(NativeStreamOutcome::Interrupted)),
            Err(failure) => return Ok(Err(failure)),
        };

    let mut acc = StreamAccumulator::default();
    loop {
        let next = tokio::select! {
            item = stream.next() => item,
            _ = interrupt_check.tick() => {
                if host.check_interrupt().await? {
                    return Ok(Ok(NativeStreamOutcome::Interrupted));
                }
                continue;
            }
            _ = lease_renew.tick() => {
                if !host.renew_lease().await? {
                    return Err(DriverError::LeaseLost {
                        stage: "while streaming",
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
            Err(failure) => return Ok(Err(failure)),
        };
        acc.apply(host, event).await;
    }

    let Some(finish) = acc.finish else {
        return Ok(Err(ProviderFailure {
            message: "stream ended without terminal finish event".to_owned(),
            retryable: true,
            retry_after: None,
            error_type: "model_request_failed_error".to_owned(),
            context_overflow: false,
        }));
    };

    Ok(Ok(NativeStreamOutcome::Output(Box::new(AssembledStream {
        output: extract_model_output(AssistantMessage::new(acc.content), acc.usage, finish),
        thinking_event_id: acc.thinking_event_id,
        message_event_id: acc.message_event_id,
        invalid_tool_inputs: acc.invalid_tool_inputs,
    }))))
}
