// SPDX-License-Identifier: Apache-2.0

//! Anti-corruption conversions between `ma_harness::model` and `opencode_ai` (ADR 0035).

use futures_util::stream;
use ma_harness::model::{
    AssistantContentPart, AssistantMessage, FinishDetails, FinishEvent, FinishReason, Message,
    ModelEventStream, ModelStreamEvent, ModelUsage, ReasoningDeltaEvent, ReasoningEndEvent,
    ReasoningPart, ReasoningStartEvent, StepFinishEvent, TextDeltaEvent, TextEndEvent, TextPart,
    TextStartEvent, ToolCallEvent, ToolCallPart, ToolDefinition, ToolEntry, ToolInputErrorEvent,
    ToolMessage, ToolResultPart, UserContentPart,
};
use ma_harness::provider::{CacheBreakpoints, ProviderFailure};
use ma_harness::retry::{ProviderErrorKind, official_error_type};
use opencode_ai::error::{AiError, AiErrorReason};
use opencode_ai::schema::events::StreamEvent;
use opencode_ai::schema::messages as oc_msg;
use opencode_ai::schema::tools as oc_tools;
use opencode_ai::{
    CacheHint, EventStream as OcEventStream, FinishDetails as OcFinishDetails,
    FinishReason as OcFinishReason, Usage as OcUsage,
};

mod media;

#[cfg(test)]
mod tests;

pub(crate) fn to_oc_messages_for_model(
    messages: Vec<Message>,
    breakpoint: Option<usize>,
    model: &opencode_ai::Model,
) -> Vec<oc_msg::Message> {
    to_oc_messages_with_capabilities(
        messages,
        breakpoint,
        media::MediaCapabilities::from_model(model),
    )
}

fn to_oc_messages_with_capabilities(
    messages: Vec<Message>,
    breakpoint: Option<usize>,
    capabilities: media::MediaCapabilities,
) -> Vec<oc_msg::Message> {
    messages
        .into_iter()
        .enumerate()
        .map(|(index, message)| {
            let mut converted = to_oc_message(message, capabilities);
            if Some(index) == breakpoint {
                mark_message_cache(&mut converted);
            }
            converted
        })
        .collect()
}

fn mark_message_cache(message: &mut oc_msg::Message) {
    match message {
        oc_msg::Message::User(user) => {
            if let Some(part) = user.content.last_mut() {
                match part {
                    oc_msg::UserContentPart::Text(part) => {
                        part.cache = Some(CacheHint::ephemeral());
                    }
                    oc_msg::UserContentPart::Media(part) => {
                        part.cache = Some(CacheHint::ephemeral());
                    }
                    _ => {}
                }
            }
        }
        oc_msg::Message::Tool(tool) => {
            if let Some(part) = tool.content.last_mut() {
                part.cache = Some(CacheHint::ephemeral());
            }
        }
        oc_msg::Message::Assistant(assistant) => {
            for part in assistant.content.iter_mut().rev() {
                match part {
                    oc_msg::AssistantContentPart::Text(text) => {
                        text.cache = Some(CacheHint::ephemeral());
                        break;
                    }
                    oc_msg::AssistantContentPart::Reasoning(reasoning) => {
                        reasoning.cache = Some(CacheHint::ephemeral());
                        break;
                    }
                    oc_msg::AssistantContentPart::ToolCall(call) => {
                        call.cache = Some(CacheHint::ephemeral());
                        break;
                    }
                    _ => {}
                }
            }
        }
        oc_msg::Message::System(system) => {
            if let Some(part) = system.content.last_mut() {
                part.cache = Some(CacheHint::ephemeral());
            }
        }
    }
}

pub(crate) fn to_oc_tools_with_cache(
    tools: Vec<ToolEntry>,
    breakpoints: CacheBreakpoints,
) -> Vec<oc_tools::ToolEntry> {
    let mut mapped: Vec<oc_tools::ToolEntry> = tools.into_iter().map(to_oc_tool_entry).collect();
    let mut marked = Vec::with_capacity(2);
    if let Some(index) = breakpoints.stable_tool_index
        && index < mapped.len()
    {
        marked.push(index);
    }
    if breakpoints.tools
        && let Some(index) = mapped.len().checked_sub(1)
        && !marked.contains(&index)
    {
        marked.push(index);
    }
    for index in marked {
        if let Some(oc_tools::ToolEntry::Tool(definition)) = mapped.get_mut(index) {
            definition.cache = Some(CacheHint::ephemeral());
        }
    }
    mapped
}

pub(crate) fn wrap_event_stream(event_stream: OcEventStream) -> ModelEventStream {
    let mapped = stream::unfold(event_stream, |mut stream| async move {
        let item = stream.next().await?;
        let converted = item.map(from_oc_stream_event).map_err(map_ai_error);
        Some((converted, stream))
    });
    ModelEventStream::new(mapped)
}

pub(crate) fn map_ai_error(error: AiError) -> ProviderFailure {
    let kind = match error.reason() {
        AiErrorReason::RateLimit { .. } => ProviderErrorKind::RateLimit,
        AiErrorReason::ContextOverflow => ProviderErrorKind::ContextOverflow,
        AiErrorReason::Authentication => ProviderErrorKind::Authentication,
        AiErrorReason::ProviderConfiguration { .. } => ProviderErrorKind::Configuration,
        AiErrorReason::QuotaExceeded { .. } => ProviderErrorKind::QuotaExceeded,
        AiErrorReason::Provider { .. } => ProviderErrorKind::Provider,
        AiErrorReason::InvalidRequest { .. } => ProviderErrorKind::InvalidRequest,
        AiErrorReason::InvalidOutput { .. } => ProviderErrorKind::InvalidOutput,
        _ => ProviderErrorKind::Other,
    };
    ProviderFailure {
        message: error.message().to_owned(),
        retryable: error.is_retryable(),
        retry_after: error.retry_after(),
        error_type: official_error_type(kind).to_owned(),
        context_overflow: error.is_context_overflow(),
    }
}

fn to_oc_message(message: Message, capabilities: media::MediaCapabilities) -> oc_msg::Message {
    match message {
        Message::System(system) => oc_msg::Message::system(system.content),
        Message::User(user) => {
            let parts: Vec<oc_msg::UserContentPart> = user
                .content
                .into_iter()
                .map(|part| match part {
                    UserContentPart::Text(text) => {
                        oc_msg::UserContentPart::Text(to_oc_text_part(text))
                    }
                    UserContentPart::Image(image) => media::to_oc_user_image(image, capabilities),
                    UserContentPart::Document(document) => {
                        media::to_oc_user_document(document, capabilities)
                    }
                })
                .collect();
            oc_msg::Message::user_parts(parts)
        }
        Message::Assistant(assistant) => {
            oc_msg::Message::Assistant(to_oc_assistant_message(assistant))
        }
        Message::Tool(tool) => oc_msg::Message::Tool(to_oc_tool_message(tool, capabilities)),
    }
}

fn to_oc_native(value: Option<serde_json::Value>) -> Option<opencode_ai::NativeMetadata> {
    value.and_then(|value| serde_json::from_value(value).ok())
}

fn from_oc_native(native: Option<opencode_ai::NativeMetadata>) -> Option<serde_json::Value> {
    native.and_then(|value| serde_json::to_value(value).ok())
}

fn to_oc_cache(cache: Option<serde_json::Value>) -> Option<CacheHint> {
    let value = cache?;
    if value.get("type").and_then(serde_json::Value::as_str) != Some("ephemeral") {
        return None;
    }
    serde_json::from_value(value).ok()
}

fn from_oc_cache(cache: Option<CacheHint>) -> Option<serde_json::Value> {
    cache.and_then(|value| serde_json::to_value(value).ok())
}

fn to_oc_text_part(text: TextPart) -> oc_msg::TextPart {
    oc_msg::TextPart {
        text: text.text,
        cache: to_oc_cache(text.cache),
        native: to_oc_native(text.native),
    }
}

pub(crate) fn to_oc_assistant_message(assistant: AssistantMessage) -> oc_msg::AssistantMessage {
    let AssistantMessage { content, native } = assistant;
    let parts = content
        .into_iter()
        .filter_map(|part| match part {
            AssistantContentPart::Text(text) => {
                Some(oc_msg::AssistantContentPart::Text(to_oc_text_part(text)))
            }
            AssistantContentPart::Reasoning(reasoning) => {
                let cache = to_oc_cache(reasoning.cache);
                Some(oc_msg::AssistantContentPart::Reasoning(
                    oc_msg::ReasoningPart {
                        text: reasoning.text,
                        encrypted: reasoning.encrypted,
                        cache,
                        native: to_oc_native(reasoning.native),
                    },
                ))
            }
            AssistantContentPart::ToolCall(call) => {
                let cache = to_oc_cache(call.cache);
                Some(oc_msg::AssistantContentPart::ToolCall(
                    oc_msg::ToolCallPart {
                        id: call.id,
                        name: call.name,
                        namespace: call.namespace,
                        input: call.input,
                        provider_executed: call.provider_executed,
                        cache,
                        native: to_oc_native(call.native),
                    },
                ))
            }
            AssistantContentPart::Other => None,
        })
        .collect();
    let mut message = oc_msg::AssistantMessage::new(parts);
    message.native = to_oc_native(native);
    message
}

fn from_oc_text_part(text: oc_msg::TextPart) -> TextPart {
    TextPart {
        text: text.text,
        cache: from_oc_cache(text.cache),
        native: from_oc_native(text.native),
    }
}

fn from_oc_assistant_message(assistant: oc_msg::AssistantMessage) -> AssistantMessage {
    let oc_msg::AssistantMessage { content, native } = assistant;
    let parts = content
        .into_iter()
        .map(|part| match part {
            oc_msg::AssistantContentPart::Text(text) => {
                AssistantContentPart::Text(from_oc_text_part(text))
            }
            oc_msg::AssistantContentPart::Reasoning(reasoning) => {
                let cache = from_oc_cache(reasoning.cache);
                AssistantContentPart::Reasoning(ReasoningPart {
                    text: reasoning.text,
                    encrypted: reasoning.encrypted,
                    cache,
                    native: from_oc_native(reasoning.native),
                })
            }
            oc_msg::AssistantContentPart::ToolCall(call) => {
                let cache = from_oc_cache(call.cache);
                AssistantContentPart::ToolCall(ToolCallPart {
                    id: call.id,
                    name: call.name,
                    namespace: call.namespace,
                    input: call.input,
                    provider_executed: call.provider_executed,
                    cache,
                    native: from_oc_native(call.native),
                })
            }
            _ => AssistantContentPart::Other,
        })
        .collect();
    AssistantMessage {
        content: parts,
        native: from_oc_native(native),
    }
}

fn to_oc_tool_message(
    tool: ToolMessage,
    capabilities: media::MediaCapabilities,
) -> oc_msg::ToolMessage {
    let parts = tool
        .content
        .into_iter()
        .map(|ToolResultPart { id, name, value }| {
            let value = media::to_oc_tool_result_value(value, capabilities);
            oc_msg::ToolResultPart::new(id, name, value)
        })
        .collect();
    oc_msg::ToolMessage { content: parts }
}

fn to_oc_tool_entry(entry: ToolEntry) -> oc_tools::ToolEntry {
    match entry {
        ToolEntry::Tool(definition) => {
            let ToolDefinition {
                name,
                description,
                input_schema,
            } = *definition;
            oc_tools::ToolEntry::Tool(Box::new(oc_tools::ToolDefinition::new(
                name,
                description,
                input_schema,
            )))
        }
    }
}

fn from_oc_usage(usage: OcUsage) -> ModelUsage {
    ModelUsage {
        input_tokens: usage.input_tokens,
        output_tokens: usage.output_tokens,
        cache_read_input_tokens: usage.cache_read_input_tokens,
        cache_write_input_tokens: usage.cache_write_input_tokens,
    }
}

fn from_oc_finish(finish: OcFinishDetails) -> FinishDetails {
    let reason = match finish.reason {
        OcFinishReason::Stop => FinishReason::Stop,
        OcFinishReason::Length => FinishReason::Length,
        OcFinishReason::ToolCalls => FinishReason::ToolCalls,
        OcFinishReason::ContentFilter => FinishReason::ContentFilter,
        OcFinishReason::Error => FinishReason::Error,
        other => FinishReason::Other(format!("{other:?}")),
    };
    FinishDetails {
        reason,
        raw: finish.raw,
    }
}

fn from_oc_stream_event(event: StreamEvent) -> ModelStreamEvent {
    match event {
        StreamEvent::TextStart(ev) => ModelStreamEvent::TextStart(TextStartEvent {
            id: ev.id,
            native: from_oc_native(ev.native),
        }),
        StreamEvent::TextDelta(ev) => ModelStreamEvent::TextDelta(TextDeltaEvent {
            id: ev.id,
            text: ev.text,
            native: from_oc_native(ev.native),
        }),
        StreamEvent::TextEnd(ev) => ModelStreamEvent::TextEnd(TextEndEvent {
            id: ev.id,
            text: ev.text,
            native: from_oc_native(ev.native),
        }),
        StreamEvent::ReasoningStart(ev) => ModelStreamEvent::ReasoningStart(ReasoningStartEvent {
            id: ev.id,
            native: from_oc_native(ev.native),
        }),
        StreamEvent::ReasoningDelta(ev) => ModelStreamEvent::ReasoningDelta(ReasoningDeltaEvent {
            id: ev.id,
            text: ev.text,
            native: from_oc_native(ev.native),
        }),
        StreamEvent::ReasoningEnd(ev) => ModelStreamEvent::ReasoningEnd(ReasoningEndEvent {
            id: ev.id,
            text: ev.text,
            native: from_oc_native(ev.native),
        }),
        StreamEvent::ToolCall(ev) => ModelStreamEvent::ToolCall(ToolCallEvent {
            id: ev.id,
            name: ev.name,
            namespace: ev.namespace,
            input: ev.input,
            provider_executed: ev.provider_executed,
            native: from_oc_native(ev.native),
        }),
        StreamEvent::ToolInputError(ev) => ModelStreamEvent::ToolInputError(ToolInputErrorEvent {
            id: ev.id,
            name: ev.name,
            namespace: ev.namespace,
            raw: ev.raw,
        }),
        StreamEvent::StepFinish(ev) => ModelStreamEvent::StepFinish(StepFinishEvent {
            usage: ev.usage.map(from_oc_usage),
        }),
        StreamEvent::Finish(ev) => ModelStreamEvent::Finish(FinishEvent {
            finish: from_oc_finish(ev.finish),
            usage: ev.usage.map(from_oc_usage),
            message: ev.message.map(from_oc_assistant_message),
            native: from_oc_native(ev.native),
        }),
        _ => ModelStreamEvent::Other,
    }
}
