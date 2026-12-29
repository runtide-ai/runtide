// SPDX-License-Identifier: Apache-2.0

//! Span, tool-result, and user-content projection helpers.

use std::collections::HashMap;

use crate::content::project_tool_result;
use crate::events::{content_text, data_str, user_message_texts};
use crate::media::ResolvedMediaFile;
use crate::model::{
    AssistantContentPart, AssistantMessage, Message, ReasoningPart, TextPart, ToolCallPart,
    ToolMessage, ToolResultPart, ToolResultValue, UserContentPart,
};
use crate::{HarnessError, StoredEvent};
use serde_json::Value;

use super::AttemptState;

fn truncate_tool_value(value: ToolResultValue) -> ToolResultValue {
    match value {
        ToolResultValue::Text { text } => ToolResultValue::Text {
            text: crate::truncation::truncate_tool_result(&text),
        },
        ToolResultValue::Error { text } => ToolResultValue::Error {
            text: crate::truncation::truncate_tool_result(&text),
        },
        ToolResultValue::Content { mut content } => {
            for part in &mut content {
                if let UserContentPart::Text(text) = part {
                    text.text = crate::truncation::truncate_tool_result(&text.text);
                }
            }
            ToolResultValue::Content { content }
        }
    }
}

pub(super) fn tool_results(
    events: &[StoredEvent],
    thread_id: &str,
    resolved_files: &HashMap<String, ResolvedMediaFile>,
) -> HashMap<String, ToolResultValue> {
    let mut results = HashMap::new();
    for event in events {
        if let Some(thread) = &event.thread_id
            && thread != thread_id
        {
            continue;
        }
        let id = match event.event_type.as_str() {
            "agent.tool_result" => data_str(&event.data, "tool_use_id"),
            "agent.mcp_tool_result" => data_str(&event.data, "mcp_tool_use_id"),
            "user.custom_tool_result" => data_str(&event.data, "custom_tool_use_id"),
            _ => None,
        };
        let Some(id) = id else {
            continue;
        };
        let is_error = event
            .data
            .get("is_error")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let value = project_tool_result(is_error, event.data.get("content"), resolved_files);
        results.insert(id.to_owned(), truncate_tool_value(value));
    }
    results
}

pub(super) fn user_content(
    content: Option<&Value>,
    resolved_files: &HashMap<String, ResolvedMediaFile>,
) -> Vec<UserContentPart> {
    crate::content::project_user_content(content, resolved_files)
}

/// Projects an input event that reaches model context.
///
/// Returns `None` for non-input events, primary-thread received messages, or inputs with no
/// model-visible content.
pub(super) fn input_event_message(
    event: &StoredEvent,
    resolved_files: &HashMap<String, ResolvedMediaFile>,
) -> Option<Message> {
    match event.event_type.as_str() {
        "user.message" => {
            let content = user_content(event.data.get("content"), resolved_files);
            (!content.is_empty()).then_some(Message::user_parts(content))
        }
        "user.define_outcome" => {
            crate::outcome::render_outcome_message(&event.data).map(Message::user)
        }
        // Only child threads receive delegated prompts (from_agent_name is omitted when the
        // sender is the primary thread); primary-thread received messages are excluded because
        // the matching send_to_agent / spawn_inline_agent tool_result carries the output.
        "agent.thread_message_received" => {
            if event.data.get("from_agent_name").is_some() {
                return None;
            }
            let content = user_content(event.data.get("content"), resolved_files);
            (!content.is_empty()).then_some(Message::user_parts(content))
        }
        "system.message" => {
            let text = content_text(event.data.get("content"));
            (!text.is_empty()).then_some(Message::system(text))
        }
        _ => None,
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn project_span(
    events: &[StoredEvent],
    index: usize,
    start_id: &str,
    thread_id: &str,
    attempts: &HashMap<String, AttemptState>,
    route_provider: &str,
    route_model: &str,
    results: &HashMap<String, ToolResultValue>,
    resolved_files: &HashMap<String, ResolvedMediaFile>,
) -> Result<(Vec<Message>, usize, bool), HarnessError> {
    let mut end_index = index + 1;
    while end_index < events.len() {
        let candidate = &events[end_index];
        if candidate
            .thread_id
            .as_deref()
            .is_none_or(|t| t == thread_id)
            && candidate.event_type == "span.model_request_end"
            && data_str(&candidate.data, "model_request_start_id") == Some(start_id)
        {
            break;
        }
        end_index += 1;
    }
    let mut content: Vec<AssistantContentPart> = Vec::new();
    if let Some(attempt) = attempts.get(start_id)
        && attempt.provider_id == route_provider
        && attempt.wire_model == route_model
        && let Some(message) = &attempt.message
    {
        for part in &message.content {
            if let AssistantContentPart::Reasoning(reasoning) = part {
                content.push(AssistantContentPart::Reasoning(ReasoningPart {
                    text: reasoning.text.clone(),
                    encrypted: reasoning.encrypted.clone(),
                    cache: reasoning.cache.clone(),
                    native: reasoning.native.clone(),
                }));
            }
        }
    }
    let mut calls: Vec<(String, String)> = Vec::new();
    let mut deferred_inputs: Vec<&StoredEvent> = Vec::new();
    for inner in &events[index + 1..end_index.min(events.len())] {
        if let Some(thread) = &inner.thread_id
            && thread != thread_id
        {
            continue;
        }
        match inner.event_type.as_str() {
            "agent.message" => {
                let texts = user_message_texts(&inner.data);
                for text in texts {
                    content.push(AssistantContentPart::Text(TextPart::new(text)));
                }
            }
            "agent.tool_use" | "agent.custom_tool_use" => {
                let Some(name) = data_str(&inner.data, "name") else {
                    continue;
                };
                let input = inner
                    .data
                    .get("input")
                    .cloned()
                    .unwrap_or_else(|| serde_json::json!({}));
                content.push(AssistantContentPart::ToolCall(ToolCallPart::new(
                    inner.id.clone(),
                    name,
                    input,
                )));
                calls.push((inner.id.clone(), name.to_owned()));
            }
            // Extension thinking content is display/audit data only and never model context.
            crate::events::RUNTIDE_THINKING_EVENT_TYPE => {}
            "agent.mcp_tool_use" => {
                let Some(name) = data_str(&inner.data, "name") else {
                    continue;
                };
                let Some(server_name) = data_str(&inner.data, "mcp_server_name") else {
                    continue;
                };
                let composed = format!("{server_name}_{name}");
                let input = inner
                    .data
                    .get("input")
                    .cloned()
                    .unwrap_or_else(|| serde_json::json!({}));
                content.push(AssistantContentPart::ToolCall(ToolCallPart::new(
                    inner.id.clone(),
                    composed.clone(),
                    input,
                )));
                calls.push((inner.id.clone(), composed));
            }
            "user.message"
            | "user.define_outcome"
            | "agent.thread_message_received"
            | "system.message" => deferred_inputs.push(inner),
            _ => {}
        }
    }
    let mut messages = Vec::new();
    let assistant_added = !content.is_empty();
    if assistant_added {
        messages.push(Message::Assistant(AssistantMessage::new(content)));
    }
    if !calls.is_empty() {
        let mut tool_parts = Vec::with_capacity(calls.len());
        for (call_id, name) in calls {
            let Some(value) = results.get(&call_id) else {
                return Err(HarnessError::MissingToolResult(call_id));
            };
            tool_parts.push(ToolResultPart::new(call_id, name, value.clone()));
        }
        messages.push(Message::Tool(ToolMessage {
            content: tool_parts,
        }));
    }
    for input in deferred_inputs {
        if let Some(message) = input_event_message(input, resolved_files) {
            messages.push(message);
        }
    }
    let next_index = if end_index < events.len() {
        end_index + 1
    } else {
        end_index
    };
    Ok((messages, next_index, assistant_added))
}
