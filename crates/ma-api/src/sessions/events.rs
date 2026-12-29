// SPDX-License-Identifier: Apache-2.0

//! Sendable session event parsing, including canonical params and ordering rules.

use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::error::ApiError;

use super::content::{ContentKind, require_content_blocks, validate_content_blocks_value};
use super::{
    MAX_INITIAL_EVENTS, MAX_SEND_EVENTS, invalid, reject_unknown_keys, require_non_empty,
    require_object, require_string,
};

/// Request body for sending events to a session.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SendEventsRequest {
    /// Sendable events.
    pub events: Vec<Value>,
}

/// A validated sendable event.
#[derive(Debug, Clone)]
pub struct ParsedEvent {
    /// Optional caller-provided event ID (used for event-level deduplication).
    pub id: Option<String>,
    /// Event type.
    pub event_type: String,
    /// Canonical event params including `type`.
    pub params: Map<String, Value>,
}

/// Validates deployment initial events (`user.message`, `user.define_outcome`,
/// or `system.message`) with the same ordering rules as send-events.
pub fn parse_deployment_initial_events(events: &[Value]) -> Result<Vec<ParsedEvent>, ApiError> {
    if events.is_empty() {
        return Err(invalid("initial_events must contain at least one event"));
    }
    if events.len() > MAX_INITIAL_EVENTS {
        return Err(invalid(format!(
            "initial_events must contain at most {MAX_INITIAL_EVENTS} events"
        )));
    }
    let mut parsed = Vec::with_capacity(events.len());
    for (index, event) in events.iter().enumerate() {
        if event
            .as_object()
            .is_some_and(|object| object.contains_key("id"))
        {
            return Err(invalid(format!(
                "initial_events[{index}].id is not supported"
            )));
        }
        let parsed_event = parse_event_params(event, &format!("initial_events[{index}]"))?;
        if !matches!(
            parsed_event.event_type.as_str(),
            "user.message" | "user.define_outcome" | "system.message"
        ) {
            return Err(invalid(format!(
                "initial_events[{index}].type {:?} is not supported",
                parsed_event.event_type
            )));
        }
        parsed.push(parsed_event);
    }
    let system_indexes: Vec<usize> = parsed
        .iter()
        .enumerate()
        .filter(|(_, event)| event.event_type == "system.message")
        .map(|(index, _)| index)
        .collect();
    if system_indexes.len() > 1 {
        return Err(invalid(
            "at most one system.message event is allowed in initial_events",
        ));
    }
    if let Some(index) = system_indexes.first().copied() {
        if index != parsed.len() - 1 {
            return Err(invalid(
                "system.message must be the final event in initial_events",
            ));
        }
        let preceding = index.checked_sub(1).and_then(|prev| parsed.get(prev));
        if !preceding.is_some_and(|event| event.event_type == "user.message") {
            return Err(invalid(
                "system.message must immediately follow user.message in initial_events",
            ));
        }
    }
    Ok(parsed)
}

/// Validates a send-events batch, including system.message ordering rules.
pub fn parse_send_events(request: &SendEventsRequest) -> Result<Vec<ParsedEvent>, ApiError> {
    if request.events.is_empty() {
        return Err(invalid("events must contain at least one event"));
    }
    if request.events.len() > MAX_SEND_EVENTS {
        return Err(invalid(format!(
            "events must contain at most {MAX_SEND_EVENTS} events"
        )));
    }
    let mut parsed = Vec::with_capacity(request.events.len());
    for (index, event) in request.events.iter().enumerate() {
        parsed.push(parse_event_params(event, &format!("events[{index}]"))?);
    }
    let system_indexes: Vec<usize> = parsed
        .iter()
        .enumerate()
        .filter(|(_, event)| event.event_type == "system.message")
        .map(|(index, _)| index)
        .collect();
    if system_indexes.len() > 1 {
        return Err(invalid(
            "at most one system.message event is allowed per request",
        ));
    }
    if let Some(index) = system_indexes.first().copied() {
        if index != parsed.len() - 1 {
            return Err(invalid(
                "system.message must be the final event in the request",
            ));
        }
        let preceding = index.checked_sub(1).and_then(|prev| parsed.get(prev));
        if !preceding.is_some_and(|event| {
            matches!(
                event.event_type.as_str(),
                "user.message" | "user.tool_result" | "user.custom_tool_result"
            )
        }) {
            return Err(invalid(
                "system.message must immediately follow user.message, user.tool_result, or user.custom_tool_result",
            ));
        }
    }
    Ok(parsed)
}

fn parse_optional_thread_id(
    object: &Map<String, Value>,
    canonical: &mut Map<String, Value>,
    path: &str,
) -> Result<(), ApiError> {
    if let Some(thread) = object.get("session_thread_id") {
        match thread {
            Value::Null => {}
            Value::String(id) if !id.is_empty() && id.len() <= 128 => {
                canonical.insert("session_thread_id".to_owned(), Value::String(id.clone()));
            }
            Value::String(id) if !id.is_empty() => {
                return Err(invalid(format!(
                    "{path}.session_thread_id must be at most 128 characters"
                )));
            }
            _ => {
                return Err(invalid(format!(
                    "{path}.session_thread_id must be a non-empty string or null"
                )));
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_lines)]
pub(crate) fn parse_event_params(value: &Value, path: &str) -> Result<ParsedEvent, ApiError> {
    let object = require_object(value, path)?;
    let event_type = require_non_empty(object, "type", path)?;
    let id = match object.get("id") {
        None => None,
        Some(Value::String(id)) if !id.is_empty() && id.len() <= 128 => Some(id.clone()),
        Some(_) => return Err(invalid(format!("{path}.id must be 1-128 characters"))),
    };
    let mut canonical = Map::new();
    match event_type.as_str() {
        "user.message" => {
            reject_unknown_keys(object, &["type", "id", "content"], path)?;
            let content = require_content_blocks(object, "content", path, ContentKind::User)?;
            canonical.insert("type".to_owned(), json!("user.message"));
            canonical.insert("content".to_owned(), Value::Array(content));
        }
        "user.interrupt" => {
            reject_unknown_keys(object, &["type", "id", "session_thread_id"], path)?;
            canonical.insert("type".to_owned(), json!("user.interrupt"));
            parse_optional_thread_id(object, &mut canonical, path)?;
        }
        "user.tool_confirmation" => {
            reject_unknown_keys(
                object,
                &[
                    "type",
                    "id",
                    "tool_use_id",
                    "result",
                    "deny_message",
                    "session_thread_id",
                ],
                path,
            )?;
            let tool_use_id = require_non_empty(object, "tool_use_id", path)?;
            if tool_use_id.len() > 128 {
                return Err(invalid(format!(
                    "{path}.tool_use_id must be at most 128 characters"
                )));
            }
            let result = require_non_empty(object, "result", path)?;
            if !matches!(result.as_str(), "allow" | "deny") {
                return Err(invalid(format!("{path}.result must be allow or deny")));
            }
            canonical.insert("type".to_owned(), json!("user.tool_confirmation"));
            canonical.insert("tool_use_id".to_owned(), Value::String(tool_use_id));
            canonical.insert("result".to_owned(), Value::String(result.clone()));
            parse_optional_thread_id(object, &mut canonical, path)?;
            if let Some(message) = object.get("deny_message") {
                match message {
                    Value::Null => {}
                    Value::String(text) => {
                        if result != "deny" {
                            return Err(invalid(format!(
                                "{path}.deny_message is only allowed when result is deny"
                            )));
                        }
                        canonical.insert("deny_message".to_owned(), Value::String(text.clone()));
                    }
                    _ => {
                        return Err(invalid(format!(
                            "{path}.deny_message must be a string or null"
                        )));
                    }
                }
            }
        }
        "user.tool_result" | "user.custom_tool_result" => {
            let id_field = if event_type == "user.tool_result" {
                "tool_use_id"
            } else {
                "custom_tool_use_id"
            };
            reject_unknown_keys(
                object,
                &[
                    "type",
                    "id",
                    id_field,
                    "content",
                    "is_error",
                    "session_thread_id",
                ],
                path,
            )?;
            let use_id = require_non_empty(object, id_field, path)?;
            if use_id.len() > 128 {
                return Err(invalid(format!(
                    "{path}.{id_field} must be at most 128 characters"
                )));
            }
            canonical.insert("type".to_owned(), Value::String(event_type.clone()));
            canonical.insert(id_field.to_owned(), Value::String(use_id));
            parse_optional_thread_id(object, &mut canonical, path)?;
            if let Some(content) = object.get("content") {
                let blocks = validate_content_blocks_value(
                    content,
                    &format!("{path}.content"),
                    ContentKind::ToolResult,
                )?;
                canonical.insert("content".to_owned(), Value::Array(blocks));
            }
            if let Some(error) = object.get("is_error") {
                match error {
                    Value::Null | Value::Bool(_) => {
                        canonical.insert("is_error".to_owned(), error.clone());
                    }
                    _ => {
                        return Err(invalid(format!(
                            "{path}.is_error must be a boolean or null"
                        )));
                    }
                }
            }
        }
        "user.define_outcome" => {
            reject_unknown_keys(
                object,
                &["type", "id", "description", "rubric", "max_iterations"],
                path,
            )?;
            let description = require_string(object, "description", path)?;
            let rubric = object
                .get("rubric")
                .ok_or_else(|| invalid(format!("{path}.rubric is required")))?;
            validate_rubric(rubric, &format!("{path}.rubric"))?;
            canonical.insert("type".to_owned(), json!("user.define_outcome"));
            canonical.insert("description".to_owned(), Value::String(description));
            canonical.insert("rubric".to_owned(), rubric.clone());
            if let Some(max_iterations) = object.get("max_iterations") {
                match max_iterations {
                    Value::Null => {}
                    Value::Number(number) => {
                        let Some(value) = number.as_i64() else {
                            return Err(invalid(format!(
                                "{path}.max_iterations must be an integer"
                            )));
                        };
                        if !(1..=20).contains(&value) {
                            return Err(invalid(format!("{path}.max_iterations must be 1-20")));
                        }
                        canonical.insert("max_iterations".to_owned(), Value::Number(value.into()));
                    }
                    _ => {
                        return Err(invalid(format!(
                            "{path}.max_iterations must be an integer or null"
                        )));
                    }
                }
            }
        }
        "system.message" => {
            reject_unknown_keys(object, &["type", "id", "content"], path)?;
            let content = require_content_blocks(object, "content", path, ContentKind::System)?;
            canonical.insert("type".to_owned(), json!("system.message"));
            canonical.insert("content".to_owned(), Value::Array(content));
        }
        other => {
            return Err(invalid(format!("event type {other:?} is not sendable")));
        }
    }
    Ok(ParsedEvent {
        id,
        event_type,
        params: canonical,
    })
}

fn validate_rubric(value: &Value, path: &str) -> Result<(), ApiError> {
    let object = require_object(value, path)?;
    let kind = require_non_empty(object, "type", path)?;
    match kind.as_str() {
        "text" => {
            reject_unknown_keys(object, &["type", "content"], path)?;
            let content = require_string(object, "content", path)?;
            if content.len() > 262_144 {
                return Err(invalid(format!(
                    "{path}.content must be at most 262144 characters"
                )));
            }
        }
        "file" => {
            reject_unknown_keys(object, &["type", "file_id"], path)?;
            let _ = require_non_empty(object, "file_id", path)?;
        }
        other => {
            return Err(invalid(format!("{path}.type {other:?} is not supported")));
        }
    }
    Ok(())
}
