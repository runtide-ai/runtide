// SPDX-License-Identifier: Apache-2.0

//! Canonical event builders matching the Managed Agents wire schema.

use ma_api::ids::{IdPrefix, new_id};
use ma_api::resources::format_timestamp;
use serde_json::{Value, json};
use time::OffsetDateTime;

use crate::EventDraft;

mod threads;
pub use self::threads::*;

/// Returns the current RFC 3339 millisecond timestamp used on wire events.
#[must_use]
pub fn now_timestamp() -> String {
    format_timestamp(OffsetDateTime::now_utc())
}

fn timestamp_at(timestamp: &str) -> String {
    if timestamp.is_empty() {
        now_timestamp()
    } else {
        timestamp.to_owned()
    }
}

fn base_event(event_type: &str, id: String, timestamp: &str) -> serde_json::Map<String, Value> {
    let mut map = serde_json::Map::new();
    map.insert("type".to_owned(), Value::String(event_type.to_owned()));
    map.insert("id".to_owned(), Value::String(id.clone()));
    map.insert(
        "processed_at".to_owned(),
        Value::String(timestamp_at(timestamp)),
    );
    map
}

fn draft(event_type: &str, payload: serde_json::Map<String, Value>) -> EventDraft {
    let id = payload
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    EventDraft {
        id,
        event_type: event_type.to_owned(),
        payload: Value::Object(payload),
        thread_id: None,
    }
}

/// Builds `session.status_running`.
#[must_use]
pub fn status_running(timestamp: &str) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    draft(
        "session.status_running",
        base_event("session.status_running", id, timestamp),
    )
}

/// Builds `session.status_rescheduled`.
#[must_use]
pub fn status_rescheduled(timestamp: &str) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    draft(
        "session.status_rescheduled",
        base_event("session.status_rescheduled", id, timestamp),
    )
}

/// Builds `session.status_idle` with the supplied stop reason.
#[must_use]
pub fn status_idle(stop_reason: Value, timestamp: &str) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    let mut map = base_event("session.status_idle", id, timestamp);
    map.insert("stop_reason".to_owned(), stop_reason);
    draft("session.status_idle", map)
}

/// Canonical session event type emitted for cumulative session usage snapshots.
pub const SESSION_USAGE_EVENT_TYPE: &str = "session.usage";

/// Builds `session.usage` with the cumulative session usage snapshot.
#[must_use]
pub fn session_usage(usage: &Value, timestamp: &str) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    let mut map = base_event(SESSION_USAGE_EVENT_TYPE, id, timestamp);
    map.insert("usage".to_owned(), usage.clone());
    draft(SESSION_USAGE_EVENT_TYPE, map)
}

/// Builds `session.status_terminated`.
#[must_use]
pub fn status_terminated(timestamp: &str) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    draft(
        "session.status_terminated",
        base_event("session.status_terminated", id, timestamp),
    )
}

/// Canonical session event type emitted when a session is deleted.
pub const SESSION_DELETED_EVENT_TYPE: &str = "session.deleted";

/// Builds `session.deleted` with the strict official envelope
/// (`type`, `id`, `processed_at`; no extra fields).
#[must_use]
pub fn session_deleted(timestamp: &str) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    draft(
        SESSION_DELETED_EVENT_TYPE,
        base_event(SESSION_DELETED_EVENT_TYPE, id, timestamp),
    )
}

/// Builds `session.error` for an MCP boundary failure with the server name.
#[must_use]
pub fn session_mcp_error(
    error_type: &str,
    message: &str,
    retry_status: &str,
    mcp_server_name: &str,
    timestamp: &str,
) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    let mut map = base_event("session.error", id, timestamp);
    map.insert(
        "error".to_owned(),
        json!({
            "type": error_type,
            "message": message,
            "retry_status": {"type": retry_status},
            "mcp_server_name": mcp_server_name,
        }),
    );
    draft("session.error", map)
}

/// Builds `session.error` with official error type and retry status.
#[must_use]
pub fn session_error(
    error_type: &str,
    message: &str,
    retry_status: &str,
    timestamp: &str,
) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    let mut map = base_event("session.error", id, timestamp);
    map.insert(
        "error".to_owned(),
        json!({
            "type": error_type,
            "message": message,
            "retry_status": {"type": retry_status},
        }),
    );
    draft("session.error", map)
}

/// Builds `span.model_request_start`.
#[must_use]
pub fn model_request_start(timestamp: &str) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    draft(
        "span.model_request_start",
        base_event("span.model_request_start", id, timestamp),
    )
}

/// Builds `span.model_request_end` for a model attempt.
#[must_use]
pub fn model_request_end(
    start_event_id: &str,
    is_error: bool,
    usage: &Value,
    timestamp: &str,
) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    let mut map = base_event("span.model_request_end", id, timestamp);
    map.insert("is_error".to_owned(), Value::Bool(is_error));
    map.insert("model_usage".to_owned(), usage.clone());
    map.insert(
        "model_request_start_id".to_owned(),
        Value::String(start_event_id.to_owned()),
    );
    draft("span.model_request_end", map)
}

/// Builds `agent.message` from text parts.
#[must_use]
pub fn agent_message(texts: &[String], timestamp: &str) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    let mut map = base_event("agent.message", id, timestamp);
    let content: Vec<Value> = texts
        .iter()
        .filter(|text| !text.is_empty())
        .map(|text| json!({"type": "text", "text": text}))
        .collect();
    map.insert("content".to_owned(), Value::Array(content));
    draft("agent.message", map)
}

/// Canonical session event type for context compaction checkpoints (ADR 0039).
pub const THREAD_CONTEXT_COMPACTED_EVENT_TYPE: &str = "agent.thread_context_compacted";

/// Builds a canonical `user.message` event from text blocks.
#[must_use]
pub fn user_message(texts: &[String], timestamp: &str) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    let mut map = base_event("user.message", id, timestamp);
    let content: Vec<Value> = texts
        .iter()
        .filter(|text| !text.is_empty())
        .map(|text| json!({"type": "text", "text": text}))
        .collect();
    map.insert("content".to_owned(), Value::Array(content));
    draft("user.message", map)
}

/// Builds the official `agent.thinking` progress event (no reasoning content).
#[must_use]
pub fn agent_thinking(timestamp: &str) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    draft(
        "agent.thinking",
        base_event("agent.thinking", id, timestamp),
    )
}

/// Canonical event type for the optional Runtide thinking-content extension (ADR 0059).
pub const RUNTIDE_THINKING_EVENT_TYPE: &str = "runtide.thinking";

/// Builds a `runtide.thinking` extension event with its exact payload shape.
///
/// Extension events are server-generated only; public event writes reject this type.
#[must_use]
pub fn runtide_thinking(text: &str, truncated: bool, timestamp: &str) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    let mut map = base_event(RUNTIDE_THINKING_EVENT_TYPE, id, timestamp);
    map.insert("text".to_owned(), Value::String(text.to_owned()));
    map.insert("truncated".to_owned(), Value::Bool(truncated));
    draft(RUNTIDE_THINKING_EVENT_TYPE, map)
}

/// Builds `agent.tool_use` for a built-in tool.
#[must_use]
pub fn agent_tool_use(
    name: &str,
    input: &Value,
    evaluated_permission: Option<&str>,
    timestamp: &str,
) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    let mut map = base_event("agent.tool_use", id, timestamp);
    map.insert("name".to_owned(), Value::String(name.to_owned()));
    map.insert("input".to_owned(), input.clone());
    if let Some(permission) = evaluated_permission {
        map.insert(
            "evaluated_permission".to_owned(),
            Value::String(permission.to_owned()),
        );
    }
    draft("agent.tool_use", map)
}

/// Builds `agent.custom_tool_use`.
#[must_use]
pub fn agent_custom_tool_use(name: &str, input: &Value, timestamp: &str) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    let mut map = base_event("agent.custom_tool_use", id, timestamp);
    map.insert("name".to_owned(), Value::String(name.to_owned()));
    map.insert("input".to_owned(), input.clone());
    draft("agent.custom_tool_use", map)
}

/// Builds `agent.mcp_tool_use` for an MCP tool call.
#[must_use]
pub fn agent_mcp_tool_use(
    name: &str,
    mcp_server_name: &str,
    input: &Value,
    evaluated_permission: Option<&str>,
    timestamp: &str,
) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    let mut map = base_event("agent.mcp_tool_use", id, timestamp);
    map.insert("name".to_owned(), Value::String(name.to_owned()));
    map.insert(
        "mcp_server_name".to_owned(),
        Value::String(mcp_server_name.to_owned()),
    );
    map.insert("input".to_owned(), input.clone());
    if let Some(permission) = evaluated_permission {
        map.insert(
            "evaluated_permission".to_owned(),
            Value::String(permission.to_owned()),
        );
    }
    draft("agent.mcp_tool_use", map)
}

/// Builds `agent.mcp_tool_result`.
#[must_use]
pub fn agent_mcp_tool_result(
    mcp_tool_use_id: &str,
    content: &Value,
    is_error: bool,
    timestamp: &str,
) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    let mut map = base_event("agent.mcp_tool_result", id, timestamp);
    map.insert(
        "mcp_tool_use_id".to_owned(),
        Value::String(mcp_tool_use_id.to_owned()),
    );
    if let Some(blocks) = content.as_array() {
        if !blocks.is_empty() {
            map.insert("content".to_owned(), Value::Array(blocks.clone()));
        }
    } else if let Some(text) = content.as_str()
        && !text.is_empty()
    {
        map.insert(
            "content".to_owned(),
            json!([{"type": "text", "text": text}]),
        );
    }
    map.insert("is_error".to_owned(), Value::Bool(is_error));
    draft("agent.mcp_tool_result", map)
}

/// Builds `agent.tool_result` from canonical tool-result content blocks.
#[must_use]
pub fn agent_tool_result_blocks(
    tool_use_id: &str,
    content: &[Value],
    is_error: bool,
    timestamp: &str,
) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    let mut map = base_event("agent.tool_result", id, timestamp);
    map.insert(
        "tool_use_id".to_owned(),
        Value::String(tool_use_id.to_owned()),
    );
    if content.is_empty() {
        map.insert("content".to_owned(), Value::Array(Vec::new()));
    } else {
        map.insert("content".to_owned(), Value::Array(content.to_vec()));
    }
    map.insert("is_error".to_owned(), Value::Bool(is_error));
    draft("agent.tool_result", map)
}

/// Builds `agent.tool_result`.
#[must_use]
pub fn agent_tool_result(
    tool_use_id: &str,
    content_text: &str,
    is_error: bool,
    timestamp: &str,
) -> EventDraft {
    let content = [json!({"type": "text", "text": content_text})];
    agent_tool_result_blocks(tool_use_id, &content, is_error, timestamp)
}

/// Extracts text blocks, search-result text, and deterministic media placeholders from a
/// canonical content array.
#[must_use]
pub fn content_text(content: Option<&Value>) -> String {
    crate::content::content_text(content)
}

/// Extracts one deterministic text entry per `user.message` content block.
#[must_use]
pub fn user_message_texts(data: &Value) -> Vec<String> {
    crate::content::user_message_texts(data)
}

/// Returns a field as string if present.
#[must_use]
pub fn data_str<'a>(data: &'a Value, field: &str) -> Option<&'a str> {
    data.get(field).and_then(Value::as_str)
}

/// Builds a stop reason object.
#[must_use]
pub fn stop_reason(kind: &str) -> Value {
    json!({"type": kind})
}

/// Maps a model finish reason onto the Managed Agents session stop reason.
///
/// Content-filter and explicit `refusal` finishes map to `{"type": "refusal"}`;
/// all other normal turn completions map to `{"type": "end_turn"}`.
#[must_use]
pub fn stop_reason_for_finish(finish: &crate::model::FinishDetails) -> Value {
    let is_refusal = finish.reason == crate::model::FinishReason::ContentFilter
        || matches!(
            &finish.reason,
            crate::model::FinishReason::Other(raw) if raw.eq_ignore_ascii_case("refusal")
        )
        || finish
            .raw
            .as_deref()
            .is_some_and(|raw| raw.eq_ignore_ascii_case("refusal"));
    if is_refusal {
        stop_reason("refusal")
    } else {
        stop_reason("end_turn")
    }
}

/// Builds a requires_action stop reason.
#[must_use]
pub fn requires_action(event_ids: &[String]) -> Value {
    json!({"type": "requires_action", "event_ids": event_ids})
}

/// Builds an `agent.thread_context_compacted` checkpoint event.
///
/// The stored payload carries internal checkpoint fields alongside the official envelope;
/// [`public_event_payload`] strips them on public wire projections.
#[must_use]
#[allow(clippy::too_many_arguments)]
pub fn thread_context_compacted(
    summary: &str,
    boundary_seq: i64,
    boundary_event_id: Option<&str>,
    tokens_before: u64,
    trigger: &str,
    timestamp: &str,
) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    let mut map = base_event(THREAD_CONTEXT_COMPACTED_EVENT_TYPE, id, timestamp);
    map.insert("summary".to_owned(), Value::String(summary.to_owned()));
    map.insert("boundary_seq".to_owned(), json!(boundary_seq));
    if let Some(boundary_event_id) = boundary_event_id {
        map.insert(
            "boundary_event_id".to_owned(),
            Value::String(boundary_event_id.to_owned()),
        );
    }
    map.insert("tokens_before".to_owned(), json!(tokens_before));
    map.insert("trigger".to_owned(), Value::String(trigger.to_owned()));
    draft(THREAD_CONTEXT_COMPACTED_EVENT_TYPE, map)
}

/// Projects a stored event payload onto its public official wire shape.
///
/// Compaction checkpoint internals (`summary`, `boundary_seq`, ...) stay server-side so public
/// session event streams match the pinned OpenAPI event schema.
#[must_use]
pub fn public_event_payload(event_type: &str, data: &Value) -> Value {
    if event_type != THREAD_CONTEXT_COMPACTED_EVENT_TYPE {
        return data.clone();
    }
    let mut map = serde_json::Map::new();
    for key in ["type", "id", "processed_at"] {
        if let Some(value) = data.get(key) {
            map.insert(key.to_owned(), value.clone());
        }
    }
    Value::Object(map)
}

/// Builds a `user.custom_tool_result` event for a client-executed custom tool call.
#[must_use]
pub fn user_custom_tool_result(
    custom_tool_use_id: &str,
    content_text: &str,
    is_error: bool,
    timestamp: &str,
) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    let mut map = base_event("user.custom_tool_result", id, timestamp);
    map.insert(
        "custom_tool_use_id".to_owned(),
        Value::String(custom_tool_use_id.to_owned()),
    );
    map.insert(
        "content".to_owned(),
        json!([{"type": "text", "text": content_text}]),
    );
    map.insert("is_error".to_owned(), Value::Bool(is_error));
    draft("user.custom_tool_result", map)
}
