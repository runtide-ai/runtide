// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use ma_harness::EventDraft;
use ma_harness::StoredEvent;
use ma_harness::context::AttemptState;
use ma_harness::events;
use ma_harness::manifest::AttemptManifest;
use ma_harness::model::{AssistantMessage, ModelUsage};
use ma_store::harness::{HarnessToolCallRow, HarnessToolCallWrite};
use ma_store::sessions::NewSessionEvent;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

pub(super) fn mcp_text_content(text: &str) -> Value {
    json!([{"type": "text", "text": text}])
}

pub(super) fn snapshot_sha256(snapshot: &Value) -> String {
    match serde_json::to_vec(snapshot) {
        Ok(bytes) => hex::encode(Sha256::digest(&bytes)),
        Err(_) => String::new(),
    }
}

pub(super) fn tool_result_event(
    call: &HarnessToolCallRow,
    text: &str,
    is_error: bool,
    timestamp: &str,
) -> EventDraft {
    if call.family == "mcp" {
        events::agent_mcp_tool_result(
            &call.tool_use_id,
            &mcp_text_content(text),
            is_error,
            timestamp,
        )
    } else {
        events::agent_tool_result(&call.tool_use_id, text, is_error, timestamp)
    }
}

/// Materializes a canonical tool result from user-supplied content blocks.
///
/// Text-only results keep the legacy joined-text shape. Results containing image/document blocks
/// preserve the blocks in original order so model projection can deliver real media parts.
pub(super) fn tool_result_event_from_content(
    call: &HarnessToolCallRow,
    content: Option<&Value>,
    is_error: bool,
    timestamp: &str,
) -> EventDraft {
    if let Some(Value::Array(blocks)) = content {
        let has_media = blocks.iter().any(|block| {
            matches!(
                block.get("type").and_then(Value::as_str),
                Some("image" | "document")
            )
        });
        if has_media {
            return if call.family == "mcp" {
                events::agent_mcp_tool_result(
                    &call.tool_use_id,
                    &Value::Array(blocks.clone()),
                    is_error,
                    timestamp,
                )
            } else {
                events::agent_tool_result_blocks(&call.tool_use_id, blocks, is_error, timestamp)
            };
        }
    }
    let text = events::content_text(content);
    tool_result_event(call, &text, is_error, timestamp)
}

pub(super) fn route_result_parts<'a>(provider: &'a str, model: &'a str) -> (&'a str, &'a str) {
    (provider, model)
}

pub(super) fn apply_event_id(draft: &mut EventDraft, id: Option<&str>) {
    let Some(id) = id else {
        return;
    };
    draft.id = id.to_owned();
    if let Some(payload) = draft.payload.as_object_mut() {
        payload.insert("id".to_owned(), Value::String(id.to_owned()));
    }
}

pub(super) fn new_event(draft: EventDraft) -> NewSessionEvent {
    NewSessionEvent {
        id: draft.id,
        event_type: draft.event_type,
        payload: draft.payload,
        thread_id: draft.thread_id,
        outcome: None,
    }
}

pub(super) fn work_generation_matches(call_generation: Option<i64>, work_generation: i64) -> bool {
    call_generation.is_none_or(|generation| {
        generation == work_generation || (generation == 0 && work_generation == 1)
    })
}

pub(super) fn is_open_call(state: &str) -> bool {
    matches!(
        state,
        "pending_confirmation" | "dispatched" | "waiting_custom_result" | "waiting_thread"
    )
}

pub(super) fn completed_call(
    tool_use_id: &str,
    family: &str,
    name: &str,
    result_event_id: String,
) -> HarnessToolCallWrite {
    HarnessToolCallWrite {
        tool_use_id: tool_use_id.to_owned(),
        family: family.to_owned(),
        name: name.to_owned(),
        state: "completed".to_owned(),
        work_id: None,
        claim_generation: None,
        result_event_id: Some(result_event_id),
        mcp_snapshot_sha256: None,
        child_thread_id: None,
    }
}

pub(super) fn park_state(
    open_calls: &[HarnessToolCallRow],
    writes: &[HarnessToolCallWrite],
) -> &'static str {
    let written_state = |tool_use_id: &str| {
        writes
            .iter()
            .rev()
            .find(|write| write.tool_use_id == tool_use_id)
            .map(|write| write.state.as_str())
    };
    let has_state = |target: &str| {
        writes.iter().any(|call| call.state == target)
            || open_calls
                .iter()
                .any(|call| call.state == target && written_state(&call.tool_use_id).is_none())
    };
    if has_state("pending_confirmation") {
        "waiting_confirmation"
    } else if has_state("waiting_custom_result") {
        "waiting_custom_tool"
    } else if has_state("dispatched") {
        "waiting_worker"
    } else {
        "waiting_thread"
    }
}

pub(super) fn requires_action_reason(event_ids: &[String]) -> Value {
    json!({"type": "requires_action", "event_ids": event_ids})
}

pub(super) fn find_canonical_result(events: &[StoredEvent], tool_use_id: &str) -> Option<String> {
    events
        .iter()
        .rev()
        .find(|event| match event.event_type.as_str() {
            "agent.tool_result" => {
                event.data.get("tool_use_id").and_then(Value::as_str) == Some(tool_use_id)
            }
            "agent.mcp_tool_result" => {
                event.data.get("mcp_tool_use_id").and_then(Value::as_str) == Some(tool_use_id)
            }
            _ => false,
        })
        .map(|event| event.id.clone())
}

pub(super) fn find_user_result<'a>(
    events: &'a [StoredEvent],
    call: &HarnessToolCallRow,
) -> Option<&'a StoredEvent> {
    let (event_type, field) = match call.family.as_str() {
        "custom" => ("user.custom_tool_result", "custom_tool_use_id"),
        "web" => return None,
        _ => ("user.tool_result", "tool_use_id"),
    };
    events.iter().rev().find(|event| {
        event.event_type == event_type
            && event.data.get(field).and_then(Value::as_str) == Some(call.tool_use_id.as_str())
    })
}

pub(super) fn find_tool_confirmation<'a>(
    events: &'a [StoredEvent],
    tool_use_id: &str,
) -> Option<&'a StoredEvent> {
    events.iter().rev().find(|event| {
        event.event_type == "user.tool_confirmation"
            && event.data.get("tool_use_id").and_then(Value::as_str) == Some(tool_use_id)
    })
}

fn is_requires_action_idle_event(event: &StoredEvent) -> bool {
    matches!(
        event.event_type.as_str(),
        "session.status_idle" | "session.thread_status_idle"
    ) && event
        .data
        .get("stop_reason")
        .and_then(|value| value.get("type"))
        .and_then(Value::as_str)
        == Some("requires_action")
}

pub(super) fn has_unhandled_interrupt_for_thread(
    events: &[StoredEvent],
    thread_id: &str,
    primary_thread_id: &str,
    turn_start_seq: i64,
) -> bool {
    let mut pending = false;
    for event in events.iter().filter(|event| event.seq >= turn_start_seq) {
        let ev_tid = event.thread_id.as_deref();
        if ev_tid == Some(thread_id) || ev_tid.is_none() {
            match event.event_type.as_str() {
                "user.interrupt" => pending = true,
                "session.status_running"
                | "session.status_idle"
                | "session.status_terminated"
                | "session.thread_status_running"
                | "session.thread_status_idle"
                | "session.thread_status_terminated"
                    if !is_requires_action_idle_event(event) =>
                {
                    pending = false;
                }
                _ => {}
            }
        } else if ev_tid == Some(primary_thread_id)
            && event.event_type == "user.interrupt"
            && event.data.get("session_thread_id").is_none()
        {
            pending = true;
        }
    }
    pending
}

pub(super) fn attempt_map(
    rows: &[ma_store::harness::HarnessModelAttemptRow],
) -> HashMap<String, AttemptState> {
    let mut map = HashMap::new();
    for row in rows {
        let message = row
            .provider_state
            .get("message")
            .cloned()
            .and_then(|message| serde_json::from_value::<AssistantMessage>(message).ok());
        map.insert(
            row.start_event_id.clone(),
            AttemptState {
                provider_id: row.provider_id.clone(),
                wire_model: row.wire_model.clone(),
                message,
                manifest: Some(AttemptManifest::from_value(&row.request_manifest)),
            },
        );
    }
    map
}

pub(super) fn request_manifest(
    provider_id: &str,
    wire_model: &str,
    system: &str,
    message_count: usize,
    tool_count: usize,
    tools_sha256: &str,
) -> Value {
    let system_hash = ma_harness::manifest::system_sha256(system);
    let mut manifest = Map::new();
    manifest.insert("provider_id".to_owned(), json!(provider_id));
    manifest.insert("wire_model".to_owned(), json!(wire_model));
    manifest.insert("system_sha256".to_owned(), json!(system_hash));
    manifest.insert("message_count".to_owned(), json!(message_count));
    manifest.insert("tool_count".to_owned(), json!(tool_count));
    manifest.insert("tools_sha256".to_owned(), json!(tools_sha256));
    Value::Object(manifest)
}

pub(super) fn model_usage(usage: Option<&ModelUsage>) -> Value {
    json!({
        "input_tokens": usage.and_then(|usage| usage.input_tokens).unwrap_or(0) as i64,
        "output_tokens": usage.and_then(|usage| usage.output_tokens).unwrap_or(0) as i64,
        "cache_creation_input_tokens": usage
            .and_then(|usage| usage.cache_write_input_tokens)
            .unwrap_or(0) as i64,
        "cache_read_input_tokens": usage
            .and_then(|usage| usage.cache_read_input_tokens)
            .unwrap_or(0) as i64,
    })
}

pub(super) fn add_usage(existing: &Value, usage: Option<&ModelUsage>) -> Value {
    let mut map = existing.as_object().cloned().unwrap_or_default();
    if let Some(usage) = usage {
        let input = usage.input_tokens.unwrap_or(0) as i64;
        let output = usage.output_tokens.unwrap_or(0) as i64;
        let cache_read = usage.cache_read_input_tokens.unwrap_or(0) as i64;
        let cache_creation = usage.cache_write_input_tokens.unwrap_or(0) as i64;
        let current_input = map.get("input_tokens").and_then(Value::as_i64).unwrap_or(0);
        let current_output = map
            .get("output_tokens")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        let current_cache_read = map
            .get("cache_read_input_tokens")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        map.insert("input_tokens".to_owned(), json!(current_input + input));
        map.insert("output_tokens".to_owned(), json!(current_output + output));
        map.insert(
            "cache_read_input_tokens".to_owned(),
            json!(current_cache_read + cache_read),
        );
        if cache_creation > 0 || map.contains_key("cache_creation") {
            let creation = map
                .get("cache_creation")
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default();
            let current_5m = creation
                .get("ephemeral_5m_input_tokens")
                .and_then(Value::as_i64)
                .unwrap_or(0);
            let current_1h = creation
                .get("ephemeral_1h_input_tokens")
                .and_then(Value::as_i64)
                .unwrap_or(0);
            map.insert(
                "cache_creation".to_owned(),
                json!({
                    "ephemeral_5m_input_tokens": current_5m + cache_creation,
                    "ephemeral_1h_input_tokens": current_1h,
                }),
            );
        }
    }
    Value::Object(map)
}
