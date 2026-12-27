// SPDX-License-Identifier: Apache-2.0

//! Canonical multiagent thread lifecycle and message event builders (ADR 0045).

use ma_api::ids::{IdPrefix, new_id};
use serde_json::{Value, json};

use crate::EventDraft;

use super::{base_event, draft};

/// Maximum UTF-8 byte size for delegated prompt and subagent result text (64 KiB).
pub const MAX_DELEGATION_TEXT_BYTES: usize = 64 * 1024;

/// Truncation suffix appended when delegation input or result exceeds [`MAX_DELEGATION_TEXT_BYTES`].
pub const DELEGATION_TRUNCATION_MARKER: &str = "\n...[truncated]";

/// Placeholder text used when a child thread ends with no assistant text blocks.
pub const EMPTY_SUBAGENT_RESULT_PLACEHOLDER: &str = "(subagent returned no text output)";

/// Truncates text to at most [`MAX_DELEGATION_TEXT_BYTES`] on a UTF-8 char boundary.
#[must_use]
pub fn truncate_delegation_text(text: &str) -> String {
    if text.len() <= MAX_DELEGATION_TEXT_BYTES {
        return text.to_owned();
    }
    let budget = MAX_DELEGATION_TEXT_BYTES.saturating_sub(DELEGATION_TRUNCATION_MARKER.len());
    let mut end = budget.min(text.len());
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    let mut out = String::with_capacity(end + DELEGATION_TRUNCATION_MARKER.len());
    out.push_str(&text[..end]);
    out.push_str(DELEGATION_TRUNCATION_MARKER);
    out
}

/// Formats a successful `send_to_agent` / `spawn_inline_agent` tool result as valid JSON
/// strictly bounded to at most [`MAX_DELEGATION_TEXT_BYTES`] serialized UTF-8 bytes.
#[must_use]
pub fn format_delegation_result_json(
    session_thread_id: &str,
    agent_name: &str,
    result_text: &str,
) -> String {
    let full = json!({
        "session_thread_id": session_thread_id,
        "agent_name": agent_name,
        "result": result_text,
    })
    .to_string();
    if full.len() <= MAX_DELEGATION_TEXT_BYTES {
        return full;
    }
    let marker_overhead = json!({
        "session_thread_id": session_thread_id,
        "agent_name": agent_name,
        "result": DELEGATION_TRUNCATION_MARKER,
    })
    .to_string()
    .len();
    let mut low = 0usize;
    let mut high = result_text
        .len()
        .min(MAX_DELEGATION_TEXT_BYTES.saturating_sub(marker_overhead));
    let mut best = json!({
        "session_thread_id": session_thread_id,
        "agent_name": agent_name,
        "result": DELEGATION_TRUNCATION_MARKER,
    })
    .to_string();
    while low <= high {
        let mid = low + (high - low) / 2;
        let mut end = mid;
        while end > 0 && !result_text.is_char_boundary(end) {
            end -= 1;
        }
        let mut candidate_text = String::with_capacity(end + DELEGATION_TRUNCATION_MARKER.len());
        candidate_text.push_str(&result_text[..end]);
        candidate_text.push_str(DELEGATION_TRUNCATION_MARKER);
        let serialized = json!({
            "session_thread_id": session_thread_id,
            "agent_name": agent_name,
            "result": candidate_text,
        })
        .to_string();
        if serialized.len() <= MAX_DELEGATION_TEXT_BYTES {
            best = serialized;
            if mid == high {
                break;
            }
            low = mid + 1;
        } else {
            if mid == 0 {
                break;
            }
            high = mid - 1;
        }
    }
    best
}

/// Builds `session.thread_created` (`agent_name`, `session_thread_id`, `workflow_run_id: null`).
#[must_use]
pub fn thread_created(session_thread_id: &str, agent_name: &str, timestamp: &str) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    let mut map = base_event("session.thread_created", id, timestamp);
    map.insert(
        "session_thread_id".to_owned(),
        Value::String(session_thread_id.to_owned()),
    );
    map.insert(
        "agent_name".to_owned(),
        Value::String(agent_name.to_owned()),
    );
    map.insert("workflow_run_id".to_owned(), Value::Null);
    draft("session.thread_created", map)
}

/// Builds `session.thread_status_running`.
#[must_use]
pub fn thread_status_running(
    session_thread_id: &str,
    agent_name: &str,
    timestamp: &str,
) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    let mut map = base_event("session.thread_status_running", id, timestamp);
    map.insert(
        "session_thread_id".to_owned(),
        Value::String(session_thread_id.to_owned()),
    );
    map.insert(
        "agent_name".to_owned(),
        Value::String(agent_name.to_owned()),
    );
    draft("session.thread_status_running", map)
}

/// Builds `session.thread_status_idle` with an official thread stop reason.
#[must_use]
pub fn thread_status_idle(
    session_thread_id: &str,
    agent_name: &str,
    stop_reason: Value,
    timestamp: &str,
) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    let mut map = base_event("session.thread_status_idle", id, timestamp);
    map.insert(
        "session_thread_id".to_owned(),
        Value::String(session_thread_id.to_owned()),
    );
    map.insert(
        "agent_name".to_owned(),
        Value::String(agent_name.to_owned()),
    );
    map.insert("stop_reason".to_owned(), stop_reason);
    draft("session.thread_status_idle", map)
}

/// Builds `session.thread_status_rescheduled`.
#[must_use]
pub fn thread_status_rescheduled(
    session_thread_id: &str,
    agent_name: &str,
    timestamp: &str,
) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    let mut map = base_event("session.thread_status_rescheduled", id, timestamp);
    map.insert(
        "session_thread_id".to_owned(),
        Value::String(session_thread_id.to_owned()),
    );
    map.insert(
        "agent_name".to_owned(),
        Value::String(agent_name.to_owned()),
    );
    draft("session.thread_status_rescheduled", map)
}

/// Builds `session.thread_status_terminated`.
#[must_use]
pub fn thread_status_terminated(
    session_thread_id: &str,
    agent_name: &str,
    timestamp: &str,
) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    let mut map = base_event("session.thread_status_terminated", id, timestamp);
    map.insert(
        "session_thread_id".to_owned(),
        Value::String(session_thread_id.to_owned()),
    );
    map.insert(
        "agent_name".to_owned(),
        Value::String(agent_name.to_owned()),
    );
    draft("session.thread_status_terminated", map)
}

/// Builds `agent.thread_message_sent`.
///
/// `to_agent_name` is omitted when the target is the primary thread.
#[must_use]
pub fn thread_message_sent(
    to_session_thread_id: &str,
    to_agent_name: Option<&str>,
    text: &str,
    timestamp: &str,
) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    let mut map = base_event("agent.thread_message_sent", id, timestamp);
    map.insert(
        "content".to_owned(),
        json!([{"type": "text", "text": text}]),
    );
    map.insert(
        "to_session_thread_id".to_owned(),
        Value::String(to_session_thread_id.to_owned()),
    );
    if let Some(name) = to_agent_name {
        map.insert("to_agent_name".to_owned(), Value::String(name.to_owned()));
    }
    draft("agent.thread_message_sent", map)
}

/// Builds `agent.thread_message_received`.
///
/// `from_agent_name` is omitted when the sender is the primary thread.
#[must_use]
pub fn thread_message_received(
    from_session_thread_id: &str,
    from_agent_name: Option<&str>,
    text: &str,
    timestamp: &str,
) -> EventDraft {
    let id = new_id(IdPrefix::Event);
    let mut map = base_event("agent.thread_message_received", id, timestamp);
    map.insert(
        "content".to_owned(),
        json!([{"type": "text", "text": text}]),
    );
    map.insert(
        "from_session_thread_id".to_owned(),
        Value::String(from_session_thread_id.to_owned()),
    );
    if let Some(name) = from_agent_name {
        map.insert("from_agent_name".to_owned(), Value::String(name.to_owned()));
    }
    draft("agent.thread_message_received", map)
}
