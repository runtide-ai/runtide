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

/// Builds `session.thread_created` (strict official shape: `agent_name`, `session_thread_id`).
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
