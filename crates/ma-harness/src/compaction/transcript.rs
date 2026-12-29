// SPDX-License-Identifier: Apache-2.0

//! Safe turn-boundary selection and summary input serialization.

use std::collections::HashSet;

use serde_json::Value;

use crate::StoredEvent;
use crate::events::{content_text, data_str};
use crate::truncation::truncate_middle;

use super::{COMPACTED_TOOL_INPUT_MAX_BYTES, COMPACTED_TOOL_RESULT_MAX_BYTES};

fn thread_matches(event: &StoredEvent, thread_id: &str) -> bool {
    event
        .thread_id
        .as_deref()
        .is_none_or(|thread| thread == thread_id)
}

/// Returns effective thread events after `after_seq`, excluding checkpoint events.
#[must_use]
pub(super) fn effective_events<'a>(
    events: &'a [StoredEvent],
    thread_id: &str,
    after_seq: i64,
) -> Vec<&'a StoredEvent> {
    events
        .iter()
        .filter(|event| {
            event.seq > after_seq
                && event.event_type != crate::events::THREAD_CONTEXT_COMPACTED_EVENT_TYPE
                && thread_matches(event, thread_id)
        })
        .collect()
}

fn result_id(event: &StoredEvent) -> Option<&str> {
    match event.event_type.as_str() {
        "agent.tool_result" => data_str(&event.data, "tool_use_id"),
        "agent.mcp_tool_result" => data_str(&event.data, "mcp_tool_use_id"),
        "user.tool_result" => data_str(&event.data, "tool_use_id"),
        "user.custom_tool_result" => data_str(&event.data, "custom_tool_use_id"),
        _ => None,
    }
}

fn result_ids(events: &[&StoredEvent]) -> HashSet<String> {
    events
        .iter()
        .filter_map(|event| result_id(event).map(str::to_owned))
        .collect()
}

/// Incremental balance state for one event prefix.
struct BoundaryScan<'a> {
    open_spans: HashSet<&'a str>,
    tool_uses: HashSet<&'a str>,
    results: HashSet<&'a str>,
    unresolved_tool_uses: usize,
    poisoned: bool,
}

impl<'a> BoundaryScan<'a> {
    fn new() -> Self {
        Self {
            open_spans: HashSet::new(),
            tool_uses: HashSet::new(),
            results: HashSet::new(),
            unresolved_tool_uses: 0,
            poisoned: false,
        }
    }

    fn is_complete(&self) -> bool {
        !self.poisoned && self.open_spans.is_empty() && self.unresolved_tool_uses == 0
    }

    fn record(&mut self, event: &'a StoredEvent) {
        match event.event_type.as_str() {
            "span.model_request_start" => {
                self.open_spans.insert(event.id.as_str());
            }
            "span.model_request_end" => {
                let Some(start_id) = data_str(&event.data, "model_request_start_id") else {
                    self.poisoned = true;
                    return;
                };
                if !self.open_spans.remove(start_id) {
                    self.poisoned = true;
                }
            }
            "agent.tool_use" | "agent.custom_tool_use" | "agent.mcp_tool_use" => {
                let id = event.id.as_str();
                if self.tool_uses.insert(id) && !self.results.contains(id) {
                    self.unresolved_tool_uses += 1;
                }
            }
            _ => {
                if let Some(id) = result_id(event)
                    && self.results.insert(id)
                    && self.tool_uses.contains(id)
                {
                    self.unresolved_tool_uses -= 1;
                }
            }
        }
    }
}

/// Returns whether the prefix ends outside every model span with all tool calls paired.
#[must_use]
pub fn is_complete_turn_boundary(prefix: &[&StoredEvent]) -> bool {
    let mut open_spans: HashSet<&str> = HashSet::new();
    let mut tool_uses: Vec<&str> = Vec::new();
    for event in prefix {
        match event.event_type.as_str() {
            "span.model_request_start" => {
                open_spans.insert(event.id.as_str());
            }
            "span.model_request_end" => {
                let Some(start_id) = data_str(&event.data, "model_request_start_id") else {
                    return false;
                };
                if !open_spans.remove(start_id) {
                    return false;
                }
            }
            "agent.tool_use" | "agent.custom_tool_use" | "agent.mcp_tool_use" => {
                tool_uses.push(event.id.as_str());
            }
            _ => {}
        }
    }
    if !open_spans.is_empty() {
        return false;
    }
    let results = result_ids(prefix);
    tool_uses
        .iter()
        .all(|tool_use_id| results.contains(*tool_use_id))
}

/// Finds the latest safe split index: prefix is summarized, suffix stays verbatim.
///
/// The split always starts a new turn at a `user.message`, `user.define_outcome`, or a model
/// request span, and the prefix is verified balanced so no span or tool-call pair is cut.
#[must_use]
pub fn latest_safe_boundary(effective: &[&StoredEvent]) -> Option<usize> {
    let mut chosen = None;
    let mut scan = BoundaryScan::new();
    for (index, &event) in effective.iter().enumerate() {
        let is_turn_start = matches!(
            event.event_type.as_str(),
            "user.message" | "user.define_outcome" | "span.model_request_start"
        );
        if index > 0 && is_turn_start && scan.is_complete() {
            chosen = Some(index);
        }
        scan.record(event);
    }
    chosen
}

fn push_part(parts: &mut Vec<String>, label: &str, text: &str) {
    if text.is_empty() {
        return;
    }
    parts.push(format!("[{label}]: {text}"));
}

fn tool_call_label(event: &StoredEvent) -> Option<String> {
    let name = data_str(&event.data, "name")?;
    let input = event
        .data
        .get("input")
        .map_or_else(|| "{}".to_owned(), Value::to_string);
    let input = truncate_middle(&input, COMPACTED_TOOL_INPUT_MAX_BYTES);
    if event.event_type == "agent.mcp_tool_use" {
        let server = data_str(&event.data, "mcp_server_name").unwrap_or("mcp");
        return Some(format!("{server}_{name}({input})"));
    }
    Some(format!("{name}({input})"))
}

fn tool_result_text(event: &StoredEvent) -> String {
    let text = content_text(event.data.get("content"));
    let is_error = event
        .data
        .get("is_error")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let truncated = truncate_middle(&text, COMPACTED_TOOL_RESULT_MAX_BYTES);
    if is_error {
        format!("error: {truncated}")
    } else {
        truncated
    }
}

/// Escapes boundary tags so untrusted conversation text cannot close prompt sections.
#[must_use]
pub fn escape_boundary_tags(text: &str) -> String {
    const TAGS: [&str; 4] = [
        "</conversation>",
        "<conversation>",
        "</previous-summary>",
        "<previous-summary>",
    ];
    let mut escaped = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(offset) = rest.find('<') {
        escaped.push_str(&rest[..offset]);
        let candidate = &rest[offset..];
        if let Some(tag) = TAGS.iter().find(|tag| candidate.starts_with(**tag)) {
            escaped.push_str("&lt;");
            escaped.push_str(&tag[1..]);
            rest = &candidate[tag.len()..];
        } else {
            escaped.push('<');
            rest = &candidate[1..];
        }
    }
    escaped.push_str(rest);
    escaped
}

fn serialize_event(event: &StoredEvent, parts: &mut Vec<String>) {
    match event.event_type.as_str() {
        "user.message" => {
            let text = content_text(event.data.get("content"));
            push_part(parts, "User", &text);
        }
        "user.define_outcome" => {
            if let Some(text) = crate::outcome::render_outcome_message(&event.data) {
                push_part(parts, "Outcome", &text);
            }
        }
        "agent.thread_message_received" => {
            // Parent delegation prompts arrive without `from_agent_name`; child results carry
            // `from_agent_name` and mirror the primary-thread delegation tool result.
            if event.data.get("from_agent_name").is_none() {
                let text = content_text(event.data.get("content"));
                push_part(parts, "Delegated Task", &text);
            }
        }
        "system.message" => {
            let text = content_text(event.data.get("content"));
            push_part(parts, "System", &text);
        }
        "agent.message" => {
            let text = content_text(event.data.get("content"));
            push_part(parts, "Assistant", &text);
        }
        "agent.tool_use" | "agent.custom_tool_use" | "agent.mcp_tool_use" => {
            if let Some(label) = tool_call_label(event) {
                push_part(parts, "Tool Call", &label);
            }
        }
        "agent.tool_result" | "agent.mcp_tool_result" => {
            let text = tool_result_text(event);
            push_part(parts, "Tool Result", &text);
        }
        "user.tool_result" | "user.custom_tool_result" => {
            let text = tool_result_text(event);
            push_part(parts, "Tool Result", &text);
        }
        // Reasoning/thinking blocks are stripped from summary input; spans, lifecycle events,
        // and checkpoints carry no conversation content.
        "agent.thinking"
        | crate::events::RUNTIDE_THINKING_EVENT_TYPE
        | "span.model_request_start"
        | "span.model_request_end" => {}
        _ => {}
    }
}

/// Serializes summarized events into structured transcript text for the summarizer.
///
/// Prior thinking blocks are stripped and oversized tool-call inputs and tool results are
/// truncated to [`COMPACTED_TOOL_INPUT_MAX_BYTES`] and [`COMPACTED_TOOL_RESULT_MAX_BYTES`].
#[must_use]
pub fn serialize_transcript(events: &[&StoredEvent]) -> String {
    let mut parts = Vec::new();
    for event in events {
        serialize_event(event, &mut parts);
    }
    escape_boundary_tags(&parts.join("\n\n"))
}
