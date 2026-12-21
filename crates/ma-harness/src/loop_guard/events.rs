// SPDX-License-Identifier: Apache-2.0

//! Event parsing helpers for the runaway tool-loop guard.

use std::collections::HashMap;

use serde_json::Value;

use crate::StoredEvent;

pub(super) struct ToolCall {
    pub id: String,
    pub signature: String,
    pub name: String,
}

fn parse_call(event: &StoredEvent) -> Option<ToolCall> {
    let name = match event.event_type.as_str() {
        "agent.tool_use" | "agent.custom_tool_use" => event.data.get("name")?.as_str()?.to_owned(),
        "agent.mcp_tool_use" => {
            let tool = event.data.get("name")?.as_str()?;
            match event.data.get("mcp_server_name").and_then(Value::as_str) {
                Some(server) => format!("{server}_{tool}"),
                None => tool.to_owned(),
            }
        }
        _ => return None,
    };
    let input = event.data.get("input").cloned().unwrap_or(Value::Null);
    Some(ToolCall {
        id: event.id.clone(),
        signature: format!("{name}\u{1f}{}", canonical_json(&input)),
        name,
    })
}

fn canonical_json(value: &Value) -> String {
    match value {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            let body: Vec<String> = keys
                .iter()
                .filter_map(|key| {
                    map.get(*key).map(|entry| {
                        format!(
                            "{}:{}",
                            Value::String((*key).clone()),
                            canonical_json(entry)
                        )
                    })
                })
                .collect();
            format!("{{{}}}", body.join(","))
        }
        Value::Array(items) => {
            let body: Vec<String> = items.iter().map(canonical_json).collect();
            format!("[{}]", body.join(","))
        }
        other => other.to_string(),
    }
}

fn belongs_to_thread(event: &StoredEvent, thread_id: Option<&str>) -> bool {
    match (event.thread_id.as_deref(), thread_id) {
        (Some(event_thread), Some(target)) => event_thread == target,
        _ => true,
    }
}

fn trailing_window_start(
    events: &[StoredEvent],
    thread_id: Option<&str>,
    max_rounds: usize,
) -> usize {
    if max_rounds == 0 {
        return events.len();
    }
    let mut seen = 0usize;
    for (index, event) in events.iter().enumerate().rev() {
        if event.event_type != "span.model_request_start" || !belongs_to_thread(event, thread_id) {
            continue;
        }
        seen += 1;
        if seen == max_rounds {
            return index;
        }
    }
    0
}

/// Returns tool rounds in event order plus per-call error flags keyed by call id.
///
/// Scans only the trailing `max_rounds` model-request rounds; thresholds are decided within that
/// suffix, so history beyond it cannot change the decision.
pub(super) fn collect(
    events: &[StoredEvent],
    thread_id: Option<&str>,
    max_rounds: usize,
) -> (Vec<Vec<ToolCall>>, HashMap<String, bool>) {
    let start = trailing_window_start(events, thread_id, max_rounds);
    let events = &events[start..];
    let mut results: HashMap<String, bool> = HashMap::new();
    for event in events {
        if !belongs_to_thread(event, thread_id) {
            continue;
        }
        let id = match event.event_type.as_str() {
            "agent.tool_result" | "user.tool_result" => {
                event.data.get("tool_use_id").and_then(Value::as_str)
            }
            "agent.mcp_tool_result" => event.data.get("mcp_tool_use_id").and_then(Value::as_str),
            "user.custom_tool_result" => {
                event.data.get("custom_tool_use_id").and_then(Value::as_str)
            }
            _ => None,
        };
        if let Some(id) = id {
            let is_error = event
                .data
                .get("is_error")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            results.insert(id.to_owned(), is_error);
        }
    }
    let mut rounds: Vec<Vec<ToolCall>> = Vec::new();
    let mut current: Option<usize> = None;
    for event in events {
        if !belongs_to_thread(event, thread_id) {
            continue;
        }
        if event.event_type == "span.model_request_start" {
            rounds.push(Vec::new());
            current = Some(rounds.len() - 1);
            continue;
        }
        let Some(call) = parse_call(event) else {
            continue;
        };
        let round = match current {
            Some(index) => index,
            None => {
                rounds.push(Vec::new());
                current = Some(rounds.len() - 1);
                rounds.len() - 1
            }
        };
        if let Some(slot) = rounds.get_mut(round) {
            slot.push(call);
        }
    }
    (rounds, results)
}
