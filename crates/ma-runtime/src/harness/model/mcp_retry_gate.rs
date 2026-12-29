// SPDX-License-Identifier: Apache-2.0

//! Event-derived authorization gate for repeated MCP calls with an unknown outcome (ADR 0056).
//!
//! The gate is derived from the canonical event log for the executing thread. A key is
//! `(mcp_server_name, raw_tool_name, canonical_input)`; when the latest result for that key is
//! the exact outcome-unknown tool result text, a later call with the same key must be confirmed
//! explicitly even when the toolset policy would otherwise allow it.

use std::collections::{HashMap, HashSet};

use ma_harness::StoredEvent;
use ma_harness::events;
use serde_json::Value;

use crate::harness::UNKNOWN_TOOL_RESULT;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(in crate::harness) struct McpCallKey {
    server_name: String,
    tool_name: String,
    canonical_input: String,
}

impl McpCallKey {
    pub(in crate::harness) fn new(server_name: &str, tool_name: &str, input: &Value) -> Self {
        Self {
            server_name: server_name.to_owned(),
            tool_name: tool_name.to_owned(),
            canonical_input: canonical_json(input),
        }
    }
}

/// Same-input MCP retry authorization gate derived from thread event history.
#[derive(Debug, Default)]
pub(in crate::harness) struct McpRetryGate {
    unknown: HashSet<McpCallKey>,
}

impl McpRetryGate {
    /// Derives the gate from events visible to `thread_id` (same thread filter as context
    /// projection: events with no thread id are visible to every thread).
    pub(in crate::harness) fn from_events(events: &[StoredEvent], thread_id: &str) -> Self {
        let confirmations: HashSet<String> = events
            .iter()
            .filter(|event| {
                event
                    .thread_id
                    .as_deref()
                    .is_none_or(|thread| thread == thread_id)
                    && event.event_type == "user.tool_confirmation"
            })
            .filter_map(|event| events::data_str(&event.data, "tool_use_id").map(str::to_owned))
            .collect();
        let mut calls: HashMap<String, (McpCallKey, bool)> = HashMap::new();
        let mut unknown = HashSet::new();
        for event in events {
            if event
                .thread_id
                .as_deref()
                .is_some_and(|thread| thread != thread_id)
            {
                continue;
            }
            match event.event_type.as_str() {
                "agent.mcp_tool_use" => {
                    let Some(server_name) = events::data_str(&event.data, "mcp_server_name") else {
                        continue;
                    };
                    let Some(tool_name) = events::data_str(&event.data, "name") else {
                        continue;
                    };
                    let input = event.data.get("input").unwrap_or(&Value::Null);
                    let permission = events::data_str(&event.data, "evaluated_permission");
                    let can_clear = match permission {
                        Some("allow") => true,
                        Some("ask") => confirmations.contains(event.id.as_str()),
                        _ => false,
                    };
                    calls.insert(
                        event.id.clone(),
                        (McpCallKey::new(server_name, tool_name, input), can_clear),
                    );
                }
                "agent.mcp_tool_result" => {
                    let Some(use_id) = events::data_str(&event.data, "mcp_tool_use_id") else {
                        continue;
                    };
                    let Some((key, can_clear)) = calls.get(use_id) else {
                        continue;
                    };
                    if is_unknown_result(&event.data) {
                        unknown.insert(key.clone());
                    } else if *can_clear {
                        unknown.remove(key);
                    }
                }
                _ => {}
            }
        }
        Self { unknown }
    }

    /// Returns whether a call with the same server, raw tool name, and input previously ended
    /// with an unknown outcome and has not since been settled by a known result.
    pub(in crate::harness) fn requires_confirmation(
        &self,
        server_name: &str,
        tool_name: &str,
        input: &Value,
    ) -> bool {
        self.unknown
            .contains(&McpCallKey::new(server_name, tool_name, input))
    }
}

fn is_unknown_result(data: &Value) -> bool {
    match data.get("content") {
        Some(Value::String(text)) => text == UNKNOWN_TOOL_RESULT,
        Some(Value::Array(blocks)) => blocks.iter().any(|block| {
            block.get("type").and_then(Value::as_str) == Some("text")
                && block.get("text").and_then(Value::as_str) == Some(UNKNOWN_TOOL_RESULT)
        }),
        _ => false,
    }
}

fn canonical_json(value: &Value) -> String {
    let mut out = String::new();
    write_canonical_json(value, &mut out);
    out
}

fn write_canonical_json(value: &Value, out: &mut String) {
    match value {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort_unstable();
            out.push('{');
            for (index, key) in keys.into_iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                push_json_string(key, out);
                out.push(':');
                write_canonical_json(&map[key], out);
            }
            out.push('}');
        }
        Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_canonical_json(item, out);
            }
            out.push(']');
        }
        other => out.push_str(&other.to_string()),
    }
}

fn push_json_string(value: &str, out: &mut String) {
    match serde_json::to_string(value) {
        Ok(encoded) => out.push_str(&encoded),
        Err(_) => out.push_str("\"\""),
    }
}
