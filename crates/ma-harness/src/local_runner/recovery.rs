// SPDX-License-Identifier: Apache-2.0

//! Settlement of persisted tool calls that have no canonical result after a durable interruption.

use std::collections::HashSet;

use serde_json::json;

use crate::StoredEvent;
use crate::events;
use crate::step_commit::model_usage_json;

use super::host::InMemoryHost;

/// Conservative synthetic error text for a call that may have started before the process was lost.
///
/// The local runner has no persisted tool-start marker, so it cannot prove the tool did not
/// execute; use the server's outcome-unknown wording rather than claiming a clean interruption.
pub(crate) const ORPHANED_TOOL_RESULT: &str = "Tool outcome unknown: operation may have committed; another attempt requires explicit authorization.";

fn canonical_result_id(event: &StoredEvent) -> Option<&str> {
    match event.event_type.as_str() {
        "agent.tool_result" => events::data_str(&event.data, "tool_use_id"),
        "agent.mcp_tool_result" => events::data_str(&event.data, "mcp_tool_use_id"),
        "user.custom_tool_result" => events::data_str(&event.data, "custom_tool_use_id"),
        _ => None,
    }
}

fn owns_thread(event: &StoredEvent, thread_id: &str) -> bool {
    event
        .thread_id
        .as_deref()
        .is_none_or(|thread| thread == thread_id)
}

/// Appends synthetic error ends for persisted model request starts that have no matching end.
///
/// A persisted snapshot taken mid-request can end between `span.model_request_start` and its end
/// event; projection would otherwise merge every later event into that dangling span. Settlement
/// mirrors the server's abandoned-attempt abort (`is_error = true`, zero usage) and is idempotent.
pub(crate) fn close_dangling_model_spans(host: &InMemoryHost, thread_id: &str) -> usize {
    let timestamp = events::now_timestamp();
    let usage = model_usage_json(None);
    let drafts: Vec<_> = {
        let events = host.events();
        let closed: HashSet<&str> = events
            .iter()
            .filter(|event| owns_thread(event, thread_id))
            .filter(|event| event.event_type == "span.model_request_end")
            .filter_map(|event| events::data_str(&event.data, "model_request_start_id"))
            .collect();
        events
            .iter()
            .filter(|event| {
                owns_thread(event, thread_id)
                    && event.event_type == "span.model_request_start"
                    && !closed.contains(event.id.as_str())
            })
            .map(|event| events::model_request_end(&event.id, true, &usage, &timestamp))
            .collect()
    };
    let appended = drafts.len();
    for draft in drafts {
        host.append_draft(draft);
    }
    appended
}

/// Appends synthetic error results for persisted tool calls without a canonical result.
///
/// Settlement is idempotent, never re-executes tools, and leaves fully paired logs untouched.
/// It scans the full persisted thread log, including events before a compaction boundary, so
/// historical unmatched calls remain paired even when model projection starts after a checkpoint.
pub(crate) fn settle_orphan_tool_uses(host: &InMemoryHost, thread_id: &str) -> usize {
    let events = host.events();
    let mut settled: HashSet<String> = events
        .iter()
        .filter(|event| owns_thread(event, thread_id))
        .filter_map(|event| canonical_result_id(event).map(str::to_owned))
        .collect();
    let timestamp = events::now_timestamp();
    let mut appended = 0;
    for event in events.iter() {
        if !owns_thread(event, thread_id)
            || settled.contains(event.id.as_str())
            || !matches!(
                event.event_type.as_str(),
                "agent.tool_use" | "agent.custom_tool_use" | "agent.mcp_tool_use"
            )
        {
            continue;
        }
        let draft = match event.event_type.as_str() {
            "agent.tool_use" => {
                events::agent_tool_result(&event.id, ORPHANED_TOOL_RESULT, true, &timestamp)
            }
            "agent.custom_tool_use" => {
                events::user_custom_tool_result(&event.id, ORPHANED_TOOL_RESULT, true, &timestamp)
            }
            _ => events::agent_mcp_tool_result(
                &event.id,
                &json!([{"type": "text", "text": ORPHANED_TOOL_RESULT}]),
                true,
                &timestamp,
            ),
        };
        settled.insert(event.id.clone());
        host.append_draft(draft);
        appended += 1;
    }
    appended
}
