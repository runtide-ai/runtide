// SPDX-License-Identifier: Apache-2.0

//! Canonical primary/child stream visibility and read-time event projection (ADR 0045).

use serde_json::Value;

use super::SessionEventRow;

/// Event types that carry `session_thread_id` only when cross-posted to the primary stream.
#[must_use]
pub fn is_cross_posted_tool_use(event_type: &str) -> bool {
    matches!(
        event_type,
        "agent.tool_use" | "agent.mcp_tool_use" | "agent.custom_tool_use"
    )
}

/// Event types for routed client settlements that are cross-posted to primary with `session_thread_id`.
#[must_use]
pub fn is_routed_settle_event(event_type: &str) -> bool {
    matches!(
        event_type,
        "user.tool_confirmation" | "user.tool_result" | "user.custom_tool_result"
    )
}

/// Computes `session_events.primary_visible` at insert time from canonical ADR 0045 Section 7 rules.
#[must_use]
pub fn is_primary_visible(is_primary_thread: bool, event_type: &str, payload: &Value) -> bool {
    if is_primary_thread {
        return true;
    }
    match event_type {
        "session.thread_status_running"
        | "session.thread_status_idle"
        | "session.thread_status_rescheduled"
        | "session.thread_status_terminated"
        | "agent.tool_use"
        | "agent.tool_result"
        | "agent.custom_tool_use"
        | "user.tool_confirmation"
        | "user.tool_result"
        | "user.custom_tool_result" => true,
        "agent.mcp_tool_use" => {
            payload.get("evaluated_permission").and_then(Value::as_str) == Some("ask")
        }
        _ => false,
    }
}

/// Projects a stored event payload for either the primary/session stream (`primary_view = true`)
/// or a child thread's own stream (`primary_view = false`).
///
/// Stored child payloads remain unmutated in the database:
/// - Cross-posted child `agent.tool_use`, `agent.mcp_tool_use`, and `agent.custom_tool_use`
///   receive `session_thread_id` in the primary view and omit it in the child view.
/// - Routed child `user.tool_confirmation`, `user.tool_result`, and `user.custom_tool_result`
///   carry `session_thread_id` in both views.
#[must_use]
pub fn project_event_payload(
    row: &SessionEventRow,
    primary_view: bool,
    primary_thread_id: Option<&str>,
) -> Value {
    let child_thread_id = row
        .thread_id
        .as_deref()
        .filter(|tid| primary_thread_id.is_none_or(|primary| *tid != primary));
    let Some(child_id) = child_thread_id else {
        return row.data.clone();
    };
    if is_cross_posted_tool_use(&row.event_type) {
        let mut payload = row.data.clone();
        if let Some(object) = payload.as_object_mut() {
            if primary_view {
                object.insert(
                    "session_thread_id".to_owned(),
                    Value::String(child_id.to_owned()),
                );
            } else {
                object.remove("session_thread_id");
            }
        }
        return payload;
    }
    if is_routed_settle_event(&row.event_type) {
        let mut payload = row.data.clone();
        if let Some(object) = payload.as_object_mut() {
            object.insert(
                "session_thread_id".to_owned(),
                Value::String(child_id.to_owned()),
            );
        }
        return payload;
    }
    row.data.clone()
}

/// Returns whether a child event row requires a distinct primary-projected payload.
#[must_use]
pub fn needs_primary_projection(row: &SessionEventRow, primary_thread_id: Option<&str>) -> bool {
    let is_child = row
        .thread_id
        .as_deref()
        .is_some_and(|tid| primary_thread_id.is_none_or(|primary| tid != primary));
    is_child && is_cross_posted_tool_use(&row.event_type)
}
