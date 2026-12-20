// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use serde_json::{Value, json};
use time::OffsetDateTime;

use crate::Store;
use crate::sessions::projection::{
    is_primary_visible, needs_primary_projection, project_event_payload,
};
use crate::sessions::{NewSessionEvent, SessionEventRow};

fn new_event(id: &str, event_type: &str, payload: Value) -> NewSessionEvent {
    NewSessionEvent {
        id: id.to_owned(),
        event_type: event_type.to_owned(),
        payload,
        thread_id: None,
        outcome: None,
    }
}

fn stored_row(
    id: &str,
    seq: i64,
    thread_id: Option<&str>,
    event_type: &str,
    data: Value,
) -> SessionEventRow {
    SessionEventRow {
        workspace_id: "ws".to_owned(),
        session_id: "sess".to_owned(),
        seq,
        id: id.to_owned(),
        thread_id: thread_id.map(str::to_owned),
        event_type: event_type.to_owned(),
        data,
        primary_visible: true,
        created_at: OffsetDateTime::UNIX_EPOCH,
    }
}

#[test]
fn payload_equivalence_ignores_only_top_level_settle_fields() {
    let left = json!({
        "type": "assistant.message",
        "processed_at": "2026-01-01T00:00:00Z",
        "outcome_id": "out_1",
        "nested": {"processed_at": "kept"}
    });
    let right = json!({
        "type": "assistant.message",
        "nested": {"processed_at": "kept"}
    });
    assert!(Store::normalized_payloads_equal(&left, &right));

    let nested_changed = json!({
        "type": "assistant.message",
        "nested": {"processed_at": "changed"}
    });
    assert!(!Store::normalized_payloads_equal(&left, &nested_changed));

    let extra = json!({
        "type": "assistant.message",
        "nested": {"processed_at": "kept"},
        "content": []
    });
    assert!(!Store::normalized_payloads_equal(&left, &extra));
}

#[test]
fn owned_ordering_matches_replay_and_duplicate_semantics() {
    let events = vec![
        new_event("existing_a", "user.message", json!({"v": 1})),
        new_event("new_b", "system.message", json!({"v": 2})),
        new_event("existing_a", "user.message", json!({"v": 1})),
        new_event("new_b", "system.message", json!({"v": 2})),
        new_event("new_c", "system.message", json!({"v": 3})),
    ];
    let existing = HashMap::from([(
        "existing_a".to_owned(),
        stored_row("existing_a", 1, None, "user.message", json!({"v": 1})),
    )]);
    let new_rows = vec![
        stored_row("new_b", 2, None, "system.message", json!({"v": 2})),
        stored_row("new_c", 3, None, "system.message", json!({"v": 3})),
    ];
    let legacy = Store::ordered_event_rows(&events, &existing, &new_rows);
    let owned = Store::ordered_event_rows_owned(&events, existing, new_rows);
    let legacy_shape: Vec<(String, i64)> =
        legacy.iter().map(|row| (row.id.clone(), row.seq)).collect();
    let owned_shape: Vec<(String, i64)> =
        owned.iter().map(|row| (row.id.clone(), row.seq)).collect();
    assert_eq!(owned_shape, legacy_shape);
    assert_eq!(
        owned_shape,
        vec![
            ("existing_a".to_owned(), 1),
            ("new_b".to_owned(), 2),
            ("existing_a".to_owned(), 1),
            ("new_b".to_owned(), 2),
            ("new_c".to_owned(), 3),
        ]
    );
}

#[test]
fn primary_visibility_rules_match_adr_0045() {
    // Primary thread rows are always visible.
    assert!(is_primary_visible(true, "agent.message", &json!({})));
    assert!(is_primary_visible(true, "user.interrupt", &json!({})));

    // Child rows cross-posted to primary.
    for visible in [
        "session.thread_status_running",
        "session.thread_status_idle",
        "session.thread_status_rescheduled",
        "session.thread_status_terminated",
        "agent.tool_use",
        "agent.tool_result",
        "agent.custom_tool_use",
        "user.tool_confirmation",
        "user.tool_result",
        "user.custom_tool_result",
    ] {
        assert!(is_primary_visible(false, visible, &json!({})), "{visible}");
    }
    assert!(is_primary_visible(
        false,
        "agent.mcp_tool_use",
        &json!({"evaluated_permission": "ask"})
    ));
    assert!(!is_primary_visible(
        false,
        "agent.mcp_tool_use",
        &json!({"evaluated_permission": "allow"})
    ));

    // Child rows hidden from primary.
    for hidden in [
        "agent.message",
        "agent.thinking",
        "agent.mcp_tool_result",
        "session.error",
        "span.model_request_start",
        "span.model_request_end",
        "user.interrupt",
        "agent.thread_message_received",
        "agent.thread_message_sent",
    ] {
        assert!(!is_primary_visible(false, hidden, &json!({})), "{hidden}");
    }
}

#[test]
fn read_time_projection_sets_session_thread_id_only_for_primary_tool_views() {
    let tool = stored_row(
        "sevt_1",
        5,
        Some("sthr_child"),
        "agent.tool_use",
        json!({"type": "agent.tool_use", "id": "sevt_1", "name": "bash", "input": {}}),
    );
    assert!(needs_primary_projection(&tool, Some("sthr_primary")));
    let primary_payload = project_event_payload(&tool, true, Some("sthr_primary"));
    assert_eq!(primary_payload["session_thread_id"], "sthr_child");
    let child_payload = project_event_payload(&tool, false, Some("sthr_primary"));
    assert!(child_payload.get("session_thread_id").is_none());

    let settle = stored_row(
        "sevt_2",
        6,
        Some("sthr_child"),
        "user.tool_confirmation",
        json!({"type": "user.tool_confirmation", "id": "sevt_2", "tool_use_id": "sevt_1", "result": "allow"}),
    );
    assert_eq!(
        project_event_payload(&settle, true, Some("sthr_primary"))["session_thread_id"],
        "sthr_child"
    );
    assert_eq!(
        project_event_payload(&settle, false, Some("sthr_primary"))["session_thread_id"],
        "sthr_child"
    );
}
