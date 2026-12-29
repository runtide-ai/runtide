// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use serde_json::{Value, json};
use time::OffsetDateTime;

use ma_domain::outcome::{is_outcome_feedback_message, outcome_feedback_text};

use crate::Store;
use crate::sessions::outcome::{advance_active_outcome, apply_projection, has_open_outcome};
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
fn owned_ordering_handles_repeated_ids_without_quadratic_scan() {
    const DUPLICATES: usize = 50_000;
    let event = new_event("dup", "user.interrupt", json!({"v": 1}));
    let events = vec![event; DUPLICATES];
    let new_rows = vec![stored_row(
        "dup",
        1,
        None,
        "user.interrupt",
        json!({"v": 1}),
    )];
    let owned = Store::ordered_event_rows_owned(&events, HashMap::new(), new_rows);
    assert_eq!(owned.len(), DUPLICATES);
    assert!(owned.iter().all(|row| row.id == "dup" && row.seq == 1));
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
        "runtide.thinking",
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

fn outcome_row() -> Value {
    json!({
        "type": "outcome_evaluation",
        "outcome_id": "outc_1",
        "description": "ship it",
        "result": "pending",
        "iteration": 0,
        "completed_at": null,
        "explanation": null,
    })
}

#[test]
fn outcome_aggregate_projects_running_evaluating_and_revision_states() {
    let outcome_id = "outc_1";
    let mut outcomes = vec![outcome_row()];
    let mut active = None;

    let define = new_event(
        "sevt_define",
        "user.define_outcome",
        json!({"type": "user.define_outcome", "outcome_id": outcome_id}),
    );
    advance_active_outcome(&mut active, &define);
    apply_projection(&mut outcomes, &define, active.as_deref(), true);
    assert_eq!(active.as_deref(), Some(outcome_id));
    assert_eq!(outcomes[0]["result"], "pending");

    let model_start = new_event(
        "sevt_model_0",
        "span.model_request_start",
        json!({"type": "span.model_request_start"}),
    );
    advance_active_outcome(&mut active, &model_start);
    apply_projection(&mut outcomes, &model_start, active.as_deref(), true);
    assert_eq!(outcomes[0]["result"], "running");
    assert!(outcomes[0]["completed_at"].is_null());

    let start = new_event(
        "sevt_eval_0",
        "span.outcome_evaluation_start",
        json!({"type": "span.outcome_evaluation_start", "outcome_id": outcome_id, "iteration": 0}),
    );
    advance_active_outcome(&mut active, &start);
    apply_projection(&mut outcomes, &start, active.as_deref(), true);
    assert_eq!(outcomes[0]["result"], "evaluating");
    assert!(outcomes[0]["explanation"].is_null());
    assert!(outcomes[0]["completed_at"].is_null());

    let end = new_event(
        "sevt_end_0",
        "span.outcome_evaluation_end",
        json!({
            "type": "span.outcome_evaluation_end",
            "outcome_id": outcome_id,
            "iteration": 0,
            "result": "needs_revision",
            "explanation": "missing tests",
            "processed_at": "2026-01-01T00:00:01.000Z",
        }),
    );
    advance_active_outcome(&mut active, &end);
    apply_projection(&mut outcomes, &end, active.as_deref(), true);
    assert_eq!(outcomes[0]["result"], "needs_revision");
    assert_eq!(outcomes[0]["explanation"], "missing tests");
    assert!(outcomes[0]["completed_at"].is_null());
    assert_eq!(active.as_deref(), Some(outcome_id));

    let feedback_payload = json!({
        "type": "user.message",
        "content": [{"type": "text", "text": outcome_feedback_text(0, "missing tests")}],
    });
    assert!(is_outcome_feedback_message(&feedback_payload));
    let feedback = new_event("sevt_feedback", "user.message", feedback_payload);
    advance_active_outcome(&mut active, &feedback);
    assert_eq!(active.as_deref(), Some(outcome_id));

    let revision_start = new_event(
        "sevt_model_1",
        "span.model_request_start",
        json!({"type": "span.model_request_start"}),
    );
    advance_active_outcome(&mut active, &revision_start);
    apply_projection(&mut outcomes, &revision_start, active.as_deref(), true);
    assert_eq!(outcomes[0]["result"], "running");
    assert_eq!(outcomes[0]["explanation"], "missing tests");
    assert!(outcomes[0]["completed_at"].is_null());

    let start_1 = new_event(
        "sevt_eval_1",
        "span.outcome_evaluation_start",
        json!({"type": "span.outcome_evaluation_start", "outcome_id": outcome_id, "iteration": 1}),
    );
    apply_projection(&mut outcomes, &start_1, active.as_deref(), true);
    assert_eq!(outcomes[0]["result"], "evaluating");
    assert_eq!(outcomes[0]["iteration"], 1);

    let satisfied = new_event(
        "sevt_end_1",
        "span.outcome_evaluation_end",
        json!({
            "type": "span.outcome_evaluation_end",
            "outcome_id": outcome_id,
            "iteration": 1,
            "result": "satisfied",
            "explanation": "all good",
            "processed_at": "2026-01-01T00:00:02.000Z",
        }),
    );
    advance_active_outcome(&mut active, &satisfied);
    apply_projection(&mut outcomes, &satisfied, active.as_deref(), true);
    assert_eq!(outcomes[0]["result"], "satisfied");
    assert_eq!(outcomes[0]["completed_at"], "2026-01-01T00:00:02.000Z");
    assert!(active.is_none());

    let later_start = new_event(
        "sevt_model_2",
        "span.model_request_start",
        json!({"type": "span.model_request_start"}),
    );
    advance_active_outcome(&mut active, &later_start);
    apply_projection(&mut outcomes, &later_start, active.as_deref(), true);
    assert_eq!(outcomes[0]["result"], "satisfied");
}

#[test]
fn superseding_user_message_converges_open_outcome_rows() {
    let mut outcomes = vec![outcome_row()];
    outcomes[0]["result"] = json!("evaluating");
    let mut active = Some("outc_1".to_owned());
    assert!(has_open_outcome(&outcomes));
    let message = new_event(
        "sevt_msg",
        "user.message",
        json!({
            "type": "user.message",
            "processed_at": "2026-01-01T00:00:05.000Z",
            "content": [{"type": "text", "text": "new task"}],
        }),
    );
    advance_active_outcome(&mut active, &message);
    apply_projection(&mut outcomes, &message, active.as_deref(), true);
    assert!(active.is_none());
    assert_eq!(outcomes[0]["result"], "interrupted");
    assert_eq!(
        outcomes[0]["explanation"],
        "outcome evaluation superseded by newer user input"
    );
    assert_eq!(outcomes[0]["completed_at"], "2026-01-01T00:00:05.000Z");
    assert!(!has_open_outcome(&outcomes));

    let model_start = new_event(
        "sevt_model",
        "span.model_request_start",
        json!({"type": "span.model_request_start"}),
    );
    advance_active_outcome(&mut active, &model_start);
    apply_projection(&mut outcomes, &model_start, active.as_deref(), true);
    assert_eq!(outcomes[0]["result"], "interrupted");
    assert_eq!(outcomes[0]["completed_at"], "2026-01-01T00:00:05.000Z");
}

#[test]
fn late_needs_revision_end_does_not_reopen_terminal_outcome_row() {
    let outcome_id = "outc_1";
    let mut outcomes = vec![outcome_row()];
    outcomes[0]["result"] = json!("evaluating");
    let mut active = Some(outcome_id.to_owned());
    let message = new_event(
        "sevt_msg",
        "user.message",
        json!({
            "type": "user.message",
            "processed_at": "2026-01-01T00:00:05.000Z",
            "content": [{"type": "text", "text": "new task"}],
        }),
    );
    advance_active_outcome(&mut active, &message);
    apply_projection(&mut outcomes, &message, active.as_deref(), true);
    assert_eq!(outcomes[0]["result"], "interrupted");
    assert_eq!(outcomes[0]["completed_at"], "2026-01-01T00:00:05.000Z");

    let late_end = new_event(
        "sevt_late_end",
        "span.outcome_evaluation_end",
        json!({
            "type": "span.outcome_evaluation_end",
            "outcome_id": outcome_id,
            "iteration": 0,
            "result": "needs_revision",
            "explanation": "late verdict",
            "processed_at": "2026-01-01T00:00:06.000Z",
        }),
    );
    advance_active_outcome(&mut active, &late_end);
    apply_projection(&mut outcomes, &late_end, active.as_deref(), true);
    assert_eq!(outcomes[0]["result"], "interrupted");
    assert_eq!(
        outcomes[0]["explanation"],
        "outcome evaluation superseded by newer user input"
    );
    assert_eq!(outcomes[0]["completed_at"], "2026-01-01T00:00:05.000Z");
    assert!(!has_open_outcome(&outcomes));

    let mut terminal = vec![outcome_row()];
    terminal[0]["result"] = json!("satisfied");
    terminal[0]["completed_at"] = json!("2026-01-01T00:00:02.000Z");
    let late_for_terminal = new_event(
        "sevt_late_terminal_end",
        "span.outcome_evaluation_end",
        json!({
            "type": "span.outcome_evaluation_end",
            "outcome_id": outcome_id,
            "iteration": 0,
            "result": "needs_revision",
            "explanation": "late verdict",
            "processed_at": "2026-01-01T00:00:06.000Z",
        }),
    );
    apply_projection(&mut terminal, &late_for_terminal, None, true);
    assert_eq!(terminal[0]["result"], "satisfied");
    assert_eq!(terminal[0]["completed_at"], "2026-01-01T00:00:02.000Z");
}

#[test]
fn primary_user_interrupt_converges_open_outcome_rows() {
    let mut outcomes = vec![outcome_row()];
    outcomes[0]["result"] = json!("running");
    let mut active = Some("outc_1".to_owned());
    let interrupt = new_event(
        "sevt_interrupt",
        "user.interrupt",
        json!({
            "type": "user.interrupt",
            "processed_at": "2026-01-01T00:00:07.000Z",
        }),
    );
    advance_active_outcome(&mut active, &interrupt);
    apply_projection(&mut outcomes, &interrupt, active.as_deref(), true);
    assert!(active.is_none());
    assert_eq!(outcomes[0]["result"], "interrupted");
    assert_eq!(
        outcomes[0]["explanation"],
        "outcome evaluation interrupted by user"
    );
    assert_eq!(outcomes[0]["completed_at"], "2026-01-01T00:00:07.000Z");
    assert!(!has_open_outcome(&outcomes));

    let mut child_outcomes = vec![outcome_row()];
    child_outcomes[0]["result"] = json!("evaluating");
    apply_projection(&mut child_outcomes, &interrupt, None, false);
    assert_eq!(child_outcomes[0]["result"], "evaluating");
    assert!(child_outcomes[0]["completed_at"].is_null());
    assert!(has_open_outcome(&child_outcomes));
}

#[test]
fn new_define_outcome_converges_other_open_rows_and_keeps_new_entry() {
    let mut pending = outcome_row();
    pending["outcome_id"] = json!("outc_pending");
    let mut running = outcome_row();
    running["outcome_id"] = json!("outc_running");
    running["result"] = json!("running");
    let mut evaluating = outcome_row();
    evaluating["outcome_id"] = json!("outc_evaluating");
    evaluating["result"] = json!("evaluating");
    let mut revising = outcome_row();
    revising["outcome_id"] = json!("outc_revising");
    revising["result"] = json!("needs_revision");
    let mut terminal = outcome_row();
    terminal["outcome_id"] = json!("outc_done");
    terminal["result"] = json!("satisfied");
    terminal["completed_at"] = json!("2026-01-01T00:00:01.000Z");
    let new_entry = json!({
        "type": "outcome_evaluation",
        "outcome_id": "outc_2",
        "description": "new work",
        "result": "pending",
        "iteration": 0,
        "completed_at": null,
        "explanation": null,
    });
    let mut outcomes = vec![pending, running, evaluating, revising, terminal, new_entry];
    let mut active = Some("outc_evaluating".to_owned());
    let define = NewSessionEvent {
        id: "sevt_define_2".to_owned(),
        event_type: "user.define_outcome".to_owned(),
        payload: json!({
            "type": "user.define_outcome",
            "outcome_id": "outc_2",
            "processed_at": "2026-01-01T00:00:06.000Z",
        }),
        thread_id: None,
        outcome: None,
    };
    advance_active_outcome(&mut active, &define);
    apply_projection(&mut outcomes, &define, active.as_deref(), true);
    assert_eq!(active.as_deref(), Some("outc_2"));
    for entry in &outcomes[..4] {
        assert_eq!(entry["result"], "interrupted");
        assert_eq!(
            entry["explanation"],
            "outcome evaluation superseded by newer user input"
        );
        assert_eq!(entry["completed_at"], "2026-01-01T00:00:06.000Z");
    }
    assert_eq!(outcomes[4]["result"], "satisfied");
    assert_eq!(outcomes[4]["completed_at"], "2026-01-01T00:00:01.000Z");
    assert_eq!(outcomes[5]["result"], "pending");
    assert!(outcomes[5]["completed_at"].is_null());
    assert!(has_open_outcome(&outcomes));
}

#[test]
fn child_thread_input_does_not_converge_primary_outcome_rows() {
    let mut outcomes = vec![outcome_row()];
    let message = new_event(
        "sevt_child_msg",
        "user.message",
        json!({
            "type": "user.message",
            "processed_at": "2026-01-01T00:00:05.000Z",
            "content": [{"type": "text", "text": "child-targeted message"}],
        }),
    );
    apply_projection(&mut outcomes, &message, None, false);
    assert_eq!(outcomes[0]["result"], "pending");
    assert!(outcomes[0]["completed_at"].is_null());
    assert!(has_open_outcome(&outcomes));

    let new_row = json!({
        "type": "outcome_evaluation",
        "outcome_id": "outc_child_define",
        "description": "child event",
        "result": "pending",
        "iteration": 0,
        "completed_at": null,
        "explanation": null,
    });
    outcomes.push(new_row);
    let define = new_event(
        "sevt_child_define",
        "user.define_outcome",
        json!({
            "type": "user.define_outcome",
            "outcome_id": "outc_child_define",
            "processed_at": "2026-01-01T00:00:06.000Z",
        }),
    );
    apply_projection(&mut outcomes, &define, None, false);
    assert_eq!(outcomes[0]["result"], "pending");
    assert_eq!(outcomes[1]["result"], "pending");
}
