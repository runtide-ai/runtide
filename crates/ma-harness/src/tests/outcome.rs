// SPDX-License-Identifier: Apache-2.0

use serde_json::json;

use super::event;
use crate::StoredEvent;
use crate::outcome::{
    MAX_OUTCOME_EXPLANATION_CHARS, build_canonical_evidence, clamp_max_iterations,
    find_active_outcome, is_outcome_feedback_message, normalize_outcome_explanation,
    outcome_evaluation_end, outcome_evaluation_ongoing, outcome_evaluation_start,
    outcome_feedback_text, render_outcome_message,
};

fn thread_event(
    seq: i64,
    id: &str,
    event_type: &str,
    thread_id: &str,
    data: serde_json::Value,
) -> StoredEvent {
    let mut event = event(seq, id, event_type, data);
    event.thread_id = Some(thread_id.to_owned());
    event
}

fn define_outcome(seq: i64, outcome_id: &str, max_iterations: serde_json::Value) -> StoredEvent {
    event(
        seq,
        "sevt_define",
        "user.define_outcome",
        json!({
            "type": "user.define_outcome",
            "id": "sevt_define",
            "processed_at": "2026-01-01T00:00:00.000Z",
            "outcome_id": outcome_id,
            "description": "ship it",
            "max_iterations": max_iterations,
            "rubric": {"type": "text", "content": "done"},
        }),
    )
}

#[test]
fn clamps_max_iterations_to_default_and_ceiling() {
    assert_eq!(clamp_max_iterations(None), 3);
    assert_eq!(clamp_max_iterations(Some(0)), 3);
    assert_eq!(clamp_max_iterations(Some(-5)), 3);
    assert_eq!(clamp_max_iterations(Some(1)), 1);
    assert_eq!(clamp_max_iterations(Some(20)), 20);
    assert_eq!(clamp_max_iterations(Some(25)), 20);
}

#[test]
fn feedback_text_and_detection_match_contract() {
    let text = outcome_feedback_text(0, "missing tests");
    assert_eq!(
        text,
        "<outcome_feedback iteration=\"0\">\nmissing tests\n\nAddress the feedback and try again.\n</outcome_feedback>"
    );
    assert_eq!(
        outcome_feedback_text(2, ""),
        "<outcome_feedback iteration=\"2\">\n(no explanation)\n\nAddress the feedback and try again.\n</outcome_feedback>"
    );
    let message = json!({
        "type": "user.message",
        "content": [{"type": "text", "text": text}],
    });
    assert!(is_outcome_feedback_message(&message));
    let emitted = json!({
        "type": "user.message",
        "content": [{"type": "text", "text": outcome_feedback_text(3, "again")}],
    });
    assert!(is_outcome_feedback_message(&emitted));
    let ordinary = json!({
        "type": "user.message",
        "content": [{"type": "text", "text": "hello"}],
    });
    assert!(!is_outcome_feedback_message(&ordinary));
    let mutated = json!({
        "type": "user.message",
        "content": [{"type": "text", "text": format!("{text} trailing")}],
    });
    assert!(!is_outcome_feedback_message(&mutated));

    assert_eq!(normalize_outcome_explanation("  short \n"), "short");
    let long = "z".repeat(MAX_OUTCOME_EXPLANATION_CHARS + 100);
    let capped = outcome_feedback_text(1, &long);
    assert!(capped.contains(&"z".repeat(MAX_OUTCOME_EXPLANATION_CHARS)));
    assert!(!capped.contains(&"z".repeat(MAX_OUTCOME_EXPLANATION_CHARS + 1)));
}

#[test]
fn span_builders_emit_strict_wire_fields() {
    let start = outcome_evaluation_start("outc_1", 0, "2026-01-01T00:00:00.000Z");
    assert_eq!(start.event_type, "span.outcome_evaluation_start");
    assert_eq!(
        start.payload,
        json!({
            "type": "span.outcome_evaluation_start",
            "id": start.id,
            "processed_at": "2026-01-01T00:00:00.000Z",
            "iteration": 0,
            "outcome_id": "outc_1",
        })
    );
    let ongoing = outcome_evaluation_ongoing("outc_1", 1, "2026-01-01T00:00:01.000Z");
    assert_eq!(ongoing.event_type, "span.outcome_evaluation_ongoing");
    assert_eq!(ongoing.payload["iteration"], 1);
    assert_eq!(ongoing.payload["outcome_id"], "outc_1");

    let usage = json!({
        "input_tokens": 10,
        "output_tokens": 5,
        "cache_creation_input_tokens": 0,
        "cache_read_input_tokens": 2,
    });
    let end = outcome_evaluation_end(
        "outc_1",
        &start.id,
        0,
        "needs_revision",
        "fix the tests",
        &usage,
        "2026-01-01T00:00:02.000Z",
    );
    assert_eq!(end.event_type, "span.outcome_evaluation_end");
    assert_eq!(end.payload["outcome_evaluation_start_id"], start.id);
    assert_eq!(end.payload["result"], "needs_revision");
    assert_eq!(end.payload["explanation"], "fix the tests");
    assert_eq!(end.payload["usage"], usage);
    assert_eq!(end.payload["outcome_id"], "outc_1");
}

#[test]
fn derive_active_outcome_tracks_iterations_supersession_and_feedback() {
    let events = vec![define_outcome(1, "outc_1", json!(null))];
    let active = find_active_outcome(&events, "thr_primary").expect("active outcome");
    assert_eq!(active.outcome_id, "outc_1");
    assert_eq!(active.iteration, 0);
    assert_eq!(active.max_iterations, None);

    let start = outcome_evaluation_start("outc_1", 0, "2026-01-01T00:00:01.000Z");
    let end = outcome_evaluation_end(
        "outc_1",
        &start.id,
        0,
        "needs_revision",
        "again",
        &json!({}),
        "2026-01-01T00:00:02.000Z",
    );
    let feedback = crate::outcome::outcome_feedback_message(
        &outcome_feedback_text(0, "again"),
        "2026-01-01T00:00:03.000Z",
    );
    let mut events = events;
    events.push(event(
        2,
        &start.id,
        &start.event_type,
        start.payload.clone(),
    ));
    events.push(event(3, &end.id, &end.event_type, end.payload.clone()));
    events.push(event(
        4,
        &feedback.id,
        &feedback.event_type,
        feedback.payload.clone(),
    ));
    let active = find_active_outcome(&events, "thr_primary").expect("revising outcome");
    assert_eq!(active.iteration, 1);
    assert_eq!(active.description, "ship it");

    let terminal = outcome_evaluation_end(
        "outc_1",
        &start.id,
        1,
        "satisfied",
        "ok",
        &json!({}),
        "2026-01-01T00:00:04.000Z",
    );
    events.push(event(
        5,
        &terminal.id,
        &terminal.event_type,
        terminal.payload.clone(),
    ));
    assert!(find_active_outcome(&events, "thr_primary").is_none());

    let mut superseded = vec![define_outcome(1, "outc_2", json!(3))];
    superseded.push(event(
        2,
        "sevt_msg",
        "user.message",
        json!({"type": "user.message", "content": [{"type": "text", "text": "new task"}]}),
    ));
    assert!(find_active_outcome(&superseded, "thr_primary").is_none());
}

#[test]
fn evidence_whitelists_redacts_and_marks_failures() {
    let events = vec![
        event(
            1,
            "sevt_msg",
            "user.message",
            json!({"type": "user.message", "content": [{"type": "text", "text": "hidden"}]}),
        ),
        event(
            2,
            "sevt_agent",
            "agent.message",
            json!({
                "type": "agent.message",
                "content": [{"type": "text", "text": "Bearer sk-secret-token"}],
                "authorization": "raw-secret"
            }),
        ),
        thread_event(
            3,
            "sevt_tool",
            "agent.tool_use",
            "thr_child",
            json!({
                "type": "agent.tool_use",
                "name": "bash",
                "input": {
                    "command": "echo ok",
                    "cookie": "sid=1",
                    "set-cookie": "sid=2",
                    "auth": "auth-value",
                    "authHeader": "header-value",
                    "author": "alice",
                    "monkey": "safe",
                    "key_id": "k1"
                }
            }),
        ),
        event(
            4,
            "sevt_result",
            "agent.tool_result",
            json!({"type": "agent.tool_result", "tool_use_id": "sevt_tool", "content": [{"type": "text", "text": "failed"}], "is_error": true}),
        ),
    ];
    let evidence = build_canonical_evidence(&events, "thr_primary");
    assert!(!evidence.incomplete);
    assert!(evidence.failed);
    assert!(!evidence.text.contains("hidden"));
    assert!(!evidence.text.contains("sk-secret-token"));
    assert!(!evidence.text.contains("raw-secret"));
    assert!(!evidence.text.contains("sid=1"));
    assert!(!evidence.text.contains("sid=2"));
    assert!(!evidence.text.contains("auth-value"));
    assert!(!evidence.text.contains("header-value"));
    assert!(evidence.text.contains("\"cookie\":\"[redacted]\""));
    assert!(evidence.text.contains("\"set-cookie\":\"[redacted]\""));
    assert!(evidence.text.contains("\"auth\":\"[redacted]\""));
    assert!(evidence.text.contains("\"authHeader\":\"[redacted]\""));
    assert!(evidence.text.contains("\"author\":\"alice\""));
    assert!(evidence.text.contains("\"monkey\":\"safe\""));
    assert!(evidence.text.contains("\"key_id\":\"k1\""));
    assert!(evidence.text.contains("[redacted]"));
    assert!(
        evidence
            .text
            .contains("\"session_thread_id\":\"thr_child\"")
    );

    let empty = build_canonical_evidence(&[], "thr_primary");
    assert!(empty.incomplete);
    assert!(!empty.failed);
}

#[test]
fn evidence_includes_client_executed_tool_results() {
    let success_events = vec![
        event(
            1,
            "sevt_tool",
            "agent.tool_use",
            json!({"type": "agent.tool_use", "tool_use_id": "toolu_1", "name": "bash"}),
        ),
        event(
            2,
            "sevt_result",
            "user.tool_result",
            json!({
                "type": "user.tool_result",
                "tool_use_id": "toolu_1",
                "content": [{"type": "text", "text": "ok"}],
                "is_error": false
            }),
        ),
    ];
    let success = build_canonical_evidence(&success_events, "thr_primary");
    assert!(!success.incomplete);
    assert!(!success.failed);
    assert!(success.text.contains("\"type\":\"user.tool_result\""));
    assert!(success.text.contains("\"is_error\":false"));

    let error_events = vec![
        event(
            1,
            "sevt_tool",
            "agent.custom_tool_use",
            json!({
                "type": "agent.custom_tool_use",
                "custom_tool_use_id": "ctoolu_1",
                "name": "deploy"
            }),
        ),
        event(
            2,
            "sevt_result",
            "user.custom_tool_result",
            json!({
                "type": "user.custom_tool_result",
                "custom_tool_use_id": "ctoolu_1",
                "content": [{"type": "text", "text": "failed"}],
                "is_error": true
            }),
        ),
    ];
    let error = build_canonical_evidence(&error_events, "thr_primary");
    assert!(!error.incomplete);
    assert!(error.failed);
    assert!(error.text.contains("\"type\":\"user.custom_tool_result\""));
    assert!(error.text.contains("\"is_error\":true"));
}

#[test]
fn evidence_redacts_secret_tokens_in_the_middle_of_text() {
    let events = vec![
        event(
            1,
            "sevt_agent",
            "agent.message",
            json!({
                "type": "agent.message",
                "content": [{"type": "text", "text": "prefix sk-middle-secret-token suffix"}]
            }),
        ),
        event(
            2,
            "sevt_tool",
            "agent.tool_use",
            json!({
                "type": "agent.tool_use",
                "name": "bash",
                "input": {
                    "command": "echo upstream=ma_key_middle-secret-value ok"
                }
            }),
        ),
    ];
    let evidence = build_canonical_evidence(&events, "thr_primary");
    assert!(!evidence.incomplete);
    assert!(!evidence.text.contains("sk-middle-secret-token"));
    assert!(!evidence.text.contains("ma_key_middle-secret-value"));
    assert!(evidence.text.contains("prefix [redacted] suffix"));
    assert!(evidence.text.contains("echo [redacted] ok"));
}

#[test]
fn evidence_truncates_at_budget_and_marks_incomplete() {
    let big = "x".repeat(60_000);
    let events = vec![event(
        7,
        "sevt_agent",
        "agent.message",
        json!({"type": "agent.message", "content": [{"type": "text", "text": big}]}),
    )];
    let evidence = build_canonical_evidence(&events, "thr_primary");
    assert!(evidence.incomplete);
    assert!(evidence.text.contains("truncated canonical evidence"));
    assert!(evidence.text.contains("seq=7"));
}

#[test]
fn renders_define_outcome_for_model_context() {
    let data = json!({
        "type": "user.define_outcome",
        "outcome_id": "outc_1",
        "description": "write summary.md",
        "rubric": {"type": "file", "file_id": "file_1"},
    });
    assert_eq!(
        render_outcome_message(&data).expect("rendered"),
        "<outcome id=\"outc_1\">\nwrite summary.md\n\nRubric:\n[rubric file: file_1]\n</outcome>"
    );
}
