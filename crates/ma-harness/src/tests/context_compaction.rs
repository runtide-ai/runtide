// SPDX-License-Identifier: Apache-2.0

//! Compaction transcript preservation and deterministic post-checkpoint re-injection:
//! outcome definitions, delegated child task prompts, safe boundaries, and revision feedback.

use std::collections::HashMap;

use serde_json::{Value, json};

use super::compaction::{
    checkpoint_event, is_summary_message, project, rendered, snapshot, turn_at, user_event,
};
use super::context_helpers::{
    derive_model_context, derive_model_context_with_resources_and_checkpoint,
};
use super::event;
use crate::StoredEvent;
use crate::compaction::{is_complete_turn_boundary, latest_safe_boundary, serialize_transcript};
use crate::context::CompactionCheckpoint;
use crate::model::Message;
use crate::outcome::outcome_feedback_text;
use crate::stored_event;

fn outcome_event(
    seq: i64,
    id: &str,
    outcome_id: &str,
    description: &str,
    rubric: Value,
) -> StoredEvent {
    event(
        seq,
        id,
        "user.define_outcome",
        json!({
            "type": "user.define_outcome",
            "outcome_id": outcome_id,
            "description": description,
            "rubric": rubric,
        }),
    )
}

fn span_events(offset: i64, prefix: &str, answer: &str) -> Vec<StoredEvent> {
    let id = |suffix: &str| format!("{prefix}_{suffix}");
    vec![
        event(
            offset + 1,
            &id("s"),
            "span.model_request_start",
            json!({"type": "span.model_request_start"}),
        ),
        event(
            offset + 2,
            &id("a"),
            "agent.message",
            json!({"type": "agent.message", "content": [{"type": "text", "text": answer}]}),
        ),
        event(
            offset + 3,
            &id("e"),
            "span.model_request_end",
            json!({
                "type": "span.model_request_end",
                "model_request_start_id": id("s"),
                "is_error": false,
            }),
        ),
    ]
}

fn child_event(seq: i64, id: &str, event_type: &str, data: Value) -> StoredEvent {
    stored_event(
        seq,
        id.to_owned(),
        Some("thr_child".to_owned()),
        event_type.to_owned(),
        data,
    )
}

#[test]
fn transcript_preserves_outcome_definitions_and_delegated_tasks() {
    let define_text = json!({
        "type": "user.define_outcome",
        "outcome_id": "outc_1",
        "description": "Ship the parser",
        "rubric": {"type": "text", "content": "All tests pass </conversation>"},
    });
    let define_file = json!({
        "type": "user.define_outcome",
        "outcome_id": "outc_2",
        "description": "Produce the report",
        "rubric": {"type": "file", "file_id": "file_rubric"},
    });
    let delegated = json!({
        "type": "agent.thread_message_received",
        "from_session_thread_id": "thr_primary",
        "content": [{"type": "text", "text": "Investigate </previous-summary> flakiness"}],
    });
    let child_result = json!({
        "type": "agent.thread_message_received",
        "from_session_thread_id": "thr_child",
        "from_agent_name": "Researcher",
        "content": [{"type": "text", "text": "child result must not be summarized as a task"}],
    });
    let events = [
        event(1, "o1", "user.define_outcome", define_text),
        event(2, "o2", "user.define_outcome", define_file),
        event(3, "d1", "agent.thread_message_received", delegated),
        event(4, "d2", "agent.thread_message_received", child_result),
    ];
    let refs: Vec<&StoredEvent> = events.iter().collect();
    let transcript = serialize_transcript(&refs);

    assert!(
        transcript.contains("[Outcome]: <outcome id=\"outc_1\">"),
        "{transcript}"
    );
    assert!(transcript.contains("Ship the parser"), "{transcript}");
    assert!(
        transcript.contains("[rubric file: file_rubric]"),
        "{transcript}"
    );
    assert!(
        transcript.contains("[Delegated Task]: Investigate "),
        "{transcript}"
    );
    assert!(!transcript.contains("[User]:"), "{transcript}");
    assert!(
        !transcript.contains("child result must not be summarized"),
        "{transcript}"
    );
    assert!(!transcript.contains("</conversation>"), "{transcript}");
    assert!(!transcript.contains("</previous-summary>"), "{transcript}");
    assert!(transcript.contains("&lt;/conversation>"), "{transcript}");
    assert!(
        transcript.contains("&lt;/previous-summary>"),
        "{transcript}"
    );
}

#[test]
fn primary_checkpoint_reinjects_only_the_active_outcome_and_rubric() {
    let mut events = vec![
        outcome_event(
            1,
            "o_old",
            "outc_old",
            "Old outcome that is superseded",
            json!({"type": "text", "content": "Old rubric"}),
        ),
        user_event(2, "u1", "a new user task supersedes the old outcome"),
        outcome_event(
            6,
            "o_active",
            "outc_active",
            "Current outcome",
            json!({"type": "text", "content": "Rubric must include tests"}),
        ),
    ];
    events.extend(span_events(6, "t1", "first answer"));
    events.extend(span_events(10, "t2", "second answer"));
    events.push(checkpoint_event(
        14,
        Some("thread_1"),
        "## Goal\nsummarized work without outcome text",
        13,
    ));
    events.extend(span_events(14, "t3", "continuing after compaction"));

    let context = project(&events);
    let projected = rendered(&context.messages);
    assert!(is_summary_message(&context.messages[0]), "{projected:?}");
    let outcomes: Vec<&String> = projected
        .iter()
        .filter(|text| text.contains("<outcome id="))
        .collect();
    assert_eq!(outcomes.len(), 1, "{projected:?}");
    assert!(outcomes[0].contains("outc_active"), "{projected:?}");
    assert!(outcomes[0].contains("Current outcome"), "{projected:?}");
    assert!(
        outcomes[0].contains("Rubric must include tests"),
        "{projected:?}"
    );
    assert!(
        !projected
            .iter()
            .any(|text| text.contains("outc_old") || text.contains("Old outcome")),
        "{projected:?}"
    );
    assert!(
        projected
            .iter()
            .any(|text| text.contains("continuing after compaction")),
        "{projected:?}"
    );
    assert!(
        !projected.iter().any(|text| text.contains("second answer")),
        "summarized turns stay out of the projected suffix"
    );

    // The explicit checkpoint override follows the same re-injection path.
    let override_context = derive_model_context_with_resources_and_checkpoint(
        &events,
        &snapshot(),
        "thread_1",
        &HashMap::new(),
        "mock",
        "model",
        &std::collections::BTreeMap::new(),
        &[],
        &[],
        Some(&CompactionCheckpoint {
            summary: "## Goal\noverride summary".to_owned(),
            boundary_seq: 13,
        }),
    )
    .expect("project with override");
    let override_messages: Vec<String> = override_context
        .messages
        .iter()
        .map(super::compaction::text_of)
        .collect();
    assert!(
        override_messages
            .iter()
            .any(|text| text.contains("outc_active")),
        "{override_messages:?}"
    );
    assert!(
        !override_messages
            .iter()
            .any(|text| text.contains("outc_old")),
        "{override_messages:?}"
    );
}

#[test]
fn interrupted_and_terminal_outcomes_are_not_reinjected() {
    let mut events = vec![
        outcome_event(
            1,
            "o_int",
            "outc_int",
            "Interrupted outcome",
            json!({"type": "text", "content": "rubric"}),
        ),
        event(
            2,
            "interrupt",
            "user.interrupt",
            json!({"type": "user.interrupt"}),
        ),
    ];
    events.extend(span_events(2, "t1", "work after interrupt"));
    events.push(checkpoint_event(6, Some("thread_1"), "## Goal\nsummary", 5));
    events.extend(span_events(6, "t2", "continued"));

    let context = project(&events);
    let projected = rendered(&context.messages);
    assert!(is_summary_message(&context.messages[0]), "{projected:?}");
    assert!(
        !projected.iter().any(|text| text.contains("<outcome")),
        "{projected:?}"
    );
    assert!(projected.iter().any(|text| text.contains("continued")));

    let mut terminal = vec![outcome_event(
        1,
        "o_done",
        "outc_done",
        "Satisfied outcome",
        json!({"type": "text", "content": "rubric"}),
    )];
    terminal.extend(span_events(1, "done", "finished work"));
    terminal.push(event(
        5,
        "eval_start",
        "span.outcome_evaluation_start",
        json!({
            "type": "span.outcome_evaluation_start",
            "outcome_id": "outc_done",
            "iteration": 0,
        }),
    ));
    terminal.push(event(
        6,
        "eval_end",
        "span.outcome_evaluation_end",
        json!({
            "type": "span.outcome_evaluation_end",
            "outcome_evaluation_start_id": "eval_start",
            "outcome_id": "outc_done",
            "iteration": 0,
            "result": "satisfied",
            "explanation": "met",
            "usage": {},
        }),
    ));
    terminal.push(checkpoint_event(7, Some("thread_1"), "## Goal\nsummary", 6));
    terminal.extend(span_events(7, "next", "continuing"));
    let context = project(&terminal);
    let projected = rendered(&context.messages);
    assert!(is_summary_message(&context.messages[0]), "{projected:?}");
    assert!(
        !projected.iter().any(|text| text.contains("<outcome")),
        "satisfied outcome must not be re-injected: {projected:?}"
    );
    assert!(projected.iter().any(|text| text.contains("continuing")));
}

#[test]
fn file_rubric_reinjection_keeps_only_the_pointer() {
    let mut events = vec![outcome_event(
        1,
        "o_file",
        "outc_file",
        "Produce the report",
        json!({"type": "file", "file_id": "file_rubric_1"}),
    )];
    events.extend(span_events(1, "t1", "first draft"));
    events.push(checkpoint_event(
        5,
        Some("thread_1"),
        "## Goal\nproduce report",
        4,
    ));
    events.extend(span_events(5, "t2", "revising"));

    let context = project(&events);
    let projected = rendered(&context.messages);
    let outcome = projected
        .iter()
        .find(|text| text.contains("<outcome id="))
        .expect("re-injected outcome");
    assert!(outcome.contains("outc_file"), "{projected:?}");
    assert!(
        outcome.contains("Rubric:\n[rubric file: file_rubric_1]"),
        "{outcome}"
    );
}

#[test]
fn outcome_defined_after_the_boundary_is_not_duplicated() {
    let mut events = turn_at(0, "old", "old question", "old answer");
    events.push(checkpoint_event(
        5,
        Some("thread_1"),
        "## Goal\nold discussion",
        4,
    ));
    events.push(outcome_event(
        6,
        "o_new",
        "outc_new",
        "Fresh outcome",
        json!({"type": "text", "content": "fresh rubric"}),
    ));
    events.extend(span_events(6, "fresh", "fresh answer"));

    let context = project(&events);
    let projected = rendered(&context.messages);
    assert_eq!(
        projected
            .iter()
            .filter(|text| text.contains("<outcome id="))
            .count(),
        1,
        "{projected:?}"
    );
    assert!(projected.iter().any(|text| text.contains("Fresh outcome")));
}

#[test]
fn revision_feedback_after_evaluation_keeps_the_outcome_reinjected() {
    let feedback = outcome_feedback_text(0, "fix the broken link");
    let mut events = vec![outcome_event(
        1,
        "o_rev",
        "outc_rev",
        "Improve docs",
        json!({"type": "text", "content": "All links valid"}),
    )];
    events.extend(span_events(1, "t1", "initial work"));
    events.push(event(
        5,
        "eval_start",
        "span.outcome_evaluation_start",
        json!({
            "type": "span.outcome_evaluation_start",
            "outcome_id": "outc_rev",
            "iteration": 0,
        }),
    ));
    events.push(event(
        6,
        "eval_ongoing",
        "span.outcome_evaluation_ongoing",
        json!({
            "type": "span.outcome_evaluation_ongoing",
            "outcome_id": "outc_rev",
            "iteration": 0,
        }),
    ));
    events.push(event(
        7,
        "eval_end",
        "span.outcome_evaluation_end",
        json!({
            "type": "span.outcome_evaluation_end",
            "outcome_evaluation_start_id": "eval_start",
            "outcome_id": "outc_rev",
            "iteration": 0,
            "result": "needs_revision",
            "explanation": "fix the broken link",
            "usage": {},
        }),
    ));
    events.push(checkpoint_event(
        8,
        Some("thread_1"),
        "## Goal\nimprove docs",
        7,
    ));
    events.push(user_event(9, "feedback", &feedback));
    events.extend(span_events(9, "t2", "fixing links"));

    let context = project(&events);
    let projected = rendered(&context.messages);
    let outcome = projected
        .iter()
        .find(|text| text.contains("<outcome id="))
        .expect("active outcome survives revision feedback");
    assert!(outcome.contains("outc_rev"), "{projected:?}");
    assert!(outcome.contains("All links valid"), "{projected:?}");
    assert!(
        projected
            .iter()
            .any(|text| text.contains("fix the broken link")),
        "{projected:?}"
    );
    assert!(
        projected.iter().any(|text| text.contains("fixing links")),
        "{projected:?}"
    );
}

#[test]
fn child_checkpoint_reinjects_the_delegated_task_prompt() {
    let events = vec![
        child_event(
            1,
            "delegated",
            "agent.thread_message_received",
            json!({
                "type": "agent.thread_message_received",
                "from_session_thread_id": "thr_primary",
                "content": [{"type": "text", "text": "Investigate the flaky test"}],
            }),
        ),
        child_event(
            2,
            "s1",
            "span.model_request_start",
            json!({"type": "span.model_request_start"}),
        ),
        child_event(
            3,
            "a1",
            "agent.message",
            json!({"type": "agent.message", "content": [{"type": "text", "text": "starting"}]}),
        ),
        child_event(
            4,
            "e1",
            "span.model_request_end",
            json!({"type": "span.model_request_end", "model_request_start_id": "s1", "is_error": false}),
        ),
        checkpoint_event(5, Some("thr_child"), "## Goal\ninvestigate flakiness", 4),
        child_event(
            6,
            "s2",
            "span.model_request_start",
            json!({"type": "span.model_request_start"}),
        ),
        child_event(
            7,
            "a2",
            "agent.message",
            json!({"type": "agent.message", "content": [{"type": "text", "text": "still investigating"}]}),
        ),
        child_event(
            8,
            "e2",
            "span.model_request_end",
            json!({"type": "span.model_request_end", "model_request_start_id": "s2", "is_error": false}),
        ),
    ];

    let context = derive_model_context(
        &events,
        &snapshot(),
        "thr_child",
        &HashMap::new(),
        "mock",
        "model",
    )
    .expect("child context");
    let projected = rendered(&context.messages);
    assert!(is_summary_message(&context.messages[0]), "{projected:?}");
    assert_eq!(
        projected
            .iter()
            .filter(|text| text.contains("Investigate the flaky test"))
            .count(),
        1,
        "{projected:?}"
    );
    assert!(
        projected
            .iter()
            .any(|text| text.contains("still investigating")),
        "{projected:?}"
    );
}

#[test]
fn safe_boundary_can_start_at_an_outcome_definition() {
    let mut events = turn_at(0, "a", "question", "answer");
    events.push(outcome_event(
        5,
        "o_boundary",
        "outc_boundary",
        "Next outcome",
        json!({"type": "text", "content": "rubric"}),
    ));
    let refs: Vec<&StoredEvent> = events.iter().collect();
    let split = latest_safe_boundary(&refs).expect("safe boundary");
    assert_eq!(split, 4);
    assert_eq!(refs[split].event_type, "user.define_outcome");
    assert!(is_complete_turn_boundary(&refs[..split]));
}

#[test]
fn delegation_prompt_is_projected_before_compaction_too() {
    let events = vec![
        child_event(
            1,
            "delegated",
            "agent.thread_message_received",
            json!({
                "type": "agent.thread_message_received",
                "from_session_thread_id": "thr_primary",
                "content": [{"type": "text", "text": "Investigate the flaky test"}],
            }),
        ),
        child_event(
            2,
            "s1",
            "span.model_request_start",
            json!({"type": "span.model_request_start"}),
        ),
        child_event(
            3,
            "a1",
            "agent.message",
            json!({"type": "agent.message", "content": [{"type": "text", "text": "starting"}]}),
        ),
        child_event(
            4,
            "e1",
            "span.model_request_end",
            json!({"type": "span.model_request_end", "model_request_start_id": "s1", "is_error": false}),
        ),
    ];
    let context = derive_model_context(
        &events,
        &snapshot(),
        "thr_child",
        &HashMap::new(),
        "mock",
        "model",
    )
    .expect("child context");
    let projected = rendered(&context.messages);
    assert!(
        projected[0].contains("Investigate the flaky test"),
        "{projected:?}"
    );
}

#[test]
fn mid_span_input_events_project_after_tool_results_in_order() {
    let events = vec![
        user_event(1, "u1", "hello"),
        event(
            2,
            "s1",
            "span.model_request_start",
            json!({"type": "span.model_request_start"}),
        ),
        event(
            3,
            "u_mid",
            "user.message",
            json!({"type": "user.message", "content": [{"type": "text", "text": "steer mid-request"}]}),
        ),
        event(
            4,
            "sys_mid",
            "system.message",
            json!({"type": "system.message", "content": [{"type": "text", "text": "system note"}]}),
        ),
        outcome_event(
            5,
            "o_mid",
            "outc_mid",
            "Mid-window outcome",
            json!({"type": "text", "content": "rubric"}),
        ),
        event(
            6,
            "recv_child",
            "agent.thread_message_received",
            json!({
                "type": "agent.thread_message_received",
                "from_session_thread_id": "thr_child",
                "from_agent_name": "Researcher",
                "content": [{"type": "text", "text": "child result"}],
            }),
        ),
        event(
            7,
            "m1",
            "agent.message",
            json!({"type": "agent.message", "content": [{"type": "text", "text": "calling"}]}),
        ),
        event(
            8,
            "t1",
            "agent.tool_use",
            json!({"type": "agent.tool_use", "name": "bash", "input": {"command": "echo hi"}}),
        ),
        event(
            9,
            "e1",
            "span.model_request_end",
            json!({"type": "span.model_request_end", "model_request_start_id": "s1", "is_error": false}),
        ),
        event(
            10,
            "r1",
            "agent.tool_result",
            json!({"type": "agent.tool_result", "tool_use_id": "t1", "content": [{"type": "text", "text": "ok"}], "is_error": false}),
        ),
    ];
    let context = derive_model_context(
        &events,
        &snapshot(),
        "thread_1",
        &HashMap::new(),
        "mock",
        "model",
    )
    .expect("context");
    let texts = rendered(&context.messages);
    assert_eq!(context.messages.len(), 6, "{texts:?}");
    assert!(matches!(context.messages[0], Message::User(_)));
    assert_eq!(texts[0], "hello");
    let Message::Assistant(assistant) = &context.messages[1] else {
        panic!("expected assistant, got {texts:?}");
    };
    assert_eq!(assistant.content.len(), 2);
    assert!(matches!(
        &assistant.content[1],
        crate::model::AssistantContentPart::ToolCall(call) if call.id == "t1"
    ));
    let Message::Tool(tool) = &context.messages[2] else {
        panic!("expected tool result, got {texts:?}");
    };
    assert_eq!(tool.content[0].id, "t1");
    assert!(matches!(context.messages[3], Message::User(_)));
    assert_eq!(texts[3], "steer mid-request");
    assert!(matches!(context.messages[4], Message::System(_)));
    assert_eq!(texts[4], "system note");
    assert!(matches!(context.messages[5], Message::User(_)));
    assert!(
        texts[5].contains("<outcome id=\"outc_mid\">") && texts[5].contains("Mid-window outcome"),
        "{texts:?}"
    );
    assert!(
        !texts.iter().any(|text| text.contains("child result")),
        "{texts:?}"
    );
    assert_eq!(
        texts
            .iter()
            .filter(|text| text.contains("steer mid-request"))
            .count(),
        1,
        "{texts:?}"
    );
}

#[test]
fn delegated_prompt_appended_mid_span_is_projected_in_child_thread() {
    let events = vec![
        child_event(
            1,
            "s1",
            "span.model_request_start",
            json!({"type": "span.model_request_start"}),
        ),
        child_event(
            2,
            "delegated",
            "agent.thread_message_received",
            json!({
                "type": "agent.thread_message_received",
                "from_session_thread_id": "thr_primary",
                "content": [{"type": "text", "text": "Investigate mid-request"}],
            }),
        ),
        child_event(
            3,
            "a1",
            "agent.message",
            json!({"type": "agent.message", "content": [{"type": "text", "text": "working"}]}),
        ),
        child_event(
            4,
            "e1",
            "span.model_request_end",
            json!({"type": "span.model_request_end", "model_request_start_id": "s1", "is_error": false}),
        ),
    ];
    let context = derive_model_context(
        &events,
        &snapshot(),
        "thr_child",
        &HashMap::new(),
        "mock",
        "model",
    )
    .expect("child context");
    let texts = rendered(&context.messages);
    assert_eq!(context.messages.len(), 2, "{texts:?}");
    assert_eq!(texts[0], "working");
    assert!(matches!(context.messages[1], Message::User(_)));
    assert_eq!(texts[1], "Investigate mid-request");
}
