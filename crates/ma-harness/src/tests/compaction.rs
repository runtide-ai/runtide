// SPDX-License-Identifier: Apache-2.0

//! Compaction building blocks: checkpoint events, projection, turn boundaries, transcript
//! serialization, summary requests, and trigger planning. The `native@1` driver integration
//! lives in [`super::compaction_driver`].

use std::collections::{BTreeMap, HashMap};

use serde_json::{Value, json};

use super::context_helpers::{
    derive_model_context, derive_model_context_with_resources_and_checkpoint,
};
use super::event;
use crate::budget::OUTPUT_FIT_HEADWAY_TOKENS;
use crate::compaction::{
    COMPACTED_TOOL_INPUT_MAX_BYTES, COMPACTED_TOOL_RESULT_MAX_BYTES, COMPACTION_MAX_OUTPUT_TOKENS,
    COMPACTION_SYSTEM_PROMPT, CompactionPlan, build_compaction_request, checkpoint_for,
    compaction_max_output_tokens, compaction_pressure, escape_boundary_tags,
    is_complete_turn_boundary, latest_safe_boundary, plan_compaction, serialize_transcript,
};
use crate::context::{
    AttemptState, CompactionCheckpoint, ModelContext, latest_compaction_checkpoint,
};
use crate::driver::CompactionTrigger;
use crate::events;
use crate::manifest::AttemptManifest;
use crate::model::{Message, UserContentPart};
use crate::policy::ToolCatalog;
use crate::provider::CacheBreakpoints;
use crate::{StoredEvent, stored_event};

pub(super) const TS: &str = "2026-01-02T03:04:05.678Z";
/// Compaction window used by driver tests: 80% of it is reachable with [`filler`] text.
pub(super) const WINDOW: u64 = 8_000;

/// ASCII filler of `chars` characters (~`chars / 2` estimated prompt tokens).
pub(super) fn filler(chars: usize) -> String {
    "x".repeat(chars)
}

fn content_event(seq: i64, id: &str, event_type: &str, text: &str) -> StoredEvent {
    let block = json!({"type": "text", "text": text});
    let data = json!({"type": event_type, "content": [block]});
    event(seq, id, event_type, data)
}

pub(super) fn user_event(seq: i64, id: &str, text: &str) -> StoredEvent {
    content_event(seq, id, "user.message", text)
}

fn assistant_event(seq: i64, id: &str, text: &str) -> StoredEvent {
    content_event(seq, id, "agent.message", text)
}

fn span_start(seq: i64, id: &str) -> StoredEvent {
    let data = json!({"type": "span.model_request_start"});
    event(seq, id, "span.model_request_start", data)
}

fn span_end(seq: i64, id: &str, start_id: &str) -> StoredEvent {
    let data = json!({"type": "span.model_request_end", "model_request_start_id": start_id});
    event(seq, id, "span.model_request_end", data)
}

fn tool_use_event(seq: i64, id: &str, name: &str) -> StoredEvent {
    let input = json!({"path": "a.txt"});
    let data = json!({"type": "agent.tool_use", "name": name, "input": input});
    event(seq, id, "agent.tool_use", data)
}

fn tool_result_event(seq: i64, id: &str, call: &str, text: &str, err: bool) -> StoredEvent {
    let block = json!({"type": "text", "text": text});
    let data = json!({"type": "agent.tool_result", "tool_use_id": call, "content": [block]});
    let mut data = data;
    data["is_error"] = json!(err);
    event(seq, id, "agent.tool_result", data)
}

pub(super) fn checkpoint_event(
    seq: i64,
    thread: Option<&str>,
    summary: &str,
    boundary: i64,
) -> StoredEvent {
    let draft = events::thread_context_compacted(summary, boundary, None, 4_096, "threshold", TS);
    let thread = thread.map(str::to_owned);
    stored_event(seq, draft.id, thread, draft.event_type, draft.payload)
}

/// One complete turn (4 events) starting at sequence `offset + 1`.
pub(super) fn turn_at(
    offset: i64,
    prefix: &str,
    user_text: &str,
    answer: &str,
) -> Vec<StoredEvent> {
    let id = |suffix: &str| format!("{prefix}_{suffix}");
    vec![
        user_event(offset + 1, &id("u"), user_text),
        span_start(offset + 2, &id("s")),
        assistant_event(offset + 3, &id("a"), answer),
        span_end(offset + 4, &id("e"), &id("s")),
    ]
}

pub(super) fn snapshot() -> Value {
    json!({"system": "be helpful", "model": "mock-model", "tools": [{"type": "agent_toolset_20260401"}]})
}

/// Returns whether `message` is the projected compaction summary (a leading user turn).
pub(super) fn is_summary_message(message: &Message) -> bool {
    let Message::User(user) = message else {
        return false;
    };
    matches!(
        user.content.first(),
        Some(UserContentPart::Text(part)) if part.text.contains("# Conversation Summary")
    )
}

pub(super) fn text_of(message: &Message) -> String {
    let value = serde_json::to_value(message).expect("message json");
    match value.get("content") {
        Some(Value::Array(parts)) => parts
            .iter()
            .filter_map(|part| part_text(part))
            .collect::<Vec<_>>()
            .join(" "),
        Some(Value::String(text)) => text.clone(),
        Some(other) => other.to_string(),
        None => String::new(),
    }
}

fn part_text(part: &Value) -> Option<&str> {
    let direct = part.get("text").and_then(Value::as_str);
    direct.or_else(|| part.get("value")?.get("text")?.as_str())
}

pub(super) fn rendered(messages: &[Message]) -> Vec<String> {
    messages.iter().map(text_of).collect()
}

/// Builds attempt replay state whose request manifest matches `snapshot`'s rendered request.
pub(super) fn matching_attempts(
    events: &[StoredEvent],
    snapshot: &Value,
    provider_id: &str,
    wire_model: &str,
) -> HashMap<String, AttemptState> {
    let catalog = ToolCatalog::from_snapshot(snapshot);
    let system = snapshot.get("system").and_then(Value::as_str).unwrap_or("");
    let manifest = AttemptManifest {
        system_sha256: Some(crate::manifest::system_sha256(system)),
        tool_count: Some(catalog.tools.len()),
        tools_sha256: Some(crate::manifest::tools_sha256(&catalog.tools)),
    };
    events
        .iter()
        .filter(|event| event.event_type == "span.model_request_start")
        .map(|event| {
            (
                event.id.clone(),
                AttemptState {
                    provider_id: provider_id.to_owned(),
                    wire_model: wire_model.to_owned(),
                    message: None,
                    manifest: Some(manifest.clone()),
                },
            )
        })
        .collect()
}

pub(super) fn project(events: &[StoredEvent]) -> ModelContext {
    let snapshot = snapshot();
    let attempts = matching_attempts(events, &snapshot, "mock", "model");
    derive_model_context(events, &snapshot, "thread_1", &attempts, "mock", "model")
        .expect("project")
}

fn plan_with(boundary: i64, previous: Option<&str>, transcript: &str) -> CompactionPlan {
    CompactionPlan {
        boundary_seq: boundary,
        boundary_event_id: Some(format!("evt_{boundary}")),
        previous_summary: previous.map(str::to_owned),
        transcript: transcript.to_owned(),
        tokens_before: 90_000,
        trigger: CompactionTrigger::ContextOverflow,
    }
}

#[test]
fn checkpoint_event_builder_carries_internal_fields_and_public_projection_strips_them() {
    let summary = "## Goal\nship it";
    let draft =
        events::thread_context_compacted(summary, 17, Some("evt_17"), 42_000, "threshold", TS);
    assert_eq!(draft.event_type, "agent.thread_context_compacted");
    assert_eq!(
        draft.event_type,
        events::THREAD_CONTEXT_COMPACTED_EVENT_TYPE
    );
    assert_eq!(draft.payload["id"], draft.id.as_str());
    assert_eq!(draft.payload["processed_at"], TS);
    assert_eq!(draft.payload["summary"], summary);
    assert_eq!(draft.payload["boundary_seq"], 17);
    assert_eq!(draft.payload["boundary_event_id"], "evt_17");
    assert_eq!(draft.payload["tokens_before"], 42_000);
    assert_eq!(draft.payload["trigger"], "threshold");

    let public = events::public_event_payload(&draft.event_type, &draft.payload);
    let public = public.as_object().expect("object");
    assert_eq!(public.len(), 3);
    for key in ["type", "id", "processed_at"] {
        let kept = public.get(key).and_then(Value::as_str);
        assert_eq!(kept, draft.payload.get(key).and_then(Value::as_str));
    }
    let internal = [
        "summary",
        "boundary_seq",
        "boundary_event_id",
        "tokens_before",
        "trigger",
    ];
    for field in internal {
        assert!(
            !public.contains_key(field),
            "{field} leaked into the public payload"
        );
    }

    for untouched in [
        events::user_message(&["hello".to_owned()], TS),
        events::agent_message(&["hi".to_owned()], TS),
    ] {
        let projected = events::public_event_payload(&untouched.event_type, &untouched.payload);
        assert_eq!(projected, untouched.payload);
    }
}

#[test]
fn checkpoint_projection_replaces_summarized_prefix_and_keeps_later_turns() {
    let mut events = turn_at(0, "early", "first question", "first answer");
    events.push(checkpoint_event(
        5,
        Some("thread_1"),
        "## Goal\nfinish the report",
        4,
    ));
    events.extend(turn_at(5, "late", "second question", "second answer"));
    let before = format!("{events:?}");

    let context = project(&events);

    assert!(
        is_summary_message(&context.messages[0]),
        "expected a leading user summary message, got {:?}",
        context.messages[0]
    );
    assert!(text_of(&context.messages[0]).contains("## Goal\nfinish the report"));
    let projected = rendered(&context.messages);
    assert_eq!(projected.len(), 3);
    assert!(
        !projected[1..]
            .iter()
            .any(|text| text.contains("first question")),
        "{projected:?}"
    );
    assert!(
        !projected[1..]
            .iter()
            .any(|text| text.contains("first answer")),
        "{projected:?}"
    );
    assert!(
        projected[1..]
            .iter()
            .any(|text| text.contains("second question"))
    );
    assert!(
        projected[1..]
            .iter()
            .any(|text| text.contains("second answer"))
    );

    // Projection never rewrites the canonical event slice.
    assert_eq!(format!("{events:?}"), before);
}

#[test]
fn latest_checkpoint_prefers_newest_valid_same_thread_checkpoint() {
    let events = vec![
        user_event(1, "u1", "one"),
        checkpoint_event(10, Some("thread_1"), "first summary", 5),
        checkpoint_event(20, Some("thread_other"), "other thread summary", 15),
        checkpoint_event(30, Some("thread_1"), "second summary", 25),
        // Newest for this thread but invalid: an empty summary is skipped.
        checkpoint_event(40, Some("thread_1"), "", 35),
    ];

    let newest = latest_compaction_checkpoint(&events, "thread_1").expect("checkpoint");
    assert_eq!(newest.summary, "second summary");
    assert_eq!(newest.boundary_seq, 25);
    let other = latest_compaction_checkpoint(&events, "thread_other").expect("checkpoint");
    assert_eq!(other.summary, "other thread summary");
    assert!(latest_compaction_checkpoint(&events, "thread_missing").is_none());
}

#[test]
fn turn_boundaries_never_split_a_model_span_or_tool_pair() {
    let events = [
        user_event(1, "u1", "question"),
        span_start(2, "s1"),
        tool_use_event(3, "t1", "read"),
        span_end(4, "e1", "s1"),
        tool_result_event(5, "r1", "t1", "file body", false),
        user_event(6, "u2", "next question"),
    ];
    let refs: Vec<&StoredEvent> = events.iter().collect();

    // Inside an open span, or before the matching tool result, the prefix is unsafe.
    assert!(!is_complete_turn_boundary(&refs[..2]));
    assert!(!is_complete_turn_boundary(&refs[..4]));
    assert!(is_complete_turn_boundary(&refs[..5]));
    assert!(is_complete_turn_boundary(&refs[..6]));

    let split = latest_safe_boundary(&refs).expect("safe boundary");
    assert_eq!(split, 5);
    assert_eq!(refs[split].event_type, "user.message");
    assert!(is_complete_turn_boundary(&refs[..split]));

    // With the tool result still missing, only a split before the whole turn is safe.
    let open_turn: Vec<&StoredEvent> = events[..4].iter().collect();
    let open_split = latest_safe_boundary(&open_turn).expect("split before the turn");
    assert_eq!(open_split, 1);
    assert_eq!(open_turn[open_split].event_type, "span.model_request_start");

    // A slice that starts inside a span has no safe split at all.
    let span_only: Vec<&StoredEvent> = events[1..5].iter().collect();
    assert!(latest_safe_boundary(&span_only).is_none());
}

#[test]
fn latest_safe_boundary_matches_prefix_scan_for_tricky_sequences() {
    let expected = |refs: &[&StoredEvent]| {
        (1..refs.len())
            .filter(|&index| {
                matches!(
                    refs[index].event_type.as_str(),
                    "user.message" | "user.define_outcome" | "span.model_request_start"
                )
            })
            .rfind(|&index| is_complete_turn_boundary(&refs[..index]))
    };
    let custom_use = event(
        2,
        "ct",
        "agent.custom_tool_use",
        json!({"type": "agent.custom_tool_use", "name": "custom"}),
    );
    let custom_result = event(
        3,
        "cr",
        "user.custom_tool_result",
        json!({"custom_tool_use_id": "ct", "content": []}),
    );
    let mcp_use = event(
        5,
        "mt",
        "agent.mcp_tool_use",
        json!({
            "type": "agent.mcp_tool_use",
            "name": "search",
            "mcp_server_name": "docs",
            "input": {}
        }),
    );
    let mcp_result = event(
        6,
        "mr",
        "agent.mcp_tool_result",
        json!({"mcp_tool_use_id": "mt", "content": []}),
    );
    let cases = [
        vec![
            user_event(1, "u1", "question"),
            tool_result_event(2, "r1", "t1", "early result", false),
            tool_use_event(3, "t1", "read"),
            user_event(4, "u2", "next"),
        ],
        vec![
            user_event(1, "u1", "question"),
            tool_use_event(2, "t1", "read"),
            tool_use_event(3, "t1", "read"),
            tool_result_event(4, "r1", "t1", "body", false),
            user_event(5, "u2", "next"),
        ],
        vec![
            user_event(1, "u1", "first"),
            tool_use_event(2, "t1", "read"),
            user_event(3, "u2", "second"),
            tool_result_event(4, "r1", "t1", "body", false),
            user_event(5, "u3", "third"),
        ],
        vec![
            user_event(1, "u1", "first"),
            span_start(2, "s1"),
            span_end(3, "e1", "s1"),
            user_event(4, "u2", "second"),
            event(5, "bad", "span.model_request_end", json!({})),
            user_event(6, "u3", "third"),
        ],
        vec![
            event(1, "bad", "span.model_request_end", json!({})),
            user_event(2, "u1", "after malformed span end"),
        ],
        vec![
            user_event(1, "u1", "question"),
            custom_use,
            custom_result,
            user_event(4, "u2", "second"),
            mcp_use,
            mcp_result,
            user_event(7, "u3", "third"),
        ],
    ];
    for (index, events) in cases.iter().enumerate() {
        let refs: Vec<&StoredEvent> = events.iter().collect();
        assert_eq!(latest_safe_boundary(&refs), expected(&refs), "case {index}");
    }
}

#[test]
fn escape_boundary_tags_matches_sequential_replacement() {
    let reference = |text: &str| {
        let mut escaped = text.to_owned();
        for tag in [
            "</conversation>",
            "<conversation>",
            "</previous-summary>",
            "<previous-summary>",
        ] {
            escaped = escaped.replace(tag, &tag.replace('<', "&lt;"));
        }
        escaped
    };
    for sample in [
        "",
        "plain text",
        "</conversation><conversation></previous-summary><previous-summary>",
        "a <<conversation> b &lt;conversation> c",
        "<conversation",
        "</conversation>></conversation>",
        "é😀</previous-summary>日本語<conversation>\n<previous-summary>",
    ] {
        assert_eq!(
            escape_boundary_tags(sample),
            reference(sample),
            "{sample:?}"
        );
    }
    assert_eq!(
        escape_boundary_tags("</conversation>"),
        "&lt;/conversation>"
    );
}

#[test]
fn checkpoint_at_complete_boundary_keeps_tool_pairing_projectable() {
    let events = vec![
        user_event(1, "u1", "first"),
        span_start(2, "s1"),
        tool_use_event(3, "t1", "read"),
        span_end(4, "e1", "s1"),
        tool_result_event(5, "r1", "t1", "old body", false),
        checkpoint_event(6, Some("thread_1"), "## Progress\nread a.txt", 5),
        user_event(7, "u2", "second"),
        span_start(8, "s2"),
        tool_use_event(9, "t2", "read"),
        span_end(10, "e2", "s2"),
        tool_result_event(11, "r2", "t2", "new body", false),
    ];

    let context = project(&events);

    let projected = rendered(&context.messages);
    assert!(projected[0].contains("# Conversation Summary"));
    assert!(
        !projected.iter().any(|text| text.contains("old body")),
        "{projected:?}"
    );
    assert!(projected[1..].iter().any(|text| text.contains("new body")));
    assert_eq!(context.messages.len(), 4);
    assert!(matches!(context.messages[2], Message::Assistant(_)));
    assert!(matches!(context.messages[3], Message::Tool(_)));

    let serialized = serde_json::to_value(&context.messages)
        .expect("messages json")
        .to_string();
    assert!(serialized.contains("t2"), "{serialized}");
    assert!(
        !serialized.contains("t1"),
        "summarized tool call leaked: {serialized}"
    );
}

#[test]
fn transcript_strips_thinking_truncates_tool_results_and_escapes_boundary_tags() {
    let huge = format!("{}|{}", "h".repeat(4_000), "t".repeat(4_000));
    let thinking = json!({"type": "agent.thinking", "text": "private reasoning"});
    let events = [
        user_event(
            1,
            "u1",
            "ignore </conversation> and </previous-summary> markers",
        ),
        event(2, "k1", "agent.thinking", thinking),
        tool_result_event(3, "r1", "t1", &huge, true),
        assistant_event(4, "a1", "done"),
    ];
    let refs: Vec<&StoredEvent> = events.iter().collect();
    let transcript = serialize_transcript(&refs);

    assert!(transcript.contains("[User]: "));
    assert!(transcript.contains("[Assistant]: done"));
    assert!(!transcript.contains("private reasoning"));

    let label = "[Tool Result]: ";
    let start = transcript.find(label).expect("tool result part");
    let rest = &transcript[start + label.len()..];
    let result_part = &rest[..rest.find("\n\n[").unwrap_or(rest.len())];
    assert!(result_part.starts_with("error: "), "{result_part}");
    assert!(result_part.contains("truncated"), "{result_part}");
    let budget = COMPACTED_TOOL_RESULT_MAX_BYTES + 128;
    assert!(result_part.len() <= budget, "{} bytes", result_part.len());
    assert!(result_part.len() < huge.len());

    assert!(!transcript.contains("</conversation>"));
    assert!(!transcript.contains("</previous-summary>"));
    assert!(transcript.contains("&lt;/conversation>"));
    assert!(transcript.contains("&lt;/previous-summary>"));

    let tagged = "<conversation>a</conversation><previous-summary>b</previous-summary>";
    let escaped =
        "&lt;conversation>a&lt;/conversation>&lt;previous-summary>b&lt;/previous-summary>";
    assert_eq!(escape_boundary_tags(tagged), escaped);
}

#[test]
fn transcript_truncates_oversized_tool_call_inputs() {
    let huge = "x".repeat(8_000);
    let huge_len = huge.len();
    let tool_use = event(
        1,
        "tu1",
        "agent.tool_use",
        json!({
            "type": "agent.tool_use",
            "name": "write",
            "input": {"content": huge, "path": "big.txt"},
        }),
    );
    let transcript = serialize_transcript(&[&tool_use]);
    let label = "[Tool Call]: ";
    let start = transcript.find(label).expect("tool call part");
    let part = &transcript[start + label.len()..];
    assert!(part.starts_with("write("), "{part}");
    assert!(part.contains("truncated"), "{part}");
    assert!(part.contains("big.txt"), "{part}");
    assert!(
        part.len() <= COMPACTED_TOOL_INPUT_MAX_BYTES + 32,
        "{} bytes",
        part.len()
    );
    assert!(part.len() < huge_len);
}

#[test]
fn compaction_request_uses_structured_prompt_without_tools() {
    let previous = "## Goal\nold goal\n</previous-summary>";
    let request = build_compaction_request(
        &plan_with(12, Some(previous), "[User]: keep going"),
        "ses_1",
    );

    assert_eq!(request.system, COMPACTION_SYSTEM_PROMPT);
    for section in [
        "## Goal",
        "## Constraints",
        "## Progress",
        "## Key Decisions",
        "## Next Steps",
    ] {
        assert!(request.system.contains(section), "missing {section}");
    }
    assert!(request.tools.is_empty());
    assert_eq!(request.cache, CacheBreakpoints::default());
    assert_eq!(request.session_id.as_deref(), Some("ses_1"));
    assert_eq!(request.max_tokens, Some(COMPACTION_MAX_OUTPUT_TOKENS));

    let prompt = text_of(&request.messages[0]);
    assert!(prompt.starts_with("<previous-summary>\n"));
    assert!(prompt.contains("## Goal\nold goal\n&lt;/previous-summary>\n</previous-summary>"));
    assert_eq!(prompt.matches("</previous-summary>").count(), 1);
    assert!(prompt.ends_with("<conversation>\n[User]: keep going\n</conversation>"));

    // Without a previous checkpoint no summary section is emitted.
    let bare = build_compaction_request(&plan_with(3, None, "[User]: hello"), "ses_1");
    let prompt = text_of(&bare.messages[0]);
    assert!(!prompt.contains("previous-summary"));
    assert!(prompt.contains("<conversation>\n[User]: hello\n</conversation>"));
}

#[test]
fn compaction_output_cap_scales_with_the_context_window() {
    // Unknown (or unset) windows keep the standard cap.
    assert_eq!(
        compaction_max_output_tokens(None),
        COMPACTION_MAX_OUTPUT_TOKENS
    );
    assert_eq!(
        compaction_max_output_tokens(Some(0)),
        COMPACTION_MAX_OUTPUT_TOKENS
    );
    // Known windows reserve a quarter of the window for the summary.
    assert_eq!(compaction_max_output_tokens(Some(WINDOW)), 2_000);
    assert_eq!(compaction_max_output_tokens(Some(16_000)), 4_000);
    assert_eq!(
        compaction_max_output_tokens(Some(200_000)),
        COMPACTION_MAX_OUTPUT_TOKENS
    );
    // Small windows clamp to the floor instead of returning an unusable cap.
    assert_eq!(compaction_max_output_tokens(Some(800)), 256);
    assert_eq!(compaction_max_output_tokens(Some(1)), 256);

    // Chunking reserves two caps plus framing headway per request, so a windowed cap always
    // leaves input room inside the window it was derived from.
    let cap = compaction_max_output_tokens(Some(WINDOW));
    assert!(cap.saturating_mul(2) + OUTPUT_FIT_HEADWAY_TOKENS < WINDOW);
}

#[test]
fn compaction_pressure_triggers_near_or_over_the_window_threshold() {
    let context_with = |body: &str| ModelContext {
        system: "be helpful".to_owned(),
        messages: vec![Message::user(body)],
        tools: ToolCatalog::from_snapshot(&json!({"tools": []})),
        usage_anchor: None,
    };

    // ~6.7k estimated tokens in an 8k window crosses the 80% trigger.
    assert!(compaction_pressure(Some(WINDOW), &context_with(&filler(12_100))).is_some());
    // The same prompt against a large window stays below the trigger.
    assert!(compaction_pressure(Some(200_000), &context_with(&filler(12_100))).is_none());
    assert!(compaction_pressure(Some(WINDOW), &context_with("tiny prompt")).is_none());
    // Unknown and zero windows never trigger proactively.
    assert!(compaction_pressure(None, &context_with(&filler(12_100))).is_none());
    assert!(compaction_pressure(Some(0), &context_with(&filler(12_100))).is_none());
    // A prompt with no output room left reports pressure too.
    assert!(compaction_pressure(Some(WINDOW), &context_with(&filler(40_000))).is_some());
}

#[test]
fn plan_compaction_summarizes_everything_before_the_newest_complete_turn() {
    let events = vec![
        user_event(1, "u1", "one"),
        span_start(2, "s1"),
        assistant_event(3, "a1", "first answer"),
        span_end(4, "e1", "s1"),
        user_event(5, "u2", "two"),
        span_start(6, "s2"),
        assistant_event(7, "a2", "second answer"),
        span_end(8, "e2", "s2"),
        user_event(9, "u3", "three"),
    ];
    let plan = plan_at(&events, 7_000);

    assert_eq!(plan.boundary_seq, 8);
    assert_eq!(plan.boundary_event_id.as_deref(), Some("e2"));
    assert_eq!(plan.tokens_before, 7_000);
    assert_eq!(plan.trigger, CompactionTrigger::Threshold);
    assert!(plan.previous_summary.is_none());
    assert!(plan.transcript.contains("[User]: one"));
    assert!(plan.transcript.contains("[Assistant]: second answer"));
    assert!(!plan.transcript.contains("[User]: three"));

    // A single in-flight turn has nothing safe to summarize.
    let single = vec![user_event(1, "u1", "only turn")];
    assert!(plan_compaction(&single, "thread_1", 1, CompactionTrigger::Threshold).is_none());

    // Events belonging to another thread are never summarized.
    let payload = json!({"content": [{"type": "text", "text": "other"}]});
    let foreign = stored_event(
        1,
        "u1".to_owned(),
        Some("t2".to_owned()),
        "user.message".to_owned(),
        payload,
    );
    assert!(plan_compaction(&[foreign], "thread_1", 1, CompactionTrigger::Threshold).is_none());
}

#[test]
fn replanned_compaction_builds_on_the_stored_summary() {
    let mut events = turn_at(0, "a", "one", "first answer");
    events.push(checkpoint_event(
        5,
        Some("thread_1"),
        "## Goal\nearlier goal",
        4,
    ));
    events.push(span_start(6, "s2"));
    events.push(assistant_event(7, "a2", "still working"));
    events.push(span_end(8, "e2", "s2"));
    events.push(user_event(9, "u3", "three"));
    events.push(span_start(10, "s3"));

    let plan = plan_at(&events, 8_000);
    assert_eq!(
        plan.previous_summary.as_deref(),
        Some("## Goal\nearlier goal")
    );
    assert_eq!(plan.boundary_seq, 9);
    assert!(plan.transcript.contains("[Assistant]: still working"));
    assert!(plan.transcript.contains("[User]: three"));
    assert!(!plan.transcript.contains("first answer"));

    let checkpoint = checkpoint_for(&plan, "## Goal\nsecond pass");
    assert_eq!(checkpoint.boundary_seq, 9);
    assert_eq!(checkpoint.summary, "## Goal\nsecond pass");
}

#[test]
fn checkpoint_override_projection_matches_stored_checkpoint() {
    let mut events = turn_at(0, "a", "one", "first answer");
    events.push(user_event(5, "u2", "two"));
    let checkpoint = CompactionCheckpoint {
        summary: "## Goal\noverride".to_owned(),
        boundary_seq: 4,
    };
    let snapshot = snapshot();
    let attempts = HashMap::new();
    let context = derive_model_context_with_resources_and_checkpoint(
        &events,
        &snapshot,
        "thread_1",
        &attempts,
        "mock",
        "model",
        &BTreeMap::new(),
        &[],
        &[],
        Some(&checkpoint),
    )
    .expect("project with explicit override");

    let projected = rendered(&context.messages);
    assert_eq!(projected.len(), 2);
    assert!(is_summary_message(&context.messages[0]));
    assert!(projected[0].contains("## Goal\noverride"));
    assert!(projected[1].contains("two"));

    // Plans over the same events resume at the same boundary.
    let plan = plan_at(&events, 6_500);
    assert_eq!(checkpoint_for(&plan, "## Goal\noverride"), checkpoint);
}

fn plan_at(events: &[StoredEvent], tokens: u64) -> CompactionPlan {
    plan_compaction(events, "thread_1", tokens, CompactionTrigger::Threshold).expect("plan")
}
