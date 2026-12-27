// SPDX-License-Identifier: Apache-2.0

//! UTF-8-safe bounded truncation on the projection path.

use std::collections::HashMap;

use serde_json::json;

use super::event;
use crate::model::{AssistantContentPart, Message, ToolResultValue};
use crate::truncation::{
    MAX_PROJECTED_TOOL_RESULT_BYTES, MAX_TOOL_ERROR_TEXT_BYTES, tool_input_error_message,
    truncate_middle, truncate_tool_error_text, truncate_tool_result, utf8_prefix, utf8_suffix,
};

#[test]
fn malformed_tool_argument_error_names_tool_and_parse_summary() {
    let message = tool_input_error_message("bash", "{not json");
    assert!(
        message.starts_with("Invalid tool arguments for tool \"bash\":"),
        "{message}"
    );
    assert!(message.contains("input is not valid JSON"), "{message}");
    assert!(message.contains("line 1 column"), "{message}");
    assert!(message.len() <= MAX_TOOL_ERROR_TEXT_BYTES);
    assert!(std::str::from_utf8(message.as_bytes()).is_ok());
}

#[test]
fn oversized_malformed_raw_arguments_stay_bounded_without_echoing_raw() {
    let secret = "SECRET-RAW-ARGUMENT-MARKER";
    let raw = format!("{{\"{secret}\":\"{}\"", "x".repeat(64 * 1024));
    let first = tool_input_error_message("bash", &raw);
    let second = tool_input_error_message("bash", &raw);
    assert_eq!(first, second, "error diagnostics must be deterministic");
    assert!(first.contains("Invalid tool arguments"), "{first}");
    assert!(first.contains("bash"), "{first}");
    assert!(first.contains("line 1 column"), "{first}");
    assert!(!first.contains(secret), "{first}");
    assert!(!first.contains(&"x".repeat(64)), "{first}");
    assert!(first.len() <= MAX_TOOL_ERROR_TEXT_BYTES);
    assert!(std::str::from_utf8(first.as_bytes()).is_ok());

    let draft =
        crate::events::agent_tool_result("toolu_1", &first, true, "2026-01-02T03:04:05.678Z");
    assert_eq!(draft.payload["is_error"], true);
    let payload = serde_json::to_string(&draft.payload).expect("payload json");
    assert!(
        payload.len() <= 4 * 1024,
        "error event payload must stay bounded, got {} bytes",
        payload.len()
    );
    assert!(!payload.contains(secret), "{payload}");
}

#[test]
fn oversized_tool_name_keeps_parse_summary_inside_error_budget() {
    let name = format!("{}{}", "工具😀".repeat(200), "TAIL-SECRET");
    let message = tool_input_error_message(&name, "{");
    assert!(message.contains("Invalid tool arguments"), "{message}");
    assert!(message.contains("input is not valid JSON"), "{message}");
    assert!(message.contains("line 1 column"), "{message}");
    assert!(!message.contains("TAIL-SECRET"), "{message}");
    assert!(message.len() <= MAX_TOOL_ERROR_TEXT_BYTES);
    assert!(std::str::from_utf8(message.as_bytes()).is_ok());
}

#[test]
fn tool_error_text_truncation_is_deterministic_middle_marker_and_utf8_safe() {
    let mut text = String::from("HEAD-工具-");
    text.push_str(&"😀".repeat(2_000));
    text.push_str("-TAIL-工具");
    let bounded = truncate_tool_error_text(&text);
    assert_eq!(bounded, truncate_tool_error_text(&text));
    assert!(bounded.len() <= MAX_TOOL_ERROR_TEXT_BYTES);
    assert!(bounded.starts_with("HEAD-工具-"), "{bounded}");
    assert!(bounded.ends_with("-TAIL-工具"), "{bounded}");
    assert!(bounded.contains("[... truncated "), "{bounded}");
    assert!(
        bounded.contains(&format!("of {} bytes", text.len())),
        "{bounded}"
    );
    assert!(std::str::from_utf8(bounded.as_bytes()).is_ok());
}

#[test]
fn utf8_boundaries_never_split_multibyte_chars() {
    let text = "中文日本語a😀tail漢字";
    for max_bytes in 0..=text.len() {
        let prefix = utf8_prefix(text, max_bytes);
        assert!(text.starts_with(prefix));
        assert!(prefix.len() <= max_bytes);
        let suffix = utf8_suffix(text, max_bytes);
        assert!(text.ends_with(suffix));
        assert!(suffix.len() <= max_bytes);
    }
    assert_eq!(utf8_prefix("abc", 10), "abc");
    assert_eq!(utf8_suffix("abc", 10), "abc");
    assert_eq!(utf8_prefix("😀😀", 3), "");
    assert_eq!(utf8_prefix("😀a", 4), "😀");
    assert_eq!(utf8_suffix("a😀", 4), "😀");
    assert_eq!(utf8_suffix("😀😀", 1), "");
}

#[test]
fn truncate_middle_preserves_head_and_tail_and_stays_within_budget() {
    assert_eq!(truncate_middle("short text", 1024), "short text");
    assert_eq!(truncate_middle("", 0), "");

    let mut text = String::from("HEAD-MARKER-");
    text.push_str(&"漢字".repeat(5_000));
    text.push_str("-TAIL-MARKER");
    for max_bytes in [256usize, 1_024, 4_096] {
        let clipped = truncate_middle(&text, max_bytes);
        assert!(clipped.len() <= max_bytes, "{max_bytes}: {}", clipped.len());
        assert!(clipped.contains("[... truncated "), "{clipped}");
        assert!(clipped.contains(&format!("of {} bytes", text.len())));
        assert!(clipped.starts_with("HEAD-MARKER-"), "{clipped}");
        assert!(clipped.ends_with("-TAIL-MARKER"), "{clipped}");
        // Head and tail are char-boundary safe by construction (`String`).
        assert!(std::str::from_utf8(clipped.as_bytes()).is_ok());
    }
}

#[test]
fn tool_results_within_limit_stay_byte_identical() {
    let small = "a".repeat(MAX_PROJECTED_TOOL_RESULT_BYTES - 1);
    assert_eq!(truncate_tool_result(&small), small);
    let exact = "b".repeat(MAX_PROJECTED_TOOL_RESULT_BYTES);
    assert_eq!(truncate_tool_result(&exact), exact);
}

fn huge_tool_text() -> String {
    "x".repeat(MAX_PROJECTED_TOOL_RESULT_BYTES + 4_096)
}

#[test]
fn projection_truncates_oversized_tool_results_without_mutating_events() {
    let original = huge_tool_text();
    let events = vec![
        event(
            1,
            "u1",
            "user.message",
            json!({"type": "user.message", "content": [{"type": "text", "text": "go"}]}),
        ),
        event(
            2,
            "s1",
            "span.model_request_start",
            json!({"type": "span.model_request_start"}),
        ),
        event(
            3,
            "t1",
            "agent.tool_use",
            json!({"type": "agent.tool_use", "name": "bash", "input": {"command": "run"}}),
        ),
        event(
            4,
            "e1",
            "span.model_request_end",
            json!({"type": "span.model_request_end", "model_request_start_id": "s1", "is_error": false}),
        ),
        event(
            5,
            "r1",
            "agent.tool_result",
            json!({"type": "agent.tool_result", "tool_use_id": "t1", "content": [{"type": "text", "text": original}], "is_error": false}),
        ),
    ];
    let context = super::context_helpers::derive_model_context(
        &events,
        &json!({"system": "", "tools": [{"type": "agent_toolset_20260401"}]}),
        "thread",
        &HashMap::new(),
        "mock",
        "model",
    )
    .expect("context");
    let Message::Assistant(assistant) = &context.messages[1] else {
        panic!("expected assistant message");
    };
    assert!(matches!(
        &assistant.content[0],
        AssistantContentPart::ToolCall(call) if call.id == "t1"
    ));
    let Message::Tool(tool) = &context.messages[2] else {
        panic!("expected tool message");
    };
    assert_eq!(
        tool.content[0].id, "t1",
        "tool_use/tool_result pairing preserved"
    );
    let ToolResultValue::Text { text } = &tool.content[0].value else {
        panic!("expected text result");
    };
    assert!(text.len() < original.len());
    assert!(text.len() <= MAX_PROJECTED_TOOL_RESULT_BYTES);
    assert!(text.contains("[... truncated "));
    assert!(text.contains(&format!("of {} bytes", original.len())));
    assert_eq!(
        events[4].data["content"][0]["text"]
            .as_str()
            .expect("stored text")
            .len(),
        original.len(),
        "canonical events must never be rewritten"
    );
}

#[test]
fn projection_truncates_oversized_mcp_results() {
    let original = huge_tool_text();
    let events = vec![
        event(
            1,
            "s1",
            "span.model_request_start",
            json!({"type": "span.model_request_start"}),
        ),
        event(
            2,
            "t1",
            "agent.mcp_tool_use",
            json!({"type": "agent.mcp_tool_use", "name": "fetch", "mcp_server_name": "docs", "input": {}}),
        ),
        event(
            3,
            "e1",
            "span.model_request_end",
            json!({"type": "span.model_request_end", "model_request_start_id": "s1", "is_error": false}),
        ),
        event(
            4,
            "r1",
            "agent.mcp_tool_result",
            json!({"type": "agent.mcp_tool_result", "mcp_tool_use_id": "t1", "content": [{"type": "text", "text": original}], "is_error": false}),
        ),
    ];
    let mut discovered = std::collections::BTreeMap::new();
    discovered.insert(
        "docs".to_owned(),
        vec![crate::mcp_types::McpDiscoveredTool {
            name: "fetch".to_owned(),
            description: "fetch".to_owned(),
            input_schema: json!({"type": "object"}),
        }],
    );
    let context = super::context_helpers::derive_model_context_with_mcp(
        &events,
        &json!({"system": "", "tools": [{"type": "mcp_toolset", "mcp_server_name": "docs"}]}),
        "thread",
        &HashMap::new(),
        "mock",
        "model",
        &discovered,
    )
    .expect("context");
    let Message::Tool(tool) = &context.messages[1] else {
        panic!("expected tool message, got {:?}", context.messages);
    };
    let ToolResultValue::Text { text } = &tool.content[0].value else {
        panic!("expected text result");
    };
    assert!(text.len() <= MAX_PROJECTED_TOOL_RESULT_BYTES);
    assert!(text.contains("[... truncated "));
}
