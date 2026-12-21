// SPDX-License-Identifier: Apache-2.0

//! Prompt-cache breakpoint selection and projection determinism.

use std::collections::{BTreeMap, HashMap};

use serde_json::json;

use super::event;
use crate::cache::{
    MAX_PROMPT_CACHE_BREAKPOINTS, request_cache_breakpoints,
    request_cache_breakpoints_with_stable_base, stable_message_breakpoint,
};
use crate::context::{MemoryStoreResource, derive_model_context_with_resources};
use crate::model::{
    AssistantContentPart, AssistantMessage, Message, TextPart, ToolMessage, ToolResultPart,
    ToolResultValue, UserMessage,
};
use crate::provider::CacheBreakpoints;

fn assistant(text: &str) -> Message {
    Message::Assistant(AssistantMessage::new(vec![AssistantContentPart::Text(
        TextPart::new(text),
    )]))
}

fn memory_store(name: &str, mount_path: &str) -> MemoryStoreResource {
    MemoryStoreResource {
        name: name.to_owned(),
        description: Some(format!("{name} description")),
        mount_path: mount_path.to_owned(),
        access: "read_write".to_owned(),
        instructions: Some(format!("use {name}")),
    }
}

fn determinism_snapshot() -> serde_json::Value {
    json!({
        "system": "static agent system",
        "tools": [
            {"type": "custom", "name": "zeta", "description": "z", "input_schema": {"type": "object"}},
            {"type": "custom", "name": "alpha", "description": "a", "input_schema": {"type": "object"}},
            {"type": "custom", "name": "mid", "description": "m", "input_schema": {"type": "object"}},
            {"type": "agent_toolset_20260401"}
        ]
    })
}

#[test]
fn context_projection_is_deterministic_across_derives() {
    let events = vec![event(
        1,
        "u1",
        "user.message",
        json!({"type": "user.message", "content": [{"type": "text", "text": "hi"}]}),
    )];
    let snapshot = determinism_snapshot();
    // Deliberately supplied in reversed mount order; projection must canonicalize.
    let stores = vec![
        memory_store("zstore", "/mnt/zeta"),
        memory_store("alpha", "/mnt/alpha"),
    ];
    let first = derive_model_context_with_resources(
        &events,
        &snapshot,
        "thread",
        &HashMap::new(),
        "mock",
        "model",
        &BTreeMap::new(),
        &stores,
    )
    .expect("context");
    for _ in 0..9 {
        let next = derive_model_context_with_resources(
            &events,
            &snapshot,
            "thread",
            &HashMap::new(),
            "mock",
            "model",
            &BTreeMap::new(),
            &stores,
        )
        .expect("context");
        assert_eq!(next.system, first.system, "system bytes must be stable");
        assert_eq!(
            next.tools
                .tools
                .iter()
                .map(|tool| tool.name())
                .collect::<Vec<_>>(),
            first
                .tools
                .tools
                .iter()
                .map(|tool| tool.name())
                .collect::<Vec<_>>(),
            "tool order must be stable"
        );
    }
    let names: Vec<&str> = first.tools.tools.iter().map(|tool| tool.name()).collect();
    let mut sorted = names.clone();
    sorted.sort_unstable();
    assert_eq!(names, sorted, "tools must be name-sorted");
    assert!(first.system.starts_with("static agent system"));
    assert!(first.system.contains("# Memory Stores"));
    let alpha_at = first.system.find("alpha").expect("alpha store");
    let zeta_at = first.system.find("zstore").expect("zstore store");
    let header_at = first.system.find("# Memory Stores").expect("memory header");
    assert!(
        header_at < alpha_at,
        "static agent system renders before the memory section"
    );
    assert!(
        alpha_at < zeta_at,
        "memory stores sort by (name, mount_path): {system}",
        system = first.system
    );
}

#[test]
fn breakpoints_skip_empty_sections_and_pick_last_stable_boundary() {
    let user = Message::user("hi");
    let empty_user = Message::User(UserMessage { content: vec![] });

    let points = request_cache_breakpoints("", &[], std::slice::from_ref(&user));
    assert_eq!(
        points,
        CacheBreakpoints {
            system: false,
            tools: false,
            stable_tool_index: None,
            message_index: Some(0),
        }
    );

    let tools = crate::policy::ToolCatalog::from_snapshot(&json!({
        "tools": [{"type": "custom", "name": "bash", "description": "run", "input_schema": {}}]
    }));
    let points = request_cache_breakpoints("sys", &tools.tools, &[user.clone(), assistant("sys")]);
    assert_eq!(
        points,
        CacheBreakpoints {
            system: true,
            tools: true,
            stable_tool_index: None,
            message_index: Some(0),
        }
    );

    // Exact block semantics: markers land on the newest complete user/tool boundary.
    assert_eq!(
        stable_message_breakpoint(&[Message::user("a"), assistant("thinking")]),
        Some(0)
    );
    let tool_message = Message::Tool(ToolMessage {
        content: vec![ToolResultPart::new(
            "call_1",
            "bash",
            ToolResultValue::text("ok"),
        )],
    });
    assert_eq!(
        stable_message_breakpoint(&[
            Message::user("a"),
            assistant("answer"),
            tool_message,
            Message::user("steer"),
        ]),
        Some(3)
    );
    assert_eq!(
        stable_message_breakpoint(&[empty_user, assistant("only assistant")]),
        None
    );

    let total = usize::from(points.system)
        + usize::from(points.tools)
        + usize::from(points.message_index.is_some());
    assert!(total <= 3);
    assert!(total <= MAX_PROMPT_CACHE_BREAKPOINTS);
}

#[test]
fn breakpoints_mark_stable_base_and_final_tool_only_when_deferred_segment_active() {
    let tools = crate::policy::ToolCatalog::from_snapshot(&json!({
        "tools": [
            {"type": "custom", "name": "alpha", "description": "a", "input_schema": {}},
            {"type": "custom", "name": "beta", "description": "b", "input_schema": {}}
        ]
    }));
    let user = Message::user("hi");

    // Contiguous eager catalog: only the final tool is marked.
    let contiguous = request_cache_breakpoints_with_stable_base(
        "sys",
        &tools.tools,
        std::slice::from_ref(&user),
        2,
    );
    assert_eq!(
        contiguous,
        CacheBreakpoints {
            system: true,
            tools: true,
            stable_tool_index: None,
            message_index: Some(0),
        }
    );

    // Active deferred segment after a non-empty stable base: stable base + final tool.
    let split = request_cache_breakpoints_with_stable_base(
        "sys",
        &tools.tools,
        std::slice::from_ref(&user),
        1,
    );
    assert_eq!(split.stable_tool_index, Some(0));
    assert!(split.tools);
    let total = usize::from(split.system)
        + usize::from(split.tools)
        + usize::from(split.stable_tool_index.is_some())
        + usize::from(split.message_index.is_some());
    assert_eq!(total, 4);
    assert!(total <= MAX_PROMPT_CACHE_BREAKPOINTS);

    // Empty stable base and out-of-range counts degrade safely to one tool marker.
    for count in [0, tools.tools.len() + 5] {
        let points = request_cache_breakpoints_with_stable_base("", &tools.tools, &[], count);
        assert_eq!(points.stable_tool_index, None);
        assert!(points.tools);
        assert!(!points.system);
        assert_eq!(points.message_index, None);
    }
    let empty_tools = request_cache_breakpoints_with_stable_base("", &[], &[], 0);
    assert_eq!(empty_tools, CacheBreakpoints::default());
}

#[test]
fn context_projection_is_append_only() {
    let base = vec![
        event(
            1,
            "u1",
            "user.message",
            json!({"type": "user.message", "content": [{"type": "text", "text": "first"}]}),
        ),
        event(
            2,
            "s1",
            "span.model_request_start",
            json!({"type": "span.model_request_start"}),
        ),
        event(
            3,
            "m1",
            "agent.message",
            json!({"type": "agent.message", "content": [{"type": "text", "text": "answer"}]}),
        ),
        event(
            4,
            "e1",
            "span.model_request_end",
            json!({"type": "span.model_request_end", "model_request_start_id": "s1", "is_error": false}),
        ),
    ];
    let snapshot = json!({"system": "sys", "tools": []});
    let base_context = crate::context::derive_model_context(
        &base,
        &snapshot,
        "thread",
        &HashMap::new(),
        "mock",
        "model",
    )
    .expect("base context");
    let mut extended = base.clone();
    extended.push(event(
        5,
        "u2",
        "user.message",
        json!({"type": "user.message", "content": [{"type": "text", "text": "steer"}]}),
    ));
    let extended_context = crate::context::derive_model_context(
        &extended,
        &snapshot,
        "thread",
        &HashMap::new(),
        "mock",
        "model",
    )
    .expect("extended context");
    assert!(extended_context.messages.len() > base_context.messages.len());
    assert_eq!(
        &extended_context.messages[..base_context.messages.len()],
        &base_context.messages[..],
        "appending events only appends trailing messages"
    );
    assert_eq!(
        stable_message_breakpoint(&extended_context.messages),
        Some(extended_context.messages.len() - 1)
    );
}
