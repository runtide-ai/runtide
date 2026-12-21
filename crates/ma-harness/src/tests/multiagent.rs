// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap};

use serde_json::{Value, json};

use crate::StoredEvent;
use crate::context::derive_model_context;
use crate::driver::HarnessCapabilities;
use crate::events::{
    DELEGATION_TRUNCATION_MARKER, MAX_DELEGATION_TEXT_BYTES, stop_reason, thread_created,
    thread_message_received, thread_message_sent, thread_status_idle, thread_status_rescheduled,
    thread_status_running, thread_status_terminated, truncate_delegation_text,
};
use crate::mcp_types::McpDiscoveredTool;
use crate::model::{Message, UserContentPart};
use crate::policy::{
    DELEGATE_TO_AGENT_TOOL, EvaluatedPermission, ToolCatalog, is_coordinator_snapshot,
    resolved_roster_members,
};

fn coordinator_snapshot() -> Value {
    json!({
        "type": "agent",
        "id": "agt_coord",
        "version": 1,
        "name": "Coordinator",
        "model": {"id": "claude-sonnet-4-6"},
        "system": "Coordinate tasks.",
        "tools": [],
        "multiagent": {
            "type": "coordinator",
            "agents": [
                {
                    "type": "agent",
                    "id": "agt_research",
                    "version": 2,
                    "name": "Researcher",
                    "description": "Searches docs",
                    "model": {"id": "claude-sonnet-4-6"},
                    "system": "Research carefully.",
                    "tools": [{"type": "agent_toolset_20260401"}]
                }
            ]
        }
    })
}

#[test]
fn thread_event_builders_emit_strict_official_wire_shapes() {
    let created = thread_created("thr_child", "Researcher", "2026-01-01T00:00:00.000Z");
    let obj = created.payload.as_object().expect("object");
    assert_eq!(obj.len(), 5);
    assert_eq!(obj["type"], "session.thread_created");
    assert_eq!(obj["session_thread_id"], "thr_child");
    assert_eq!(obj["agent_name"], "Researcher");
    assert!(!obj.contains_key("parent_thread_id"));
    assert!(!obj.contains_key("content"));

    let running = thread_status_running("thr_child", "Researcher", "2026-01-01T00:00:00.000Z");
    assert_eq!(running.payload["type"], "session.thread_status_running");
    assert_eq!(running.payload.as_object().expect("obj").len(), 5);

    let idle = thread_status_idle(
        "thr_child",
        "Researcher",
        stop_reason("end_turn"),
        "2026-01-01T00:00:00.000Z",
    );
    assert_eq!(idle.payload["stop_reason"]["type"], "end_turn");
    assert_eq!(idle.payload.as_object().expect("obj").len(), 6);

    let rescheduled =
        thread_status_rescheduled("thr_child", "Researcher", "2026-01-01T00:00:00.000Z");
    assert_eq!(
        rescheduled.payload["type"],
        "session.thread_status_rescheduled"
    );

    let terminated =
        thread_status_terminated("thr_child", "Researcher", "2026-01-01T00:00:00.000Z");
    assert_eq!(
        terminated.payload["type"],
        "session.thread_status_terminated"
    );

    let sent_to_child = thread_message_sent(
        "thr_child",
        Some("Researcher"),
        "investigate",
        "2026-01-01T00:00:00.000Z",
    );
    assert_eq!(sent_to_child.payload["to_agent_name"], "Researcher");

    let sent_to_primary =
        thread_message_sent("thr_primary", None, "done", "2026-01-01T00:00:00.000Z");
    assert!(sent_to_primary.payload.get("to_agent_name").is_none());

    let recv_from_primary = thread_message_received(
        "thr_primary",
        None,
        "investigate",
        "2026-01-01T00:00:00.000Z",
    );
    assert!(recv_from_primary.payload.get("from_agent_name").is_none());

    let recv_from_child = thread_message_received(
        "thr_child",
        Some("Researcher"),
        "done",
        "2026-01-01T00:00:00.000Z",
    );
    assert_eq!(recv_from_child.payload["from_agent_name"], "Researcher");
}

#[test]
fn delegation_tool_catalog_exposes_only_for_resolved_coordinators_and_rejects_collisions() {
    let snapshot = coordinator_snapshot();
    let catalog = ToolCatalog::from_snapshot(&snapshot);
    assert_eq!(
        catalog.permission(DELEGATE_TO_AGENT_TOOL),
        EvaluatedPermission::Allow
    );
    assert!(!catalog.has_builtin_tools());
    assert!(
        catalog
            .tools
            .iter()
            .any(|tool| tool.name() == DELEGATE_TO_AGENT_TOOL)
    );

    // Capabilities with subagents=false strip delegate_to_agent.
    let mut restricted = HarnessCapabilities::native_v1();
    restricted.subagents = false;
    let filtered = restricted
        .authoritative_tool_catalog(&snapshot, &BTreeMap::new())
        .expect("filtered catalog");
    assert_eq!(
        filtered.permission(DELEGATE_TO_AGENT_TOOL),
        EvaluatedPermission::Deny
    );

    // Child snapshot (no multiagent) does not expose delegate_to_agent.
    let child = &snapshot["multiagent"]["agents"][0];
    let child_catalog = ToolCatalog::from_snapshot(child);
    assert_eq!(
        child_catalog.permission(DELEGATE_TO_AGENT_TOOL),
        EvaluatedPermission::Deny
    );

    // Custom tool named delegate_to_agent fails closed.
    let conflicting_custom = json!({
        "tools": [{"type": "custom", "name": "delegate_to_agent", "description": "bad", "input_schema": {"type": "object"}}]
    });
    assert!(ToolCatalog::from_snapshot_with_mcp(&conflicting_custom, &BTreeMap::new()).is_err());

    // MCP tool composing to delegate_to_agent fails closed.
    let mut mcp = BTreeMap::new();
    mcp.insert(
        "delegate".to_owned(),
        vec![McpDiscoveredTool {
            name: "to_agent".to_owned(),
            description: "collide".to_owned(),
            input_schema: json!({"type": "object"}),
        }],
    );
    assert!(ToolCatalog::from_snapshot_with_mcp(&json!({"tools": []}), &mcp).is_err());
}

#[test]
fn roster_resolution_and_session_validation_share_member_shape_rules() {
    let caps = HarnessCapabilities::native_v1();
    let valid = coordinator_snapshot();
    assert_eq!(resolved_roster_members(&valid).len(), 1);
    assert!(is_coordinator_snapshot(&valid));
    assert!(caps.validate_session_execution(&valid).is_ok());

    let mut bad_type = valid.clone();
    bad_type["multiagent"]["agents"][0]["type"] = json!("self");
    let mut bad_version = valid.clone();
    bad_version["multiagent"]["agents"][0]["version"] = json!(0);
    let mut missing_version = valid.clone();
    missing_version["multiagent"]["agents"][0]
        .as_object_mut()
        .expect("member object")
        .remove("version");
    let mut nested_roster = valid.clone();
    nested_roster["multiagent"]["agents"][0]["multiagent"] = json!({
        "type": "coordinator",
        "agents": [{"type": "self"}]
    });

    for (name, snapshot) in [
        ("type", bad_type),
        ("version", bad_version),
        ("missing_version", missing_version),
        ("nested_roster", nested_roster),
    ] {
        assert!(
            resolved_roster_members(&snapshot).is_empty(),
            "{name}: invalid rosters must not resolve delegation members"
        );
        assert!(
            !is_coordinator_snapshot(&snapshot),
            "{name}: invalid rosters must not expose coordinator mode"
        );
        assert!(
            caps.validate_session_execution(&snapshot).is_err(),
            "{name}: invalid rosters must fail closed at session admission"
        );
    }
}

#[test]
fn context_projection_maps_child_received_message_and_excludes_primary_received_message() {
    let child_snapshot = coordinator_snapshot()["multiagent"]["agents"][0].clone();
    let events = vec![
        StoredEvent {
            seq: 1,
            id: "sevt_1".to_owned(),
            thread_id: Some("thr_primary".to_owned()),
            event_type: "session.thread_created".to_owned(),
            data: json!({"type": "session.thread_created", "session_thread_id": "thr_child", "agent_name": "Researcher"}),
        },
        StoredEvent {
            seq: 2,
            id: "sevt_2".to_owned(),
            thread_id: Some("thr_child".to_owned()),
            event_type: "agent.thread_message_received".to_owned(),
            data: json!({
                "type": "agent.thread_message_received",
                "from_session_thread_id": "thr_primary",
                "content": [{"type": "text", "text": "find the answer"}]
            }),
        },
        StoredEvent {
            seq: 3,
            id: "sevt_3".to_owned(),
            thread_id: Some("thr_child".to_owned()),
            event_type: "session.thread_status_running".to_owned(),
            data: json!({"type": "session.thread_status_running", "session_thread_id": "thr_child", "agent_name": "Researcher"}),
        },
        StoredEvent {
            seq: 4,
            id: "sevt_4".to_owned(),
            thread_id: Some("thr_primary".to_owned()),
            event_type: "agent.thread_message_received".to_owned(),
            data: json!({
                "type": "agent.thread_message_received",
                "from_session_thread_id": "thr_child",
                "from_agent_name": "Researcher",
                "content": [{"type": "text", "text": "the answer is 42"}]
            }),
        },
    ];

    let child_ctx = derive_model_context(
        &events,
        &child_snapshot,
        "thr_child",
        &HashMap::new(),
        "anthropic",
        "claude-sonnet-4-6",
    )
    .expect("child context");
    assert_eq!(child_ctx.messages.len(), 1);
    match &child_ctx.messages[0] {
        Message::User(user) => match &user.content[0] {
            UserContentPart::Text(part) => assert_eq!(part.text, "find the answer"),
            other => panic!("expected text content, got {other:?}"),
        },
        other => panic!("expected user message, got {other:?}"),
    }

    let primary_ctx = derive_model_context(
        &events,
        &coordinator_snapshot(),
        "thr_primary",
        &HashMap::new(),
        "anthropic",
        "claude-sonnet-4-6",
    )
    .expect("primary context");
    assert!(primary_ctx.messages.is_empty());
}

#[test]
fn delegation_text_truncation_respects_utf8_boundaries_and_64kib_cap() {
    let short = "hello world";
    assert_eq!(truncate_delegation_text(short), short);

    let long = "中".repeat(MAX_DELEGATION_TEXT_BYTES);
    let truncated = truncate_delegation_text(&long);
    assert!(truncated.len() <= MAX_DELEGATION_TEXT_BYTES);
    assert!(truncated.ends_with(DELEGATION_TRUNCATION_MARKER));
}
