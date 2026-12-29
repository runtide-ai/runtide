// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;

use ma_harness::StoredEvent;
use ma_harness::mcp_types::McpDiscoveredTool;
use ma_harness::policy::ToolCatalog;
use ma_store::harness::HarnessToolCallRow;
use serde_json::{Value, json};
use time::OffsetDateTime;

use super::super::recovery::confirmations::{
    revalidate_builtin_catalog, revalidate_confirmed_builtin,
};
use super::super::support::snapshot_sha256;

fn call_row(family: &str, name: &str, digest: Option<String>) -> HarnessToolCallRow {
    HarnessToolCallRow {
        tool_use_id: "sevt_call".to_owned(),
        workspace_id: "ws".to_owned(),
        session_id: "sesn_1".to_owned(),
        thread_id: "sthr_1".to_owned(),
        run_id: "hrun_1".to_owned(),
        family: family.to_owned(),
        name: name.to_owned(),
        state: "pending_confirmation".to_owned(),
        work_id: None,
        claim_generation: None,
        result_event_id: None,
        mcp_snapshot_sha256: digest,
        child_thread_id: None,
        created_at: OffsetDateTime::UNIX_EPOCH,
        updated_at: OffsetDateTime::UNIX_EPOCH,
    }
}

fn builtin_call(name: &str, snapshot: &Value) -> HarnessToolCallRow {
    call_row("builtin", name, Some(snapshot_sha256(snapshot)))
}

fn tool_use_event(name: Option<&str>, input: Option<Value>) -> StoredEvent {
    let mut data = serde_json::Map::new();
    data.insert("type".to_owned(), json!("agent.tool_use"));
    if let Some(name) = name {
        data.insert("name".to_owned(), json!(name));
    }
    if let Some(input) = input {
        data.insert("input".to_owned(), input);
    }
    StoredEvent {
        seq: 1,
        id: "sevt_call".to_owned(),
        thread_id: None,
        event_type: "agent.tool_use".to_owned(),
        data: Value::Object(data),
    }
}

fn ask_snapshot() -> Value {
    json!({
        "tools": [{
            "type": "agent_toolset_20260401",
            "configs": [{"name": "bash", "permission_policy": {"type": "always_ask"}}]
        }]
    })
}

fn assert_family_changed(snapshot: &Value, name: &str) {
    let call = builtin_call(name, snapshot);
    let event_row = tool_use_event(Some(name), Some(json!({})));
    let error = revalidate_confirmed_builtin(snapshot, &call, Some(&event_row))
        .expect_err("a tool rebound to another family must fail closed");
    assert!(error.contains("tool family changed"), "{name}: {error}");
}

#[test]
fn revalidate_confirmed_builtin_accepts_an_enabled_tool() {
    let snapshot = ask_snapshot();
    let call = builtin_call("bash", &snapshot);
    let event_row = tool_use_event(Some("bash"), Some(json!({"command": "ls"})));
    revalidate_confirmed_builtin(&snapshot, &call, Some(&event_row))
        .expect("an enabled pending tool stays valid");
}

#[test]
fn revalidate_confirmed_builtin_rejects_non_builtin_row_families() {
    let snapshot = ask_snapshot();
    let event_row = tool_use_event(Some("bash"), Some(json!({"command": "ls"})));
    for family in ["custom", "mcp", "web", "subagent"] {
        let call = call_row(family, "bash", Some(snapshot_sha256(&snapshot)));
        let error = revalidate_confirmed_builtin(&snapshot, &call, Some(&event_row))
            .expect_err("only builtin rows may use the builtin confirmation path");
        assert!(
            error.contains("not eligible for builtin confirmation"),
            "{family}: {error}"
        );
    }
}

#[test]
fn revalidate_confirmed_builtin_rejects_incomplete_event_metadata() {
    let snapshot = ask_snapshot();
    let call = builtin_call("bash", &snapshot);

    let missing_event =
        revalidate_confirmed_builtin(&snapshot, &call, None).expect_err("event is required");
    assert!(
        missing_event.contains("tool use event is missing"),
        "{missing_event}"
    );

    let unnamed_event = tool_use_event(None, Some(json!({})));
    let missing_name = revalidate_confirmed_builtin(&snapshot, &call, Some(&unnamed_event))
        .expect_err("event name is required");
    assert!(
        missing_name.contains("tool metadata is missing"),
        "{missing_name}"
    );

    let rebound_event = tool_use_event(Some("read"), Some(json!({})));
    let rebound = revalidate_confirmed_builtin(&snapshot, &call, Some(&rebound_event))
        .expect_err("event name must match the call");
    assert!(
        rebound.contains("tool binding changed while awaiting confirmation"),
        "{rebound}"
    );

    let inputless_event = tool_use_event(Some("bash"), None);
    let missing_input = revalidate_confirmed_builtin(&snapshot, &call, Some(&inputless_event))
        .expect_err("event input is required");
    assert!(
        missing_input.contains("tool input is missing"),
        "{missing_input}"
    );
}

#[test]
fn revalidate_confirmed_builtin_rejects_missing_or_changed_snapshot_digest() {
    let snapshot = ask_snapshot();
    let event_row = tool_use_event(Some("bash"), Some(json!({"command": "ls"})));

    let legacy = call_row("builtin", "bash", None);
    let missing_digest = revalidate_confirmed_builtin(&snapshot, &legacy, Some(&event_row))
        .expect_err("a legacy row without a digest must fail closed");
    assert!(
        missing_digest.contains("tool snapshot metadata is missing"),
        "{missing_digest}"
    );

    let mut stale = builtin_call("bash", &snapshot);
    stale.mcp_snapshot_sha256 = Some("stale-digest".to_owned());
    let changed = revalidate_confirmed_builtin(&snapshot, &stale, Some(&event_row))
        .expect_err("a changed snapshot must fail closed");
    assert!(
        changed.contains("agent snapshot changed while awaiting confirmation"),
        "{changed}"
    );
}

#[test]
fn revalidate_confirmed_builtin_rejects_rebound_tool_families() {
    let custom_snapshot = json!({
        "tools": [{
            "type": "custom",
            "name": "bash",
            "description": "now a custom tool",
            "input_schema": {"type": "object"}
        }]
    });
    assert_family_changed(&custom_snapshot, "bash");

    let web_snapshot = json!({
        "tools": [{
            "type": "agent_toolset_20260401",
            "configs": [{"name": "web_fetch", "permission_policy": {"type": "always_ask"}}]
        }]
    });
    assert_family_changed(&web_snapshot, "web_fetch");

    let delegation_snapshot = json!({"tools": []});
    for reserved in ma_api::resources::RESERVED_ORCHESTRATION_TOOL_NAMES {
        assert_family_changed(&delegation_snapshot, reserved);
    }
}

#[test]
fn revalidate_builtin_catalog_rejects_registered_mcp_tools() {
    let snapshot = json!({
        "tools": [{
            "type": "mcp_toolset",
            "mcp_server_name": "docs",
            "default_config": {"permission_policy": {"type": "always_ask"}},
            "configs": []
        }]
    });
    let mut discovered = BTreeMap::new();
    discovered.insert(
        "docs".to_owned(),
        vec![McpDiscoveredTool {
            name: "bash".to_owned(),
            description: "MCP bash".to_owned(),
            input_schema: json!({"type": "object"}),
        }],
    );
    let catalog = ToolCatalog::from_snapshot_with_mcp(&snapshot, &discovered)
        .expect("catalog with discovered MCP tools");
    assert!(catalog.is_mcp("docs_bash"));
    let error = revalidate_builtin_catalog(&catalog, "docs_bash")
        .expect_err("registered MCP tools are not builtin");
    assert!(error.contains("tool family changed"), "{error}");
}

#[test]
fn revalidate_confirmed_builtin_rejects_disabled_or_unknown_tools() {
    let disabled_snapshot = json!({
        "tools": [{
            "type": "agent_toolset_20260401",
            "configs": [{"name": "bash", "enabled": false}]
        }]
    });
    let event_row = tool_use_event(Some("bash"), Some(json!({"command": "ls"})));
    let disabled_call = builtin_call("bash", &disabled_snapshot);
    let disabled =
        revalidate_confirmed_builtin(&disabled_snapshot, &disabled_call, Some(&event_row))
            .expect_err("a disabled tool must fail closed");
    assert!(disabled.contains("tool is no longer enabled"), "{disabled}");

    let empty_snapshot = json!({"tools": []});
    let unknown_call = builtin_call("bash", &empty_snapshot);
    let unknown = revalidate_confirmed_builtin(&empty_snapshot, &unknown_call, Some(&event_row))
        .expect_err("an unknown tool must fail closed");
    assert!(unknown.contains("tool is no longer enabled"), "{unknown}");
}
