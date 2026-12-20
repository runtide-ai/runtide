// SPDX-License-Identifier: Apache-2.0

use serde_json::json;

use crate::events;
use crate::policy::{EvaluatedPermission, ToolCatalog, is_web_tool_name};

#[test]
fn web_tools_are_enabled_by_default_with_official_schemas() {
    let snapshot = json!({"tools": [{"type": "agent_toolset_20260401"}]});
    let catalog = ToolCatalog::from_snapshot(&snapshot);
    assert!(is_web_tool_name("web_fetch"));
    assert!(is_web_tool_name("web_search"));
    assert!(!is_web_tool_name("bash"));
    assert_eq!(catalog.permission("web_fetch"), EvaluatedPermission::Allow);
    assert_eq!(catalog.permission("web_search"), EvaluatedPermission::Allow);
    let fetch = catalog
        .tools
        .iter()
        .find(|tool| tool.name() == "web_fetch")
        .expect("web_fetch tool");
    let search = catalog
        .tools
        .iter()
        .find(|tool| tool.name() == "web_search")
        .expect("web_search tool");
    let fetch_json = serde_json::to_value(fetch).expect("fetch json");
    let search_json = serde_json::to_value(search).expect("search json");
    assert_eq!(
        fetch_json["Tool"]["input_schema"]["required"],
        json!(["url"])
    );
    assert_eq!(
        fetch_json["Tool"]["input_schema"]["additionalProperties"],
        json!(false)
    );
    assert_eq!(
        search_json["Tool"]["input_schema"]["required"],
        json!(["query"])
    );
    assert_eq!(
        search_json["Tool"]["input_schema"]["additionalProperties"],
        json!(false)
    );
}

#[test]
fn web_tool_configs_honor_default_disable_and_per_tool_overrides() {
    let snapshot = json!({
        "tools": [{
            "type": "agent_toolset_20260401",
            "default_config": {
                "enabled": false,
                "permission_policy": {"type": "always_ask"}
            },
            "configs": [
                {"name": "web_fetch", "enabled": true},
                {
                    "name": "web_search",
                    "enabled": true,
                    "permission_policy": {"type": "always_allow"}
                }
            ]
        }]
    });
    let catalog = ToolCatalog::from_snapshot(&snapshot);
    assert_eq!(catalog.permission("bash"), EvaluatedPermission::Deny);
    assert_eq!(catalog.permission("web_fetch"), EvaluatedPermission::Ask);
    assert_eq!(catalog.permission("web_search"), EvaluatedPermission::Allow);
    assert!(catalog.tools.iter().any(|tool| tool.name() == "web_fetch"));
    assert!(catalog.tools.iter().any(|tool| tool.name() == "web_search"));
    assert!(!catalog.tools.iter().any(|tool| tool.name() == "bash"));

    let disabled = json!({
        "tools": [{
            "type": "agent_toolset_20260401",
            "configs": [
                {"name": "web_fetch", "enabled": false},
                {"name": "web_search", "permission_policy": {"type": "always_ask"}}
            ]
        }]
    });
    let catalog = ToolCatalog::from_snapshot(&disabled);
    assert_eq!(catalog.permission("web_fetch"), EvaluatedPermission::Deny);
    assert_eq!(catalog.permission("web_search"), EvaluatedPermission::Ask);
    assert!(!catalog.tools.iter().any(|tool| tool.name() == "web_fetch"));
    assert!(catalog.tools.iter().any(|tool| tool.name() == "web_search"));
}

#[test]
fn search_result_blocks_project_as_model_text() {
    let content = json!([
        {
            "type": "search_result",
            "source": "https://example.com/a",
            "title": "Example A",
            "content": [{"type": "text", "text": "first snippet"}],
            "citations": {"enabled": false}
        },
        {"type": "text", "text": "after"}
    ]);
    let text = events::content_text(Some(&content));
    assert!(text.contains("Example A"), "{text}");
    assert!(text.contains("https://example.com/a"), "{text}");
    assert!(text.contains("first snippet"), "{text}");
    assert!(text.ends_with("after"), "{text}");

    let draft =
        events::agent_tool_result_blocks("tool_1", content.as_array().unwrap(), false, "ts");
    assert_eq!(draft.event_type, "agent.tool_result");
    assert_eq!(draft.payload["content"][0]["type"], "search_result");
    assert_eq!(draft.payload["is_error"], false);
}
