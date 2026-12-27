// SPDX-License-Identifier: Apache-2.0

//! ToolCatalog effective tool name ordering, filtering, and deduplication.

use serde_json::{Value, json};

use crate::mcp_types::McpDiscoveredTool;
use crate::model::ToolEntry;
use crate::policy::ToolCatalog;

fn custom_tool(name: &str) -> Value {
    json!({
        "type": "custom",
        "name": name,
        "description": "custom tool",
        "input_schema": {"type": "object"}
    })
}

fn builtin_names() -> Vec<String> {
    [
        "bash",
        "edit",
        "glob",
        "grep",
        "read",
        "web_fetch",
        "web_search",
        "write",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect()
}

#[test]
fn effective_names_include_legacy_builtin_tools_sorted() {
    let snapshot = json!({"tools": [{"type": "agent_toolset_20260401"}]});
    let catalog = ToolCatalog::from_snapshot(&snapshot);
    assert_eq!(catalog.effective_tool_names(), builtin_names());
    assert!(
        catalog
            .effective_tool_names()
            .iter()
            .all(|name| !catalog.is_custom(name))
    );
}

#[test]
fn effective_names_respect_disabled_defaults_and_partial_configs() {
    let snapshot = json!({
        "tools": [{
            "type": "agent_toolset_20260401",
            "default_config": {"enabled": false},
            "configs": [
                {"name": "bash", "enabled": true},
                {"name": "read", "enabled": false},
                {"name": "web_fetch", "enabled": true}
            ]
        }]
    });
    let catalog = ToolCatalog::from_snapshot(&snapshot);
    assert_eq!(
        catalog.effective_tool_names(),
        vec!["bash".to_owned(), "web_fetch".to_owned()]
    );
    assert_eq!(
        ToolCatalog::from_snapshot(&json!({"tools": []})).effective_tool_names(),
        Vec::<String>::new()
    );
}

#[test]
fn effective_names_include_custom_tools_and_deduplicate() {
    let snapshot = json!({
        "tools": [
            {"type": "agent_toolset_20260401"},
            custom_tool("lookup"),
            custom_tool("alpha_audit"),
            custom_tool("lookup")
        ]
    });
    let catalog = ToolCatalog::from_snapshot(&snapshot);
    let mut expected = builtin_names();
    expected.extend(["alpha_audit".to_owned(), "lookup".to_owned()]);
    expected.sort();
    assert_eq!(catalog.effective_tool_names(), expected);
    assert!(catalog.is_custom("lookup"));
    assert!(!catalog.is_custom("bash"));
}

#[test]
fn effective_names_include_orchestration_tools_as_builtin() {
    let snapshot = json!({
        "tools": [{"type": "agent_toolset_20260401"}],
        "multiagent": {
            "type": "multiagent_20261001",
            "subagents": {
                "type": "enabled",
                "inline_agents": {"type": "enabled"},
                "predefined_agents": [{
                    "type": "agent",
                    "id": "agt_research",
                    "version": 2,
                    "name": "Researcher",
                    "description": "Searches docs",
                    "model": {"id": "claude-sonnet-4-6"},
                    "system": "Research carefully.",
                    "tools": [{"type": "agent_toolset_20260401"}],
                    "mcp_servers": [],
                    "skills": [],
                    "execution_identity": {"type": "service_account"}
                }]
            },
            "workflows": {"type": "disabled"},
            "advisor": {"type": "disabled"}
        }
    });
    let catalog = ToolCatalog::from_snapshot(&snapshot);
    let mut expected = builtin_names();
    expected.extend(
        ma_api::resources::RESERVED_ORCHESTRATION_TOOL_NAMES
            .iter()
            .map(|name| (*name).to_owned()),
    );
    expected.sort();
    assert_eq!(catalog.effective_tool_names(), expected);
    for tool in ma_api::resources::RESERVED_ORCHESTRATION_TOOL_NAMES {
        assert!(!catalog.is_custom(tool));
    }
}

#[test]
fn effective_names_omit_runtime_mcp_tools() {
    let snapshot = json!({
        "tools": [
            {"type": "agent_toolset_20260401"},
            custom_tool("lookup"),
            {"type": "mcp_toolset", "mcp_server_name": "docs"}
        ],
        "mcp_servers": [
            {"type": "url", "name": "docs", "url": "https://docs.example/mcp"}
        ]
    });
    let mut catalog = ToolCatalog::from_snapshot(&snapshot);
    catalog
        .register_mcp_tools(
            "docs",
            &[McpDiscoveredTool {
                name: "search".to_owned(),
                description: "Search docs".to_owned(),
                input_schema: json!({"type": "object"}),
            }],
        )
        .expect("register MCP tools");
    let mut expected = builtin_names();
    expected.push("lookup".to_owned());
    expected.sort();
    assert_eq!(catalog.effective_tool_names(), expected);
}

#[test]
fn builtin_tool_paths_document_workspace_root_convention() {
    let snapshot = json!({"tools": [{"type": "agent_toolset_20260401"}]});
    let catalog = ToolCatalog::from_snapshot(&snapshot);
    let definition = |name: &str| {
        let ToolEntry::Tool(definition) = catalog
            .tools
            .iter()
            .find(|entry| entry.name() == name)
            .expect("built-in definition");
        definition
    };
    let bash = definition("bash");
    assert!(
        bash.description.contains("workspace root"),
        "{}",
        bash.description
    );
    assert!(
        bash.description.contains("/workspace"),
        "{}",
        bash.description
    );
    for name in ["read", "write", "edit"] {
        let schema = &definition(name).input_schema;
        let description = schema["properties"]["file_path"]["description"]
            .as_str()
            .expect("file_path description");
        assert!(description.contains("relative"), "{name}: {description}");
        assert!(description.contains("/workspace"), "{name}: {description}");
    }
    for name in ["glob", "grep"] {
        let schema = &definition(name).input_schema;
        let description = schema["properties"]["path"]["description"]
            .as_str()
            .expect("path description");
        assert!(description.contains("relative"), "{name}: {description}");
        assert!(description.contains("/workspace"), "{name}: {description}");
    }
}
