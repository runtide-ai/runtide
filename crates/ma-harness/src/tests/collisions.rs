// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;

use serde_json::{Value, json};

use crate::HarnessError;
use crate::driver::HarnessCapabilities;
use crate::mcp_types::McpDiscoveredTool;
use crate::policy::ToolCatalog;

fn custom_tool(name: &str) -> Value {
    json!({
        "type": "custom",
        "name": name,
        "description": "custom tool",
        "input_schema": {"type": "object"}
    })
}

fn snapshot(tools: Value) -> Value {
    json!({"tools": tools})
}

fn assert_invalid_snapshot(snapshot: &Value, expected: &[&str]) {
    let error = ToolCatalog::validate_snapshot_tools(snapshot)
        .expect_err("conflicting snapshot tools must fail closed");
    assert!(matches!(error, HarnessError::InvalidData(_)), "{error:?}");
    let message = error.to_string();
    for needle in expected {
        assert!(
            message.contains(needle),
            "message {message:?} must contain {needle:?}"
        );
    }
    assert!(
        ToolCatalog::from_snapshot_with_mcp(snapshot, &BTreeMap::new()).is_err(),
        "catalog construction must reject the same snapshot"
    );
    let capabilities = HarnessCapabilities::native_v1();
    let capability_error = capabilities
        .validate_agent_snapshot(snapshot)
        .expect_err("capability admission must reject the same snapshot");
    for needle in expected {
        assert!(
            capability_error.contains(needle),
            "capability message {capability_error:?} must contain {needle:?}"
        );
    }
}

#[test]
fn valid_snapshot_tools_pass_and_build_catalogs() {
    let snapshot = snapshot(json!([
        {
            "type": "agent_toolset_20260401",
            "configs": [
                {"name": "bash", "permission_policy": {"type": "always_ask"}},
                {"name": "read", "enabled": false}
            ]
        },
        {
            "type": "mcp_toolset",
            "mcp_server_name": "docs",
            "configs": [{"name": "search"}, {"name": "list_documents"}]
        },
        custom_tool("lookup"),
        custom_tool("lookup_2-tool")
    ]));
    ToolCatalog::validate_snapshot_tools(&snapshot).expect("valid snapshot tools");
    ToolCatalog::from_snapshot_with_mcp(&snapshot, &BTreeMap::new())
        .expect("valid snapshot catalog");
    let capabilities = HarnessCapabilities::native_v1();
    capabilities
        .validate_agent_snapshot(&snapshot)
        .expect("valid snapshot capabilities");
    capabilities
        .validate_session_execution(&snapshot)
        .expect("valid snapshot execution");
}

#[test]
fn duplicate_toolsets_and_tool_names_report_both_sources() {
    assert_invalid_snapshot(
        &snapshot(json!([
            {"type": "agent_toolset_20260401"},
            {"type": "agent_toolset_20260401"}
        ])),
        &["tools[1]", "tools[0]", "agent_toolset_20260401"],
    );
    assert_invalid_snapshot(
        &snapshot(json!([
            {"type": "mcp_toolset", "mcp_server_name": "docs"},
            {"type": "mcp_toolset", "mcp_server_name": "docs"}
        ])),
        &["tools[1]", "tools[0]", "docs", "mcp_toolset"],
    );
    assert_invalid_snapshot(
        &snapshot(json!([custom_tool("lookup"), custom_tool("lookup")])),
        &[
            "tools[1].name \"lookup\"",
            "tools[0].name \"lookup\"",
            "duplicates",
        ],
    );
    assert_invalid_snapshot(
        &snapshot(json!([{
            "type": "agent_toolset_20260401",
            "configs": [{"name": "bash"}, {"name": "bash"}]
        }])),
        &[
            "tools[0].configs[1].name \"bash\"",
            "tools[0].configs[0].name \"bash\"",
        ],
    );
    assert_invalid_snapshot(
        &snapshot(json!([{
            "type": "mcp_toolset",
            "mcp_server_name": "docs",
            "configs": [{"name": "search"}, {"name": "search"}]
        }])),
        &[
            "tools[0].configs[1].name \"search\"",
            "tools[0].configs[0].name \"search\"",
        ],
    );
}

#[test]
fn custom_tools_reject_builtin_reserved_and_invalid_names() {
    for builtin in [
        "bash",
        "edit",
        "read",
        "write",
        "glob",
        "grep",
        "web_fetch",
        "web_search",
    ] {
        assert_invalid_snapshot(
            &snapshot(json!([custom_tool(builtin)])),
            &["tools[0].name", builtin, "built-in tool"],
        );
    }
    for reserved in ma_api::resources::RESERVED_ORCHESTRATION_TOOL_NAMES {
        assert_invalid_snapshot(
            &snapshot(json!([custom_tool(reserved)])),
            &["tools[0].name", reserved, "reserved orchestration tool"],
        );
    }
    for meta in ma_api::resources::MCP_META_TOOL_NAMES {
        assert_invalid_snapshot(
            &snapshot(json!([custom_tool(meta)])),
            &["tools[0].name", meta, "reserved MCP meta tool"],
        );
    }
    let too_long = "a".repeat(129);
    for invalid in ["", "bad name", "lookup.tool", "é", too_long.as_str()] {
        assert_invalid_snapshot(
            &snapshot(json!([custom_tool(invalid)])),
            &["tools[0].name", "[A-Za-z0-9_-]{1,128}"],
        );
    }
}

#[test]
fn mcp_configs_reject_reserved_orchestration_flattening() {
    for (server, tool, flattened) in [
        ("list", "agents", "list_agents"),
        ("send", "to_agent", "send_to_agent"),
        ("spawn", "inline_agent", "spawn_inline_agent"),
    ] {
        assert_invalid_snapshot(
            &snapshot(json!([{
                "type": "mcp_toolset",
                "mcp_server_name": server,
                "configs": [{"name": tool}]
            }])),
            &[
                "tools[0].configs[0].name",
                server,
                flattened,
                "reserved orchestration tool",
            ],
        );
    }
    for reserved in ma_api::resources::RESERVED_ORCHESTRATION_TOOL_NAMES {
        assert_invalid_snapshot(
            &snapshot(json!([{
                "type": "mcp_toolset",
                "mcp_server_name": "docs",
                "configs": [{"name": reserved}]
            }])),
            &[
                "tools[0].configs[0].name",
                reserved,
                "mcp_server_name \"docs\"",
                "reserved orchestration tool",
            ],
        );
    }
}

#[test]
fn mcp_configs_reject_reserved_meta_names_and_flattening() {
    for meta in ma_api::resources::MCP_META_TOOL_NAMES {
        assert_invalid_snapshot(
            &snapshot(json!([{
                "type": "mcp_toolset",
                "mcp_server_name": "docs",
                "configs": [{"name": meta}]
            }])),
            &[
                "tools[0].configs[0].name",
                "mcp_server_name \"docs\"",
                "reserved MCP meta tool",
            ],
        );
    }
    assert_invalid_snapshot(
        &snapshot(json!([{
            "type": "mcp_toolset",
            "mcp_server_name": "search",
            "configs": [{"name": "mcp_tools"}]
        }])),
        &[
            "tools[0].configs[0].name \"mcp_tools\"",
            "mcp_server_name \"search\"",
            "flattens to \"search_mcp_tools\"",
            "reserved MCP meta tool",
        ],
    );
}

#[test]
fn from_snapshot_stays_infallible_while_runtime_mcp_collisions_fail_closed() {
    let conflicting = snapshot(json!([
        {"type": "agent_toolset_20260401"},
        {"type": "agent_toolset_20260401"},
        custom_tool("bash")
    ]));
    let catalog = ToolCatalog::from_snapshot(&conflicting);
    assert!(!catalog.tools.is_empty());

    // Snapshot-level validation cannot see discovered MCP tool names, so the
    // runtime registration collision check remains the fail-closed gate.
    let snapshot = snapshot(json!([
        {"type": "mcp_toolset", "mcp_server_name": "docs"},
        custom_tool("docs_search")
    ]));
    ToolCatalog::validate_snapshot_tools(&snapshot)
        .expect("snapshot does not know the discovered MCP tool name");
    let mut discovered = BTreeMap::new();
    discovered.insert(
        "docs".to_owned(),
        vec![McpDiscoveredTool {
            name: "search".to_owned(),
            description: "Search docs".to_owned(),
            input_schema: json!({"type": "object"}),
        }],
    );
    let error = ToolCatalog::from_snapshot_with_mcp(&snapshot, &discovered)
        .expect_err("runtime MCP flatten collision must abort catalog construction");
    assert!(error.to_string().contains("collision"), "{error}");
}

#[test]
fn builtin_tool_names_match_model_facing_definitions() {
    let expected = [
        "bash",
        "edit",
        "read",
        "write",
        "glob",
        "grep",
        "web_fetch",
        "web_search",
    ];
    assert_eq!(ma_api::resources::BUILTIN_TOOL_NAMES, expected);
    let snapshot = snapshot(json!([{"type": "agent_toolset_20260401"}]));
    let catalog = ToolCatalog::from_snapshot(&snapshot);
    assert_eq!(catalog.tools.len(), expected.len());
    for name in expected {
        assert!(
            catalog.tools.iter().any(|tool| tool.name() == name),
            "missing built-in tool definition {name}"
        );
    }
}
