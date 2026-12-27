// SPDX-License-Identifier: Apache-2.0

use serde_json::{Value, json};

use super::*;

fn custom_tool(name: &str) -> Value {
    json!({
        "type": "custom",
        "name": name,
        "description": "custom tool",
        "input_schema": {"type": "object"}
    })
}

fn agent_toolset(configs: Value) -> Value {
    json!({"type": "agent_toolset_20260401", "configs": configs})
}

fn mcp_toolset(server: &str, configs: Value) -> Value {
    json!({"type": "mcp_toolset", "mcp_server_name": server, "configs": configs})
}

fn assert_invalid_tools(tools: Vec<Value>, expected: &[&str]) {
    let error = validate_tools(&tools).expect_err("conflicting tools must be rejected");
    assert_eq!(error.kind(), crate::ErrorKind::InvalidRequest, "{error}");
    assert_eq!(error.status_code(), 400, "{error}");
    for needle in expected {
        assert!(
            error.message().contains(needle),
            "message {error:?} must contain {needle:?}"
        );
    }
}

#[test]
fn valid_tool_configurations_pass_collision_validation() {
    let tools = vec![
        agent_toolset(json!([
            {"name": "bash", "permission_policy": {"type": "always_ask"}},
            {"name": "read", "enabled": false}
        ])),
        mcp_toolset(
            "docs",
            json!([
                {"name": "search_documents"},
                {"name": "list_documents"}
            ]),
        ),
        custom_tool("lookup"),
        custom_tool("lookup_2-tool"),
        custom_tool(&"a".repeat(128)),
    ];
    validate_tools(&tools).expect("distinct valid tools must pass");
    assert!(
        validate_agent_mcp_references(
            &tools,
            &[json!({"type": "url", "name": "docs", "url": "https://example.com"})]
        )
        .is_ok()
    );

    for valid in ["a", "A0_-z", "-", "_"] {
        validate_tools(&[custom_tool(valid)]).expect("valid custom name");
    }
}

#[test]
fn duplicate_toolsets_and_tool_names_report_both_sources() {
    assert_invalid_tools(
        vec![
            json!({"type": "agent_toolset_20260401"}),
            json!({"type": "agent_toolset_20260401"}),
        ],
        &["tools[1]", "tools[0]", "agent_toolset_20260401"],
    );
    assert_invalid_tools(
        vec![
            mcp_toolset("docs", json!([])),
            mcp_toolset("docs", json!([])),
        ],
        &["tools[1]", "tools[0]", "docs", "mcp_toolset"],
    );
    assert_invalid_tools(
        vec![custom_tool("lookup"), custom_tool("lookup")],
        &[
            "tools[1].name \"lookup\"",
            "tools[0].name \"lookup\"",
            "duplicates",
        ],
    );
    assert_invalid_tools(
        vec![agent_toolset(json!([
            {"name": "bash"},
            {"name": "bash"}
        ]))],
        &[
            "tools[0].configs[1].name \"bash\"",
            "tools[0].configs[0].name \"bash\"",
        ],
    );
    assert_invalid_tools(
        vec![mcp_toolset(
            "docs",
            json!([{"name": "search"}, {"name": "search"}]),
        )],
        &[
            "tools[0].configs[1].name \"search\"",
            "tools[0].configs[0].name \"search\"",
        ],
    );
}

#[test]
fn custom_tools_reject_builtin_and_reserved_names() {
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
        assert_invalid_tools(
            vec![custom_tool(builtin)],
            &["tools[0].name", builtin, "built-in tool"],
        );
    }
    for reserved in RESERVED_ORCHESTRATION_TOOL_NAMES {
        assert_invalid_tools(
            vec![custom_tool(reserved)],
            &["tools[0].name", reserved, "reserved orchestration tool"],
        );
    }
    for meta in MCP_META_TOOL_NAMES {
        assert_invalid_tools(
            vec![custom_tool(meta)],
            &["tools[0].name", meta, "reserved MCP meta tool"],
        );
    }
}

#[test]
fn custom_tool_names_must_match_spec_pattern() {
    for invalid in ["bad name", "lookup.tool", "lookup/tool", "é"] {
        assert_invalid_tools(
            vec![custom_tool(invalid)],
            &["tools[0].name", "[A-Za-z0-9_-]{1,128}"],
        );
    }
    let too_long = "a".repeat(129);
    for invalid_length in ["", too_long.as_str()] {
        let error = validate_tools(&[custom_tool(invalid_length)])
            .expect_err("custom tool names must be 1-128 characters");
        assert!(
            error.message().contains("1-128 characters"),
            "{invalid_length:?}: {error}"
        );
    }
}

#[test]
fn mcp_configs_reject_reserved_orchestration_tool_names() {
    for (server, tool, flattened_name) in [
        ("list", "agents", "list_agents"),
        ("send", "to_agent", "send_to_agent"),
        ("spawn", "inline_agent", "spawn_inline_agent"),
    ] {
        let flattened = vec![mcp_toolset(server, json!([{"name": tool}]))];
        assert_invalid_tools(
            flattened.clone(),
            &[
                "tools[0].configs[0].name",
                server,
                flattened_name,
                "reserved orchestration tool",
            ],
        );
        let servers = vec![json!({"type": "url", "name": server, "url": "https://example.com"})];
        let error = validate_agent_mcp_references(&flattened, &servers)
            .expect_err("reference validation must also reject reserved MCP flattening");
        assert!(error.message().contains(flattened_name), "{error}");
    }

    for reserved in RESERVED_ORCHESTRATION_TOOL_NAMES {
        assert_invalid_tools(
            vec![mcp_toolset("docs", json!([{"name": reserved}]))],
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
fn mcp_configs_reject_reserved_meta_tool_names_and_flattening() {
    for meta in MCP_META_TOOL_NAMES {
        assert_invalid_tools(
            vec![mcp_toolset("docs", json!([{"name": meta}]))],
            &[
                "tools[0].configs[0].name",
                "mcp_server_name \"docs\"",
                "reserved MCP meta tool",
            ],
        );
    }
    let flattened = vec![mcp_toolset("search", json!([{"name": "mcp_tools"}]))];
    assert_invalid_tools(
        flattened.clone(),
        &[
            "tools[0].configs[0].name \"mcp_tools\"",
            "mcp_server_name \"search\"",
            "flattens to \"search_mcp_tools\"",
            "reserved MCP meta tool",
        ],
    );
    let servers = vec![json!({"type": "url", "name": "search", "url": "https://example.com"})];
    let error = validate_agent_mcp_references(&flattened, &servers)
        .expect_err("reference validation must reject reserved MCP meta flattening");
    assert!(error.message().contains("search_mcp_tools"), "{error}");
}
