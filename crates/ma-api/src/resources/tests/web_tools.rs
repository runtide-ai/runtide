// SPDX-License-Identifier: Apache-2.0

use serde_json::json;

use super::*;

#[test]
fn agent_toolset_accepts_web_tool_configs() {
    let toolset = json!({
        "type": "agent_toolset_20260401",
        "default_config": {"enabled": true, "permission_policy": {"type": "always_allow"}},
        "configs": [
            {"name": "web_fetch", "permission_policy": {"type": "always_ask"}},
            {"name": "web_search", "enabled": false}
        ]
    });
    assert!(validate_tools(&[toolset]).is_ok());
}

#[test]
fn agent_toolset_rejects_unknown_config_tool_names() {
    let toolset = json!({
        "type": "agent_toolset_20260401",
        "configs": [{"name": "web_crawl", "enabled": true}]
    });
    let error = validate_tools(&[toolset]).expect_err("unknown tool name must fail");
    assert!(
        error.message().contains("supported built-in tool"),
        "{error}"
    );
}

#[test]
fn mcp_toolset_still_accepts_arbitrary_tool_names() {
    let toolset = json!({
        "type": "mcp_toolset",
        "mcp_server_name": "docs",
        "configs": [{"name": "search_documents", "enabled": true}]
    });
    assert!(validate_tools(&[toolset]).is_ok());
}
