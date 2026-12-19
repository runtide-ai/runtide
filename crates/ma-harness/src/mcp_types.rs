// SPDX-License-Identifier: Apache-2.0

//! Provider-neutral MCP tool descriptors shared with the always-compiled harness core.

use serde_json::Value;

/// One MCP tool discovered from a server.
#[derive(Debug, Clone, PartialEq)]
pub struct McpDiscoveredTool {
    /// Tool name as exposed by the MCP server.
    pub name: String,
    /// Human-readable description.
    pub description: String,
    /// JSON Schema for the tool arguments.
    pub input_schema: Value,
}
