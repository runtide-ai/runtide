// SPDX-License-Identifier: Apache-2.0

//! Model-facing definitions for the `agent_toolset_20260401` built-in tools.

use crate::model::ToolDefinition;
use serde_json::json;

pub(super) fn builtin_tools() -> Vec<ToolDefinition> {
    vec![
        ToolDefinition::new(
            "bash",
            "Run a bash command in a persistent shell. The working directory starts at the workspace root; use workspace-relative paths or /workspace/... paths. State (cwd, env vars) persists across calls.",
            json!({
                "type": "object",
                "properties": {
                    "command": {
                        "type": "string",
                        "description": "The command to run"
                    },
                    "restart": {
                        "type": "boolean",
                        "description": "Restart the persistent shell before running"
                    },
                    "timeout_ms": {
                        "type": "integer",
                        "description": "Per-call timeout in milliseconds"
                    }
                }
            }),
        ),
        ToolDefinition::new(
            "read",
            "Read a file from the workspace.",
            json!({
                "type": "object",
                "properties": {
                    "file_path": {
                        "type": "string",
                        "description": "Workspace-relative path or /workspace/... path"
                    },
                    "view_range": {"type": "array", "items": {"type": "integer"}}
                },
                "required": ["file_path"]
            }),
        ),
        ToolDefinition::new(
            "write",
            "Write a file in the workspace.",
            json!({
                "type": "object",
                "properties": {
                    "file_path": {
                        "type": "string",
                        "description": "Workspace-relative path or /workspace/... path"
                    },
                    "content": {"type": "string"}
                },
                "required": ["file_path", "content"]
            }),
        ),
        ToolDefinition::new(
            "edit",
            "Edit a file in the workspace.",
            json!({
                "type": "object",
                "properties": {
                    "file_path": {
                        "type": "string",
                        "description": "Workspace-relative path or /workspace/... path"
                    },
                    "old_string": {"type": "string"},
                    "new_string": {"type": "string"},
                    "replace_all": {"type": "boolean"}
                },
                "required": ["file_path", "old_string", "new_string"]
            }),
        ),
        ToolDefinition::new(
            "glob",
            "Find files matching a glob pattern.",
            json!({
                "type": "object",
                "properties": {
                    "pattern": {"type": "string"},
                    "path": {
                        "type": "string",
                        "description": "Workspace-relative directory or file path, or /workspace/...; defaults to the workspace root"
                    }
                },
                "required": ["pattern"]
            }),
        ),
        ToolDefinition::new(
            "grep",
            "Search files for a regex pattern.",
            json!({
                "type": "object",
                "properties": {
                    "pattern": {"type": "string"},
                    "path": {
                        "type": "string",
                        "description": "Workspace-relative directory or file path, or /workspace/...; defaults to the workspace root"
                    }
                },
                "required": ["pattern"]
            }),
        ),
        ToolDefinition::new(
            "web_fetch",
            "Fetch content from a URL.",
            json!({
                "type": "object",
                "properties": {
                    "url": {"type": "string", "description": "URL to fetch"}
                },
                "required": ["url"],
                "additionalProperties": false
            }),
        ),
        ToolDefinition::new(
            "web_search",
            "Search the web for information.",
            json!({
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "Search query"}
                },
                "required": ["query"],
                "additionalProperties": false
            }),
        ),
    ]
}
