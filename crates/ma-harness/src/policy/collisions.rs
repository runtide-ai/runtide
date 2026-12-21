// SPDX-License-Identifier: Apache-2.0

//! Snapshot-level tool name and toolset collision validation.

use std::collections::HashMap;

use super::mcp_meta::is_mcp_meta_tool_name;
use ma_api::resources::{BUILTIN_TOOL_NAMES, CUSTOM_TOOL_NAME_PATTERN, is_valid_custom_tool_name};
use serde_json::{Map, Value};

use crate::HarnessError;

use super::ToolCatalog;
use super::multiagent::{DELEGATE_TO_AGENT_TOOL, is_delegation_tool_name};

impl ToolCatalog {
    /// Validates an agent snapshot's `tools` entries for duplicate toolsets,
    /// duplicate tool names, reserved built-in/delegation names, and invalid
    /// custom tool names.
    ///
    /// [`ToolCatalog::from_snapshot`] stays infallible for legacy snapshots;
    /// this check is the fail-closed admission gate used before building an
    /// executable catalog or validating driver capabilities.
    pub fn validate_snapshot_tools(snapshot: &Value) -> Result<(), HarnessError> {
        let Some(entries) = snapshot.get("tools").and_then(Value::as_array) else {
            return Ok(());
        };
        let mut builtin_toolset_index: Option<usize> = None;
        let mut mcp_toolset_indices: HashMap<&str, usize> = HashMap::new();
        let mut custom_tool_indices: HashMap<&str, usize> = HashMap::new();
        for (index, entry) in entries.iter().enumerate() {
            let Some(object) = entry.as_object() else {
                continue;
            };
            match object.get("type").and_then(Value::as_str) {
                Some("agent_toolset_20260401") => {
                    if let Some(first) = builtin_toolset_index {
                        return Err(invalid(format!(
                            "tools[{index}] (type \"agent_toolset_20260401\") duplicates \
                             tools[{first}] (type \"agent_toolset_20260401\")"
                        )));
                    }
                    builtin_toolset_index = Some(index);
                    validate_config_name_collisions(object, index)?;
                }
                Some("mcp_toolset") => {
                    let server = object
                        .get("mcp_server_name")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    if let Some(first) = mcp_toolset_indices.get(server) {
                        return Err(invalid(format!(
                            "tools[{index}] (mcp_toolset mcp_server_name {server:?}) duplicates \
                             tools[{first}] (mcp_toolset mcp_server_name {server:?})"
                        )));
                    }
                    mcp_toolset_indices.insert(server, index);
                    validate_config_name_collisions(object, index)?;
                    validate_mcp_reserved_config_names(object, index, server)?;
                }
                Some("custom") => {
                    let name = object
                        .get("name")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    if !is_valid_custom_tool_name(name) {
                        return Err(invalid(format!(
                            "tools[{index}].name {name:?} must match \
                             {CUSTOM_TOOL_NAME_PATTERN}"
                        )));
                    }
                    if BUILTIN_TOOL_NAMES.contains(&name) {
                        return Err(invalid(format!(
                            "tools[{index}].name {name:?} conflicts with built-in tool {name:?}"
                        )));
                    }
                    if is_delegation_tool_name(name) {
                        return Err(invalid(format!(
                            "tools[{index}].name {name:?} conflicts with reserved coordinator \
                             tool {DELEGATE_TO_AGENT_TOOL:?}"
                        )));
                    }
                    if is_mcp_meta_tool_name(name) {
                        return Err(invalid(format!(
                            "tools[{index}].name {name:?} conflicts with reserved MCP meta tool \
                             {name:?}"
                        )));
                    }
                    if let Some(first) = custom_tool_indices.get(name) {
                        return Err(invalid(format!(
                            "tools[{index}].name {name:?} duplicates tools[{first}].name {name:?}"
                        )));
                    }
                    custom_tool_indices.insert(name, index);
                }
                _ => {}
            }
        }
        Ok(())
    }
}

fn validate_config_name_collisions(
    toolset: &Map<String, Value>,
    tool_index: usize,
) -> Result<(), HarnessError> {
    let Some(configs) = toolset.get("configs").and_then(Value::as_array) else {
        return Ok(());
    };
    let mut seen: HashMap<&str, usize> = HashMap::new();
    for (config_index, config) in configs.iter().enumerate() {
        let Some(name) = config.get("name").and_then(Value::as_str) else {
            continue;
        };
        if let Some(first) = seen.get(name) {
            return Err(invalid(format!(
                "tools[{tool_index}].configs[{config_index}].name {name:?} duplicates \
                 tools[{tool_index}].configs[{first}].name {name:?}"
            )));
        }
        seen.insert(name, config_index);
    }
    Ok(())
}

fn validate_mcp_reserved_config_names(
    toolset: &Map<String, Value>,
    tool_index: usize,
    server: &str,
) -> Result<(), HarnessError> {
    let Some(configs) = toolset.get("configs").and_then(Value::as_array) else {
        return Ok(());
    };
    for (config_index, config) in configs.iter().enumerate() {
        let Some(name) = config.get("name").and_then(Value::as_str) else {
            continue;
        };
        if is_delegation_tool_name(name) {
            return Err(invalid(format!(
                "tools[{tool_index}].configs[{config_index}].name {name:?} for mcp_server_name \
                 {server:?} conflicts with reserved coordinator tool {DELEGATE_TO_AGENT_TOOL:?}"
            )));
        }
        let flattened = format!("{server}_{name}");
        if is_delegation_tool_name(&flattened) {
            return Err(invalid(format!(
                "tools[{tool_index}].configs[{config_index}].name {name:?} for mcp_server_name \
                 {server:?} flattens to {flattened:?}, which conflicts with the reserved \
                 coordinator tool"
            )));
        }
        if is_mcp_meta_tool_name(name) {
            return Err(invalid(format!(
                "tools[{tool_index}].configs[{config_index}].name {name:?} for mcp_server_name \
                 {server:?} conflicts with reserved MCP meta tool {name:?}"
            )));
        }
        if is_mcp_meta_tool_name(&flattened) {
            return Err(invalid(format!(
                "tools[{tool_index}].configs[{config_index}].name {name:?} for mcp_server_name \
                 {server:?} flattens to {flattened:?}, which conflicts with the reserved MCP meta \
                 tool"
            )));
        }
    }
    Ok(())
}

fn invalid(message: String) -> HarnessError {
    HarnessError::InvalidData(message)
}
