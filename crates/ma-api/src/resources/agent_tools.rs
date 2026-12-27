// SPDX-License-Identifier: Apache-2.0

//! Validation helpers for agent toolset configuration objects.

use std::collections::HashMap;

use serde_json::{Map, Value};

use super::common::{
    invalid, reject_unknown_keys, require_limited_string, require_non_empty, require_object,
};
use crate::error::ApiError;

use super::agent_tool_web::validate_web_tool_extras;

/// Model-facing built-in tool names granted by `agent_toolset_20260401`.
pub const BUILTIN_TOOL_NAMES: [&str; 8] = [
    "bash",
    "edit",
    "read",
    "write",
    "glob",
    "grep",
    "web_fetch",
    "web_search",
];

/// Reserved server-internal multiagent orchestration tool names (ADR 0072).
pub const RESERVED_ORCHESTRATION_TOOL_NAMES: [&str; 3] =
    ["list_agents", "send_to_agent", "spawn_inline_agent"];

/// Reserved internal MCP discovery meta-tool names (ADR 0053 Phase 3).
pub const MCP_META_TOOL_NAMES: [&str; 2] = ["search_mcp_tools", "select_mcp_tools"];
const CUSTOM_TOOL_NAME_MAX_CHARS: usize = 128;
/// Custom tool name grammar accepted by validation.
pub const CUSTOM_TOOL_NAME_PATTERN: &str = "[A-Za-z0-9_-]{1,128}";

/// Returns whether `name` is reserved for a server-internal multiagent orchestration tool.
#[must_use]
pub fn is_orchestration_tool_name(name: &str) -> bool {
    RESERVED_ORCHESTRATION_TOOL_NAMES.contains(&name)
}

/// Returns whether `name` is reserved for an internal MCP meta-tool.
#[must_use]
pub fn is_mcp_meta_tool_name(name: &str) -> bool {
    MCP_META_TOOL_NAMES.contains(&name)
}

/// Returns whether `name` matches the custom tool name grammar.
pub fn is_valid_custom_tool_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= CUSTOM_TOOL_NAME_MAX_CHARS
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}

/// Rejects duplicate toolsets, duplicate tool names, and names reserved for
/// built-in tools or multiagent orchestration tools.
pub(super) fn validate_tool_collisions(tools: &[Value]) -> Result<(), ApiError> {
    let mut builtin_toolset_index: Option<usize> = None;
    let mut mcp_toolset_indices: HashMap<&str, usize> = HashMap::new();
    let mut custom_tool_indices: HashMap<&str, usize> = HashMap::new();
    for (index, tool) in tools.iter().enumerate() {
        let Some(object) = tool.as_object() else {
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
                let Some(name) = object.get("name").and_then(Value::as_str) else {
                    continue;
                };
                if !is_valid_custom_tool_name(name) {
                    return Err(invalid(format!(
                        "tools[{index}].name {name:?} must match {CUSTOM_TOOL_NAME_PATTERN}"
                    )));
                }
                if BUILTIN_TOOL_NAMES.contains(&name) {
                    return Err(invalid(format!(
                        "tools[{index}].name {name:?} conflicts with built-in tool {name:?}"
                    )));
                }
                if is_orchestration_tool_name(name) {
                    return Err(invalid(format!(
                        "tools[{index}].name {name:?} conflicts with reserved orchestration tool \
                         {name:?}"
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

fn validate_config_name_collisions(
    toolset: &Map<String, Value>,
    tool_index: usize,
) -> Result<(), ApiError> {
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
) -> Result<(), ApiError> {
    let Some(configs) = toolset.get("configs").and_then(Value::as_array) else {
        return Ok(());
    };
    for (config_index, config) in configs.iter().enumerate() {
        let Some(name) = config.get("name").and_then(Value::as_str) else {
            continue;
        };
        if is_orchestration_tool_name(name) {
            return Err(invalid(format!(
                "tools[{tool_index}].configs[{config_index}].name {name:?} for mcp_server_name \
                 {server:?} conflicts with reserved orchestration tool {name:?}"
            )));
        }
        let flattened = format!("{server}_{name}");
        if is_orchestration_tool_name(&flattened) {
            return Err(invalid(format!(
                "tools[{tool_index}].configs[{config_index}].name {name:?} for mcp_server_name \
                 {server:?} flattens to {flattened:?}, which conflicts with a reserved \
                 orchestration tool"
            )));
        }
        if is_mcp_meta_tool_name(name) {
            return Err(invalid(format!(
                "tools[{tool_index}].configs[{config_index}].name {name:?} for mcp_server_name \
                 {server:?} conflicts with reserved MCP meta tool {name:?}"
            )));
        }
        let flattened = format!("{server}_{name}");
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

fn validate_permission_policy(value: &Value, path: &str) -> Result<(), ApiError> {
    if value.is_null() {
        return Ok(());
    }
    let object = require_object(value, path)?;
    let kind = require_non_empty(object, "type", path)?;
    if !matches!(kind.as_str(), "always_allow" | "always_ask") {
        return Err(invalid(format!("{path}.type {kind:?} is not supported")));
    }
    reject_unknown_keys(object, &["type"], path)?;
    Ok(())
}

pub(super) fn validate_tool_default_config(
    object: &Map<String, Value>,
    path: &str,
) -> Result<(), ApiError> {
    if let Some(enabled) = object.get("enabled")
        && !enabled.is_boolean()
        && !enabled.is_null()
    {
        return Err(invalid(format!("{path}.enabled must be a boolean")));
    }
    if let Some(policy) = object.get("permission_policy") {
        validate_permission_policy(policy, &format!("{path}.permission_policy"))?;
    }
    Ok(())
}

pub(super) fn validate_tool_configs(
    object: &Map<String, Value>,
    path: &str,
    builtin_only: bool,
) -> Result<(), ApiError> {
    let Some(configs) = object.get("configs") else {
        return Ok(());
    };
    let array = configs
        .as_array()
        .ok_or_else(|| invalid(format!("{path}.configs must be an array")))?;
    for (index, entry) in array.iter().enumerate() {
        let entry_path = format!("{path}.configs[{index}]");
        let entry_object = require_object(entry, &entry_path)?;
        require_limited_string(entry_object, "name", &entry_path, 128, true)?;
        let name = entry_object
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if builtin_only && !BUILTIN_TOOL_NAMES.contains(&name) {
            return Err(invalid(format!(
                "{entry_path}.name must be a supported built-in tool"
            )));
        }
        let allowed_keys: &[&str] = if builtin_only && name == "web_search" {
            &[
                "name",
                "type",
                "enabled",
                "permission_policy",
                "allowed_domains",
                "blocked_domains",
                "user_location",
            ]
        } else if builtin_only && name == "web_fetch" {
            &[
                "name",
                "type",
                "enabled",
                "permission_policy",
                "allowed_domains",
                "blocked_domains",
                "max_content_tokens",
            ]
        } else if builtin_only {
            &["name", "type", "enabled", "permission_policy"]
        } else {
            &["name", "enabled", "permission_policy"]
        };
        reject_unknown_keys(entry_object, allowed_keys, &entry_path)?;
        if builtin_only
            && let Some(kind) = entry_object.get("type")
            && kind.as_str() != Some(name)
        {
            return Err(invalid(format!(
                "{entry_path}.type must match the config name {name:?}"
            )));
        }
        if let Some(enabled) = entry_object.get("enabled")
            && !enabled.is_boolean()
            && !enabled.is_null()
        {
            return Err(invalid(format!("{entry_path}.enabled must be a boolean")));
        }
        if let Some(policy) = entry_object.get("permission_policy") {
            validate_permission_policy(policy, &format!("{entry_path}.permission_policy"))?;
        }
        if builtin_only && matches!(name, "web_fetch" | "web_search") {
            validate_web_tool_extras(entry_object, &entry_path, name)?;
        }
    }
    Ok(())
}
