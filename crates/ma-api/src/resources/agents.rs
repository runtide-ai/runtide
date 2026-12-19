// SPDX-License-Identifier: Apache-2.0

//! Agent request bodies and validation rules.

use std::collections::HashSet;

use serde::Deserialize;
use serde_json::{Map, Value};

use crate::error::ApiError;
use crate::sessions::Present;

use super::common::{
    deserialize_null_default_string, invalid, reject_unknown_keys, require_limited_string,
    require_non_empty, require_object, validate_metadata,
};

const MAX_AGENT_TOOLS: usize = 128;
const MAX_AGENT_MCP_SERVERS: usize = 20;

/// Normalizes and validates an agent `model` parameter into a model config object.
///
/// `effort` accepts either a bare level string or `{"type": "<level>"}` and is
/// normalized to the object form used by response schemas.
pub fn normalize_model(model: &Value) -> Result<Value, ApiError> {
    if let Some(id) = model.as_str() {
        if id.is_empty() {
            return Err(invalid("model must not be empty"));
        }
        return Ok(serde_json::json!({ "id": id }));
    }
    let object = require_object(model, "model")?;
    reject_unknown_keys(object, &["id", "effort", "speed"], "model")?;
    let id = require_non_empty(object, "id", "model")?;
    let mut normalized = Map::new();
    normalized.insert("id".to_owned(), Value::String(id));
    if let Some(effort) = object.get("effort").filter(|value| !value.is_null()) {
        let level = match effort {
            Value::String(level) => level.clone(),
            Value::Object(effort_object) => {
                reject_unknown_keys(effort_object, &["type"], "model.effort")?;
                require_non_empty(effort_object, "type", "model.effort")?
            }
            _ => {
                return Err(invalid(
                    "model.effort must be a level string or an object with type",
                ));
            }
        };
        if !matches!(level.as_str(), "low" | "medium" | "high" | "xhigh" | "max") {
            return Err(invalid(
                "model.effort must be one of low, medium, high, xhigh, max",
            ));
        }
        normalized.insert("effort".to_owned(), serde_json::json!({ "type": level }));
    }
    if let Some(speed) = object.get("speed").filter(|value| !value.is_null()) {
        let valid = speed
            .as_str()
            .is_some_and(|value| matches!(value, "standard" | "fast"));
        if !valid {
            return Err(invalid("model.speed must be standard or fast"));
        }
        normalized.insert("speed".to_owned(), speed.clone());
    }
    Ok(Value::Object(normalized))
}

/// Validates an agent `model` parameter (string or config object).
pub fn validate_model(model: &Value) -> Result<(), ApiError> {
    normalize_model(model).map(|_| ())
}

fn validate_permission_policy(value: &Value, path: &str) -> Result<(), ApiError> {
    if value.is_null() {
        return Ok(());
    }
    let object = require_object(value, path)?;
    reject_unknown_keys(object, &["type"], path)?;
    let kind = require_non_empty(object, "type", path)?;
    if !matches!(kind.as_str(), "always_allow" | "always_ask") {
        return Err(invalid(format!("{path}.type {kind:?} is not supported")));
    }
    Ok(())
}

fn validate_tool_default_config(object: &Map<String, Value>, path: &str) -> Result<(), ApiError> {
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

fn validate_tool_configs(object: &Map<String, Value>, path: &str) -> Result<(), ApiError> {
    let Some(configs) = object.get("configs") else {
        return Ok(());
    };
    let array = configs
        .as_array()
        .ok_or_else(|| invalid(format!("{path}.configs must be an array")))?;
    for (index, entry) in array.iter().enumerate() {
        let entry_path = format!("{path}.configs[{index}]");
        let entry_object = require_object(entry, &entry_path)?;
        reject_unknown_keys(
            entry_object,
            &["name", "enabled", "permission_policy"],
            &entry_path,
        )?;
        require_limited_string(entry_object, "name", &entry_path, 128, true)?;
        if let Some(enabled) = entry_object.get("enabled")
            && !enabled.is_boolean()
            && !enabled.is_null()
        {
            return Err(invalid(format!("{entry_path}.enabled must be a boolean")));
        }
        if let Some(policy) = entry_object.get("permission_policy") {
            validate_permission_policy(policy, &format!("{entry_path}.permission_policy"))?;
        }
    }
    Ok(())
}

/// Validates the agent `tools` array.
pub fn validate_tools(tools: &[Value]) -> Result<(), ApiError> {
    let mut declared_tools = 0usize;
    for (index, tool) in tools.iter().enumerate() {
        let path = format!("tools[{index}]");
        let object = require_object(tool, &path)?;
        let kind = require_non_empty(object, "type", &path)?;
        match kind.as_str() {
            "agent_toolset_20260401" => {
                reject_unknown_keys(object, &["type", "default_config", "configs"], &path)?;
                if let Some(default_config) = object.get("default_config")
                    && !default_config.is_null()
                {
                    let config_object =
                        require_object(default_config, &format!("{path}.default_config"))?;
                    reject_unknown_keys(
                        config_object,
                        &["enabled", "permission_policy"],
                        &format!("{path}.default_config"),
                    )?;
                    validate_tool_default_config(config_object, &format!("{path}.default_config"))?;
                }
                validate_tool_configs(object, &path)?;
            }
            "mcp_toolset" => {
                reject_unknown_keys(
                    object,
                    &["type", "mcp_server_name", "default_config", "configs"],
                    &path,
                )?;
                require_limited_string(object, "mcp_server_name", &path, 255, true)?;
                if let Some(default_config) = object.get("default_config")
                    && !default_config.is_null()
                {
                    let config_object =
                        require_object(default_config, &format!("{path}.default_config"))?;
                    reject_unknown_keys(
                        config_object,
                        &["enabled", "permission_policy"],
                        &format!("{path}.default_config"),
                    )?;
                    validate_tool_default_config(config_object, &format!("{path}.default_config"))?;
                }
                validate_tool_configs(object, &path)?;
            }
            "custom" => {
                reject_unknown_keys(
                    object,
                    &["type", "name", "description", "input_schema"],
                    &path,
                )?;
                require_limited_string(object, "name", &path, 128, true)?;
                require_limited_string(object, "description", &path, 4096, true)?;
                if !object.get("input_schema").is_some_and(Value::is_object) {
                    return Err(invalid(format!("{path}.input_schema must be an object")));
                }
            }
            other => {
                return Err(invalid(format!("{path}.type {other:?} is not supported")));
            }
        }
        let config_count = object
            .get("configs")
            .and_then(Value::as_array)
            .map_or(0, Vec::len);
        declared_tools += if kind == "custom" {
            1
        } else {
            config_count.max(1)
        };
        if declared_tools > MAX_AGENT_TOOLS {
            return Err(invalid(format!(
                "tools must contain at most {MAX_AGENT_TOOLS} tools across all toolsets"
            )));
        }
    }
    Ok(())
}

/// Validates the agent `mcp_servers` array.
pub fn validate_mcp_servers(servers: &[Value]) -> Result<(), ApiError> {
    if servers.len() > MAX_AGENT_MCP_SERVERS {
        return Err(invalid(format!(
            "mcp_servers must contain at most {MAX_AGENT_MCP_SERVERS} entries"
        )));
    }
    let mut names = HashSet::with_capacity(servers.len());
    for (index, server) in servers.iter().enumerate() {
        let path = format!("mcp_servers[{index}]");
        let object = require_object(server, &path)?;
        reject_unknown_keys(object, &["type", "name", "url"], &path)?;
        let kind = require_non_empty(object, "type", &path)?;
        if kind != "url" {
            return Err(invalid(format!("{path}.type {kind:?} is not supported")));
        }
        require_limited_string(object, "name", &path, 255, true)?;
        require_limited_string(object, "url", &path, 2048, true)?;
        let name = object
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        if !names.insert(name.clone()) {
            return Err(invalid(format!(
                "{path}.name {name:?} must be unique within mcp_servers"
            )));
        }
        let url = object
            .get("url")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !url::Url::parse(url).is_ok_and(|parsed| matches!(parsed.scheme(), "http" | "https")) {
            return Err(invalid(format!("{path}.url must be an http or https URL")));
        }
    }
    Ok(())
}

/// Validates that every MCP server is referenced by an `mcp_toolset` and that
/// every `mcp_toolset` names a declared server.
pub fn validate_agent_mcp_references(tools: &[Value], servers: &[Value]) -> Result<(), ApiError> {
    let server_names: HashSet<&str> = servers
        .iter()
        .filter_map(|server| server.get("name").and_then(Value::as_str))
        .collect();
    let mut referenced: HashSet<&str> = HashSet::new();
    for (index, tool) in tools.iter().enumerate() {
        if tool.get("type").and_then(Value::as_str) != Some("mcp_toolset") {
            continue;
        }
        let name = tool
            .get("mcp_server_name")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !server_names.contains(name) {
            return Err(invalid(format!(
                "tools[{index}].mcp_server_name {name:?} does not match an mcp_servers entry"
            )));
        }
        referenced.insert(name);
    }
    for server in servers {
        if let Some(name) = server.get("name").and_then(Value::as_str)
            && !referenced.contains(name)
        {
            return Err(invalid(format!(
                "mcp server {name:?} must be referenced by an mcp_toolset in tools"
            )));
        }
    }
    Ok(())
}

/// Validates the agent `skills` array.
pub fn validate_skills(skills: &[Value]) -> Result<(), ApiError> {
    for (index, skill) in skills.iter().enumerate() {
        let path = format!("skills[{index}]");
        let object = require_object(skill, &path)?;
        reject_unknown_keys(object, &["type", "skill_id", "version"], &path)?;
        let kind = require_non_empty(object, "type", &path)?;
        if !matches!(kind.as_str(), "anthropic" | "custom") {
            return Err(invalid(format!("{path}.type {kind:?} is not supported")));
        }
        require_limited_string(object, "skill_id", &path, 64, true)?;
        match object.get("version") {
            None | Some(Value::Null) => {}
            Some(Value::String(version))
                if !version.is_empty() && version.chars().count() <= 64 => {}
            Some(_) => {
                return Err(invalid(format!("{path}.version must be 1-64 characters")));
            }
        }
    }
    Ok(())
}

/// Validates the optional agent `multiagent` object.
pub fn validate_multiagent(multiagent: Option<&Value>) -> Result<(), ApiError> {
    let Some(value) = multiagent else {
        return Ok(());
    };
    let object = require_object(value, "multiagent")?;
    reject_unknown_keys(object, &["type", "agents"], "multiagent")?;
    let kind = require_non_empty(object, "type", "multiagent")?;
    if kind != "coordinator" {
        return Err(invalid(format!(
            "multiagent.type {kind:?} is not supported"
        )));
    }
    if let Some(agents) = object.get("agents") {
        let array = agents
            .as_array()
            .ok_or_else(|| invalid("multiagent.agents must be an array"))?;
        if array.is_empty() || array.len() > 20 {
            return Err(invalid("multiagent.agents must contain 1-20 entries"));
        }
        for (index, entry) in array.iter().enumerate() {
            let path = format!("multiagent.agents[{index}]");
            match entry {
                Value::String(id) if !id.is_empty() => {}
                Value::Object(entry_object) => {
                    reject_unknown_keys(entry_object, &["type", "id", "version"], &path)?;
                    let entry_type = require_non_empty(entry_object, "type", &path)?;
                    match entry_type.as_str() {
                        "self" => {
                            if entry_object.len() != 1 {
                                return Err(invalid(format!(
                                    "{path} self entry must only contain type"
                                )));
                            }
                        }
                        "agent" => {
                            require_limited_string(entry_object, "id", &path, 255, true)?;
                            if let Some(version) = entry_object.get("version")
                                && !version.as_u64().is_some_and(|value| value >= 1)
                            {
                                return Err(invalid(format!(
                                    "{path}.version must be a positive integer"
                                )));
                            }
                        }
                        other => {
                            return Err(invalid(format!("{path}.type {other:?} is not supported")));
                        }
                    }
                }
                _ => {
                    return Err(invalid(format!(
                        "{path} must be an agent id or roster entry"
                    )));
                }
            }
        }
    }
    Ok(())
}

/// Request body for creating an agent.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateAgentRequest {
    /// Agent display name.
    pub name: String,
    /// Model identifier or model config object.
    pub model: Value,
    /// Optional description.
    #[serde(default, deserialize_with = "deserialize_null_default_string")]
    pub description: String,
    /// Optional system prompt.
    #[serde(default, deserialize_with = "deserialize_null_default_string")]
    pub system: String,
    /// Tool configuration entries.
    #[serde(default)]
    pub tools: Vec<Value>,
    /// MCP server definitions.
    #[serde(default)]
    pub mcp_servers: Vec<Value>,
    /// Skill references.
    #[serde(default)]
    pub skills: Vec<Value>,
    /// Free-form metadata.
    #[serde(default)]
    pub metadata: Map<String, Value>,
    /// Optional multiagent configuration.
    #[serde(default)]
    pub multiagent: Option<Value>,
}

impl CreateAgentRequest {
    /// Validates this request against the wire contract.
    pub fn validate(&self) -> Result<(), ApiError> {
        let trimmed = self.name.trim();
        if trimmed.is_empty() || trimmed.chars().count() > 256 {
            return Err(invalid("name must be 1-256 characters"));
        }
        if self.description.chars().count() > 2048 {
            return Err(invalid("description must be at most 2048 characters"));
        }
        if self.system.chars().count() > 100_000 {
            return Err(invalid("system must be at most 100000 characters"));
        }
        validate_model(&self.model)?;
        validate_metadata(&self.metadata, "metadata", false)?;
        validate_tools(&self.tools)?;
        validate_mcp_servers(&self.mcp_servers)?;
        validate_agent_mcp_references(&self.tools, &self.mcp_servers)?;
        validate_skills(&self.skills)?;
        validate_multiagent(self.multiagent.as_ref())
    }
}

/// Request body for updating an agent. Omitted fields keep their stored value.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateAgentRequest {
    /// Expected current agent version; rejects stale updates when mismatched.
    #[serde(default)]
    pub version: Option<i64>,
    /// New display name.
    #[serde(default)]
    pub name: Present<String>,
    /// New description; `null` clears.
    #[serde(default)]
    pub description: Present<String>,
    /// New model.
    #[serde(default)]
    pub model: Present<Value>,
    /// New system prompt; `null` clears.
    #[serde(default)]
    pub system: Present<String>,
    /// New tools array; `null` clears.
    #[serde(default)]
    pub tools: Present<Vec<Value>>,
    /// New MCP servers array; `null` clears.
    #[serde(default)]
    pub mcp_servers: Present<Vec<Value>>,
    /// New skills array; `null` clears.
    #[serde(default)]
    pub skills: Present<Vec<Value>>,
    /// Metadata patch; `null` clears all.
    #[serde(default)]
    pub metadata: Present<Map<String, Value>>,
    /// New multiagent configuration; `null` clears.
    #[serde(default)]
    pub multiagent: Present<Value>,
}

impl UpdateAgentRequest {
    /// Validates every provided field.
    pub fn validate(&self) -> Result<(), ApiError> {
        if self.name.present {
            let name = self
                .name
                .value
                .as_deref()
                .ok_or_else(|| invalid("name must be a non-empty string"))?;
            let trimmed = name.trim();
            if trimmed.is_empty() || trimmed.chars().count() > 256 {
                return Err(invalid("name must be 1-256 characters"));
            }
        }
        if self.model.present {
            let model = self
                .model
                .value
                .as_ref()
                .ok_or_else(|| invalid("model must not be null"))?;
            validate_model(model)?;
        }
        if let Some(value) = &self.description.value
            && value.chars().count() > 2048
        {
            return Err(invalid("description must be at most 2048 characters"));
        }
        if let Some(value) = &self.system.value
            && value.chars().count() > 100_000
        {
            return Err(invalid("system must be at most 100000 characters"));
        }
        if let Some(tools) = &self.tools.value {
            validate_tools(tools)?;
        }
        if let Some(servers) = &self.mcp_servers.value {
            validate_mcp_servers(servers)?;
        }
        if let (Some(tools), Some(servers)) = (&self.tools.value, &self.mcp_servers.value) {
            validate_agent_mcp_references(tools, servers)?;
        }
        if let Some(skills) = &self.skills.value {
            validate_skills(skills)?;
        }
        if let Some(metadata) = &self.metadata.value {
            validate_metadata(metadata, "metadata", true)?;
        }
        if let Some(multiagent) = &self.multiagent.value {
            validate_multiagent(Some(multiagent))?;
        }
        Ok(())
    }
}
