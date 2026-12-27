// SPDX-License-Identifier: Apache-2.0

//! Agent reference union parsing for session creation.

use serde_json::{Map, Value};

use crate::error::ApiError;
use crate::resources::{
    normalize_model, validate_agent_mcp_references, validate_mcp_servers, validate_skills,
    validate_tools,
};

use super::{invalid, reject_unknown_keys, require_non_empty};

/// Parsed agent reference used to pin a session snapshot.
#[derive(Debug, Clone)]
pub struct AgentReference {
    /// Agent ID.
    pub id: String,
    /// Optional explicit version.
    pub version: Option<i32>,
    /// Optional `agent_with_overrides` configuration patch.
    pub overrides: Option<Value>,
}

/// Validates and parses the `agent` create-session union.
pub fn parse_agent_reference(value: &Value) -> Result<AgentReference, ApiError> {
    match value {
        Value::String(id) => {
            if id.is_empty() || id.len() > 128 {
                return Err(invalid("agent must be 1-128 characters"));
            }
            Ok(AgentReference {
                id: id.clone(),
                version: None,
                overrides: None,
            })
        }
        Value::Object(object) => {
            let kind = require_non_empty(object, "type", "agent")?;
            if !matches!(kind.as_str(), "agent" | "agent_with_overrides") {
                return Err(invalid(format!("agent.type {kind:?} is not supported")));
            }
            let id = require_non_empty(object, "id", "agent")?;
            if id.len() > 128 {
                return Err(invalid("agent.id must be at most 128 characters"));
            }
            let version = match object.get("version") {
                None => None,
                Some(value) => {
                    let version = value
                        .as_i64()
                        .ok_or_else(|| invalid("agent.version must be an integer"))?;
                    if version < 1 || version > i64::from(i32::MAX) {
                        return Err(invalid("agent.version must be >= 1"));
                    }
                    Some(i32::try_from(version).unwrap_or(i32::MAX))
                }
            };
            if kind == "agent" {
                reject_unknown_keys(object, &["type", "id", "version"], "agent")?;
                return Ok(AgentReference {
                    id,
                    version,
                    overrides: None,
                });
            }
            reject_unknown_keys(
                object,
                &[
                    "type",
                    "id",
                    "version",
                    "model",
                    "system",
                    "tools",
                    "mcp_servers",
                    "skills",
                ],
                "agent",
            )?;
            let mut overrides = Map::new();
            if let Some(model) = object.get("model") {
                overrides.insert("model".to_owned(), normalize_model(model)?);
            }
            if let Some(system) = object.get("system") {
                if !system.is_null() {
                    let text = system
                        .as_str()
                        .ok_or_else(|| invalid("agent.system must be a string or null"))?;
                    if text.len() > 100_000 {
                        return Err(invalid("agent.system must be at most 100000 characters"));
                    }
                }
                overrides.insert("system".to_owned(), system.clone());
            }
            if let Some(tools) = object.get("tools") {
                let array = tools
                    .as_array()
                    .ok_or_else(|| invalid("agent.tools must be an array"))?;
                validate_tools(array)?;
                overrides.insert("tools".to_owned(), tools.clone());
            }
            if let Some(servers) = object.get("mcp_servers") {
                let array = servers
                    .as_array()
                    .ok_or_else(|| invalid("agent.mcp_servers must be an array"))?;
                validate_mcp_servers(array)?;
                overrides.insert("mcp_servers".to_owned(), servers.clone());
            }
            if let Some(skills) = object.get("skills") {
                let array = skills
                    .as_array()
                    .ok_or_else(|| invalid("agent.skills must be an array"))?;
                validate_skills(array)?;
                overrides.insert("skills".to_owned(), skills.clone());
            }
            if let (Some(tools), Some(servers)) = (
                overrides.get("tools").and_then(Value::as_array),
                overrides.get("mcp_servers").and_then(Value::as_array),
            ) {
                validate_agent_mcp_references(tools, servers)?;
            }
            Ok(AgentReference {
                id,
                version,
                overrides: Some(Value::Object(overrides)),
            })
        }
        _ => Err(invalid("agent must be a string or object")),
    }
}
