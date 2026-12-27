// SPDX-License-Identifier: Apache-2.0

//! Session create/update request bodies and their validated change sets.

use serde::Deserialize;
use serde_json::{Map, Value};

use crate::error::ApiError;
use crate::resources::{
    validate_agent_mcp_references, validate_async_tools, validate_execution_identity,
    validate_mcp_servers, validate_tools,
};

use super::present::Present;
use super::{
    MAX_INITIAL_EVENTS, SessionResourceParams, invalid, parse_agent_reference, parse_event_params,
    reject_unknown_keys, require_object, validate_metadata_value,
};

/// Request body for creating a session.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateSessionRequest {
    /// Agent reference string or object.
    pub agent: Value,
    /// Environment ID.
    pub environment_id: String,
    /// Optional title.
    #[serde(default)]
    pub title: Option<String>,
    /// Metadata map.
    #[serde(default)]
    pub metadata: Option<Map<String, Value>>,
    /// Initial resources.
    #[serde(default)]
    pub resources: Option<Vec<SessionResourceParams>>,
    /// Vault IDs.
    #[serde(default)]
    pub vault_ids: Option<Vec<String>>,
    /// Initial events (`user.message` / `user.define_outcome`).
    #[serde(default)]
    pub initial_events: Option<Vec<Value>>,
    /// Optional execution identity (`service_account` or `null`).
    #[serde(default)]
    pub execution_identity: Option<Value>,
    /// Optional async tools toggle (`disabled` or `null`; `enabled` is rejected).
    #[serde(default)]
    pub async_tools: Option<Value>,
}

impl CreateSessionRequest {
    /// Validates the create-session request.
    pub fn validate(&self) -> Result<(), ApiError> {
        let _ = parse_agent_reference(&self.agent)?;
        if self.environment_id.is_empty() || self.environment_id.len() > 128 {
            return Err(invalid("environment_id must be 1-128 characters"));
        }
        if let Some(title) = &self.title
            && title.chars().count() > 500
        {
            return Err(invalid("title must be at most 500 characters"));
        }
        if let Some(metadata) = &self.metadata {
            validate_metadata_value(metadata, "metadata", false)?;
        }
        if let Some(resources) = &self.resources {
            for resource in resources {
                resource.validate()?;
            }
        }
        if let Some(vault_ids) = &self.vault_ids {
            for vault_id in vault_ids {
                if vault_id.is_empty() {
                    return Err(invalid("vault_ids entries must not be empty"));
                }
            }
        }
        if let Some(events) = &self.initial_events {
            if events.len() > MAX_INITIAL_EVENTS {
                return Err(invalid(format!(
                    "initial_events must contain at most {MAX_INITIAL_EVENTS} events"
                )));
            }
            for (index, event) in events.iter().enumerate() {
                let parsed = parse_event_params(event, &format!("initial_events[{index}]"))?;
                if !matches!(
                    parsed.event_type.as_str(),
                    "user.message" | "user.define_outcome"
                ) {
                    return Err(invalid(format!(
                        "initial_events[{index}].type {:?} is not supported",
                        parsed.event_type
                    )));
                }
            }
        }
        validate_execution_identity(self.execution_identity.as_ref(), "execution_identity")?;
        validate_async_tools(self.async_tools.as_ref(), "async_tools")?;
        Ok(())
    }
}

/// Request body for updating a session.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateSessionRequest {
    /// New title, or null to clear.
    #[serde(default)]
    pub title: Present<String>,
    /// Metadata patch, or null to clear.
    #[serde(default)]
    pub metadata: Present<Map<String, Value>>,
    /// Vault IDs are reserved and rejected when present.
    #[serde(default)]
    pub vault_ids: Present<Value>,
    /// Mid-session agent tools/mcp_servers update.
    #[serde(default)]
    pub agent: Present<Value>,
    /// Optional execution identity (`service_account` or `null`).
    #[serde(default)]
    pub execution_identity: Present<Value>,
    /// Optional async tools toggle (`disabled` or `null`; `enabled` is rejected).
    #[serde(default)]
    pub async_tools: Present<Value>,
}

/// Validated update-session changes.
#[derive(Debug, Clone, Default)]
pub struct SessionUpdate {
    /// Title update: outer Some means provided, inner None means clear.
    pub title: Option<Option<String>>,
    /// Metadata patch to apply, or clear all when Some(None).
    pub metadata: Option<Option<Map<String, Value>>>,
    /// Replacement tools list.
    pub tools: Option<Vec<Value>>,
    /// Replacement MCP servers list.
    pub mcp_servers: Option<Vec<Value>>,
}

impl UpdateSessionRequest {
    /// Validates and normalizes an update-session request.
    pub fn validate(&self) -> Result<SessionUpdate, ApiError> {
        let mut update = SessionUpdate::default();
        if self.title.present {
            match &self.title.value {
                None => update.title = Some(None),
                Some(text) if !text.is_empty() && text.chars().count() <= 500 => {
                    update.title = Some(Some(text.clone()));
                }
                Some(_) => return Err(invalid("title must be 1-500 characters or null")),
            }
        }
        if self.metadata.present {
            match &self.metadata.value {
                None => update.metadata = Some(None),
                Some(patch) => {
                    validate_metadata_value(patch, "metadata", true)?;
                    update.metadata = Some(Some(patch.clone()));
                }
            }
        }
        if self.vault_ids.present {
            return Err(invalid("vault_ids is not yet supported"));
        }
        if self.agent.present {
            let agent = self
                .agent
                .value
                .as_ref()
                .ok_or_else(|| invalid("agent must be an object"))?;
            let object = require_object(agent, "agent")?;
            reject_unknown_keys(object, &["tools", "mcp_servers"], "agent")?;
            let tools = match object.get("tools") {
                Some(tools) => {
                    let array = tools
                        .as_array()
                        .ok_or_else(|| invalid("agent.tools must be an array"))?;
                    validate_tools(array)?;
                    Some(array)
                }
                None => None,
            };
            let servers = match object.get("mcp_servers") {
                Some(servers) => {
                    let array = servers
                        .as_array()
                        .ok_or_else(|| invalid("agent.mcp_servers must be an array"))?;
                    validate_mcp_servers(array)?;
                    Some(array)
                }
                None => None,
            };
            if let (Some(tools), Some(servers)) = (tools, servers) {
                validate_agent_mcp_references(tools, servers)?;
            }
            if let Some(tools) = tools {
                update.tools = Some(tools.clone());
            }
            if let Some(servers) = servers {
                update.mcp_servers = Some(servers.clone());
            }
        }
        if self.execution_identity.present {
            validate_execution_identity(
                self.execution_identity.value.as_ref(),
                "execution_identity",
            )?;
        }
        if self.async_tools.present {
            validate_async_tools(self.async_tools.value.as_ref(), "async_tools")?;
        }
        Ok(update)
    }
}

/// Request body for rotating a GitHub session resource token.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateSessionResourceRequest {
    /// Replacement authorization token.
    pub authorization_token: String,
}

impl UpdateSessionResourceRequest {
    /// Validates the token rotation request.
    pub fn validate(&self) -> Result<(), ApiError> {
        if self.authorization_token.is_empty() || self.authorization_token.len() > 4096 {
            return Err(invalid("authorization_token must be 1-4096 characters"));
        }
        Ok(())
    }
}
