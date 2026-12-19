// SPDX-License-Identifier: Apache-2.0

//! Wire request types and validation rules for sessions, events, resources, and threads.

use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::error::ApiError;
use crate::resources::{
    normalize_model, validate_agent_mcp_references, validate_mcp_servers, validate_skills,
    validate_tools,
};

/// Maximum metadata pairs on a session.
pub const MAX_SESSION_METADATA_PAIRS: usize = 16;
/// Maximum metadata key length.
pub const MAX_SESSION_METADATA_KEY: usize = 64;
/// Maximum metadata value length.
pub const MAX_SESSION_METADATA_VALUE: usize = 512;
/// Maximum initial events on session creation.
pub const MAX_INITIAL_EVENTS: usize = 50;

fn invalid(message: impl Into<String>) -> ApiError {
    ApiError::InvalidRequest(message.into())
}

fn require_object<'a>(value: &'a Value, path: &str) -> Result<&'a Map<String, Value>, ApiError> {
    value
        .as_object()
        .ok_or_else(|| invalid(format!("{path} must be an object")))
}

fn require_string(
    object: &Map<String, Value>,
    field: &str,
    path: &str,
) -> Result<String, ApiError> {
    object
        .get(field)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| invalid(format!("{path}.{field} must be a string")))
}

fn require_non_empty(
    object: &Map<String, Value>,
    field: &str,
    path: &str,
) -> Result<String, ApiError> {
    let value = require_string(object, field, path)?;
    if value.is_empty() {
        return Err(invalid(format!("{path}.{field} must not be empty")));
    }
    Ok(value)
}

fn reject_unknown_keys(
    object: &Map<String, Value>,
    allowed: &[&str],
    path: &str,
) -> Result<(), ApiError> {
    for key in object.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(invalid(format!("{path}.{key} is not supported")));
        }
    }
    Ok(())
}

fn validate_metadata_value(
    metadata: &Map<String, Value>,
    path: &str,
    allow_null: bool,
) -> Result<(), ApiError> {
    if metadata.len() > MAX_SESSION_METADATA_PAIRS {
        return Err(invalid(format!(
            "{path} must contain at most {MAX_SESSION_METADATA_PAIRS} pairs"
        )));
    }
    for (key, value) in metadata {
        if key.is_empty() || key.chars().count() > MAX_SESSION_METADATA_KEY {
            return Err(invalid(format!(
                "{path} keys must be 1-{MAX_SESSION_METADATA_KEY} characters"
            )));
        }
        match value {
            Value::String(text) if text.chars().count() <= MAX_SESSION_METADATA_VALUE => {}
            Value::Null if allow_null => {}
            _ => {
                return Err(invalid(format!(
                    "{path}.{key} must be a string of at most {MAX_SESSION_METADATA_VALUE} characters"
                )));
            }
        }
    }
    Ok(())
}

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

/// Validated session resource parameters.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionResourceParams {
    /// Resource type: `file`, `memory_store`, or `github_repository`.
    #[serde(rename = "type")]
    pub kind: String,
    /// File ID for `file` resources.
    #[serde(default)]
    pub file_id: Option<String>,
    /// Optional mount path.
    #[serde(default)]
    pub mount_path: Option<String>,
    /// Memory store ID for `memory_store` resources.
    #[serde(default)]
    pub memory_store_id: Option<String>,
    /// Access mode for memory stores.
    #[serde(default)]
    pub access: Option<String>,
    /// Per-attachment instructions for memory stores.
    #[serde(default)]
    pub instructions: Option<String>,
    /// GitHub repository URL.
    #[serde(default)]
    pub url: Option<String>,
    /// Write-only GitHub authorization token.
    #[serde(default)]
    pub authorization_token: Option<String>,
    /// Optional branch or commit checkout.
    #[serde(default)]
    pub checkout: Option<Value>,
}

impl std::fmt::Debug for SessionResourceParams {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SessionResourceParams")
            .field("kind", &self.kind)
            .field("file_id", &self.file_id)
            .field("mount_path", &self.mount_path)
            .field("memory_store_id", &self.memory_store_id)
            .field("access", &self.access)
            .field("instructions", &self.instructions)
            .field("url", &self.url)
            .field(
                "authorization_token",
                &self.authorization_token.as_ref().map(|_| "<redacted>"),
            )
            .field("checkout", &self.checkout)
            .finish()
    }
}

fn validate_mount_path(mount_path: &str) -> Result<(), ApiError> {
    if mount_path.is_empty() || mount_path.chars().count() > 4096 {
        return Err(invalid("mount_path must be 1-4096 characters"));
    }
    if mount_path == "/"
        || !mount_path.starts_with('/')
        || mount_path.ends_with('/')
        || mount_path.contains('\0')
        || mount_path
            .split('/')
            .skip(1)
            .any(|segment| segment.is_empty() || segment.ends_with('.'))
    {
        return Err(invalid(
            "mount_path must be an absolute non-root path without empty, traversal, or trailing-dot segments",
        ));
    }
    Ok(())
}

fn validate_github_url(url: &str) -> Result<(), ApiError> {
    let parsed =
        url::Url::parse(url).map_err(|_| invalid("url must be a valid HTTPS repository URL"))?;
    if parsed.scheme() != "https" {
        return Err(invalid("url must use https"));
    }
    let authority = url
        .split_once("://")
        .map(|(_, rest)| rest)
        .unwrap_or_default();
    if authority.is_empty()
        || authority.starts_with(['/', '?', '#'])
        || parsed.host_str().is_none_or(str::is_empty)
    {
        return Err(invalid("url must include a valid host"));
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(invalid("url must not contain embedded credentials"));
    }
    if parsed.fragment().is_some() {
        return Err(invalid("url must not contain a fragment"));
    }
    Ok(())
}

impl SessionResourceParams {
    /// Validates the resource parameters against its discriminated shape.
    pub fn validate(&self) -> Result<(), ApiError> {
        match self.kind.as_str() {
            "file" => {
                if self.memory_store_id.is_some()
                    || self.access.is_some()
                    || self.instructions.is_some()
                    || self.url.is_some()
                    || self.authorization_token.is_some()
                    || self.checkout.is_some()
                {
                    return Err(invalid("unsupported field for file resource"));
                }
                let file_id = self
                    .file_id
                    .as_deref()
                    .ok_or_else(|| invalid("file_id is required"))?;
                if file_id.is_empty() || file_id.len() > 128 {
                    return Err(invalid("file_id must be 1-128 characters"));
                }
                if let Some(mount_path) = &self.mount_path {
                    validate_mount_path(mount_path)?;
                }
                Ok(())
            }
            "memory_store" => {
                if self.file_id.is_some()
                    || self.mount_path.is_some()
                    || self.url.is_some()
                    || self.authorization_token.is_some()
                    || self.checkout.is_some()
                {
                    return Err(invalid("unsupported field for memory_store resource"));
                }
                let store_id = self
                    .memory_store_id
                    .as_deref()
                    .ok_or_else(|| invalid("memory_store_id is required"))?;
                if store_id.is_empty() {
                    return Err(invalid("memory_store_id must not be empty"));
                }
                if let Some(access) = &self.access
                    && !matches!(access.as_str(), "read_write" | "read_only")
                {
                    return Err(invalid("access must be read_write or read_only"));
                }
                if let Some(instructions) = &self.instructions
                    && instructions.len() > 4096
                {
                    return Err(invalid("instructions must be at most 4096 characters"));
                }
                Ok(())
            }
            "github_repository" => {
                if self.file_id.is_some()
                    || self.memory_store_id.is_some()
                    || self.access.is_some()
                    || self.instructions.is_some()
                {
                    return Err(invalid("unsupported field for github_repository resource"));
                }
                let url = self
                    .url
                    .as_deref()
                    .ok_or_else(|| invalid("url is required"))?;
                if url.is_empty() || url.len() > 2048 {
                    return Err(invalid("url must be 1-2048 characters"));
                }
                validate_github_url(url)?;
                let token = self
                    .authorization_token
                    .as_deref()
                    .ok_or_else(|| invalid("authorization_token is required"))?;
                if token.is_empty() || token.len() > 4096 {
                    return Err(invalid("authorization_token must be 1-4096 characters"));
                }
                if let Some(mount_path) = &self.mount_path {
                    validate_mount_path(mount_path)?;
                }
                if let Some(checkout) = &self.checkout {
                    validate_checkout(checkout)?;
                }
                Ok(())
            }
            other => Err(invalid(format!("resource type {other:?} is not supported"))),
        }
    }
}

fn validate_checkout(checkout: &Value) -> Result<(), ApiError> {
    let object = require_object(checkout, "checkout")?;
    let kind = require_non_empty(object, "type", "checkout")?;
    match kind.as_str() {
        "branch" => {
            reject_unknown_keys(object, &["type", "name"], "checkout")?;
            let name = require_non_empty(object, "name", "checkout")?;
            if name.len() > 255
                || name.starts_with('-')
                || name.ends_with('/')
                || name.ends_with('.')
                || name.contains("..")
                || name.bytes().any(|byte| {
                    !(byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-' | b'/'))
                })
            {
                return Err(invalid("checkout.name must be a valid Git branch name"));
            }
            Ok(())
        }
        "commit" => {
            reject_unknown_keys(object, &["type", "sha"], "checkout")?;
            let sha = require_non_empty(object, "sha", "checkout")?;
            if !(7..=64).contains(&sha.len())
                || !sha
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
            {
                return Err(invalid(
                    "checkout.sha must be 7-64 lowercase hexadecimal characters",
                ));
            }
            Ok(())
        }
        other => Err(invalid(format!("checkout.type {other:?} is not supported"))),
    }
}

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
        Ok(())
    }
}

/// Distinguishes an omitted field from an explicitly provided value (possibly null).
#[derive(Debug, Clone)]
pub struct Present<T> {
    /// Whether the field was present in the JSON body.
    pub present: bool,
    /// Deserialized value; `None` when the field was explicitly null.
    pub value: Option<T>,
}

impl<T> Default for Present<T> {
    fn default() -> Self {
        Self {
            present: false,
            value: None,
        }
    }
}

impl<'de, T> Deserialize<'de> for Present<T>
where
    T: Deserialize<'de>,
{
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = Option::<T>::deserialize(deserializer)?;
        Ok(Self {
            present: true,
            value,
        })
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

/// Request body for sending events to a session.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SendEventsRequest {
    /// Sendable events.
    pub events: Vec<Value>,
}

/// A validated sendable event.
#[derive(Debug, Clone)]
pub struct ParsedEvent {
    /// Optional caller-provided event ID (used for event-level deduplication).
    pub id: Option<String>,
    /// Event type.
    pub event_type: String,
    /// Canonical event params including `type`.
    pub params: Map<String, Value>,
}

/// Validates deployment initial events (`user.message`, `user.define_outcome`,
/// or `system.message`) with the same ordering rules as send-events.
pub fn parse_deployment_initial_events(events: &[Value]) -> Result<Vec<ParsedEvent>, ApiError> {
    if events.is_empty() {
        return Err(invalid("initial_events must contain at least one event"));
    }
    if events.len() > MAX_INITIAL_EVENTS {
        return Err(invalid(format!(
            "initial_events must contain at most {MAX_INITIAL_EVENTS} events"
        )));
    }
    let mut parsed = Vec::with_capacity(events.len());
    for (index, event) in events.iter().enumerate() {
        if event
            .as_object()
            .is_some_and(|object| object.contains_key("id"))
        {
            return Err(invalid(format!(
                "initial_events[{index}].id is not supported"
            )));
        }
        let parsed_event = parse_event_params(event, &format!("initial_events[{index}]"))?;
        if !matches!(
            parsed_event.event_type.as_str(),
            "user.message" | "user.define_outcome" | "system.message"
        ) {
            return Err(invalid(format!(
                "initial_events[{index}].type {:?} is not supported",
                parsed_event.event_type
            )));
        }
        parsed.push(parsed_event);
    }
    let system_indexes: Vec<usize> = parsed
        .iter()
        .enumerate()
        .filter(|(_, event)| event.event_type == "system.message")
        .map(|(index, _)| index)
        .collect();
    if system_indexes.len() > 1 {
        return Err(invalid(
            "at most one system.message event is allowed in initial_events",
        ));
    }
    if let Some(index) = system_indexes.first().copied() {
        if index != parsed.len() - 1 {
            return Err(invalid(
                "system.message must be the final event in initial_events",
            ));
        }
        let preceding = index.checked_sub(1).and_then(|prev| parsed.get(prev));
        if !preceding.is_some_and(|event| event.event_type == "user.message") {
            return Err(invalid(
                "system.message must immediately follow user.message in initial_events",
            ));
        }
    }
    Ok(parsed)
}

/// Validates a send-events batch, including system.message ordering rules.
pub fn parse_send_events(request: &SendEventsRequest) -> Result<Vec<ParsedEvent>, ApiError> {
    if request.events.is_empty() {
        return Err(invalid("events must contain at least one event"));
    }
    let mut parsed = Vec::with_capacity(request.events.len());
    for (index, event) in request.events.iter().enumerate() {
        parsed.push(parse_event_params(event, &format!("events[{index}]"))?);
    }
    let system_indexes: Vec<usize> = parsed
        .iter()
        .enumerate()
        .filter(|(_, event)| event.event_type == "system.message")
        .map(|(index, _)| index)
        .collect();
    if system_indexes.len() > 1 {
        return Err(invalid(
            "at most one system.message event is allowed per request",
        ));
    }
    if let Some(index) = system_indexes.first().copied() {
        if index != parsed.len() - 1 {
            return Err(invalid(
                "system.message must be the final event in the request",
            ));
        }
        let preceding = index.checked_sub(1).and_then(|prev| parsed.get(prev));
        if !preceding.is_some_and(|event| {
            matches!(
                event.event_type.as_str(),
                "user.message" | "user.tool_result" | "user.custom_tool_result"
            )
        }) {
            return Err(invalid(
                "system.message must immediately follow user.message, user.tool_result, or user.custom_tool_result",
            ));
        }
    }
    Ok(parsed)
}

#[allow(clippy::too_many_lines)]
pub(crate) fn parse_event_params(value: &Value, path: &str) -> Result<ParsedEvent, ApiError> {
    let object = require_object(value, path)?;
    let event_type = require_non_empty(object, "type", path)?;
    let id = match object.get("id") {
        None => None,
        Some(Value::String(id)) if !id.is_empty() && id.len() <= 128 => Some(id.clone()),
        Some(_) => return Err(invalid(format!("{path}.id must be 1-128 characters"))),
    };
    let mut canonical = Map::new();
    match event_type.as_str() {
        "user.message" => {
            reject_unknown_keys(object, &["type", "id", "content"], path)?;
            let content = require_content_blocks(object, "content", path, ContentKind::User)?;
            canonical.insert("type".to_owned(), json!("user.message"));
            canonical.insert("content".to_owned(), Value::Array(content));
        }
        "user.interrupt" => {
            reject_unknown_keys(object, &["type", "id", "session_thread_id"], path)?;
            canonical.insert("type".to_owned(), json!("user.interrupt"));
            if let Some(thread) = object.get("session_thread_id") {
                match thread {
                    Value::Null => {}
                    Value::String(id) if !id.is_empty() => {
                        canonical.insert("session_thread_id".to_owned(), Value::String(id.clone()));
                    }
                    _ => {
                        return Err(invalid(format!(
                            "{path}.session_thread_id must be a non-empty string or null"
                        )));
                    }
                }
            }
        }
        "user.tool_confirmation" => {
            reject_unknown_keys(
                object,
                &["type", "id", "tool_use_id", "result", "deny_message"],
                path,
            )?;
            let tool_use_id = require_non_empty(object, "tool_use_id", path)?;
            if tool_use_id.len() > 128 {
                return Err(invalid(format!(
                    "{path}.tool_use_id must be at most 128 characters"
                )));
            }
            let result = require_non_empty(object, "result", path)?;
            if !matches!(result.as_str(), "allow" | "deny") {
                return Err(invalid(format!("{path}.result must be allow or deny")));
            }
            canonical.insert("type".to_owned(), json!("user.tool_confirmation"));
            canonical.insert("tool_use_id".to_owned(), Value::String(tool_use_id));
            canonical.insert("result".to_owned(), Value::String(result.clone()));
            if let Some(message) = object.get("deny_message") {
                match message {
                    Value::Null => {}
                    Value::String(text) => {
                        if result != "deny" {
                            return Err(invalid(format!(
                                "{path}.deny_message is only allowed when result is deny"
                            )));
                        }
                        canonical.insert("deny_message".to_owned(), Value::String(text.clone()));
                    }
                    _ => {
                        return Err(invalid(format!(
                            "{path}.deny_message must be a string or null"
                        )));
                    }
                }
            }
        }
        "user.tool_result" | "user.custom_tool_result" => {
            let id_field = if event_type == "user.tool_result" {
                "tool_use_id"
            } else {
                "custom_tool_use_id"
            };
            reject_unknown_keys(
                object,
                &["type", "id", id_field, "content", "is_error"],
                path,
            )?;
            let use_id = require_non_empty(object, id_field, path)?;
            if use_id.len() > 128 {
                return Err(invalid(format!(
                    "{path}.{id_field} must be at most 128 characters"
                )));
            }
            canonical.insert("type".to_owned(), Value::String(event_type.clone()));
            canonical.insert(id_field.to_owned(), Value::String(use_id));
            if let Some(content) = object.get("content") {
                let blocks = validate_content_blocks_value(
                    content,
                    &format!("{path}.content"),
                    ContentKind::ToolResult,
                )?;
                canonical.insert("content".to_owned(), Value::Array(blocks));
            }
            if let Some(error) = object.get("is_error") {
                match error {
                    Value::Null | Value::Bool(_) => {
                        canonical.insert("is_error".to_owned(), error.clone());
                    }
                    _ => {
                        return Err(invalid(format!(
                            "{path}.is_error must be a boolean or null"
                        )));
                    }
                }
            }
        }
        "user.define_outcome" => {
            reject_unknown_keys(
                object,
                &["type", "id", "description", "rubric", "max_iterations"],
                path,
            )?;
            let description = require_string(object, "description", path)?;
            let rubric = object
                .get("rubric")
                .ok_or_else(|| invalid(format!("{path}.rubric is required")))?;
            validate_rubric(rubric, &format!("{path}.rubric"))?;
            canonical.insert("type".to_owned(), json!("user.define_outcome"));
            canonical.insert("description".to_owned(), Value::String(description));
            canonical.insert("rubric".to_owned(), rubric.clone());
            if let Some(max_iterations) = object.get("max_iterations") {
                match max_iterations {
                    Value::Null => {}
                    Value::Number(number) => {
                        let Some(value) = number.as_i64() else {
                            return Err(invalid(format!(
                                "{path}.max_iterations must be an integer"
                            )));
                        };
                        if !(1..=20).contains(&value) {
                            return Err(invalid(format!("{path}.max_iterations must be 1-20")));
                        }
                        canonical.insert("max_iterations".to_owned(), Value::Number(value.into()));
                    }
                    _ => {
                        return Err(invalid(format!(
                            "{path}.max_iterations must be an integer or null"
                        )));
                    }
                }
            }
        }
        "system.message" => {
            reject_unknown_keys(object, &["type", "id", "content"], path)?;
            let content = require_content_blocks(object, "content", path, ContentKind::System)?;
            canonical.insert("type".to_owned(), json!("system.message"));
            canonical.insert("content".to_owned(), Value::Array(content));
        }
        other => {
            return Err(invalid(format!("event type {other:?} is not sendable")));
        }
    }
    Ok(ParsedEvent {
        id,
        event_type,
        params: canonical,
    })
}

fn require_content_blocks(
    object: &Map<String, Value>,
    field: &str,
    path: &str,
    kind: ContentKind,
) -> Result<Vec<Value>, ApiError> {
    let content = object
        .get(field)
        .ok_or_else(|| invalid(format!("{path}.{field} is required")))?;
    validate_content_blocks_value(content, &format!("{path}.{field}"), kind)
}

#[derive(Debug, Clone, Copy)]
enum ContentKind {
    User,
    ToolResult,
    System,
    TextOnly,
}

fn validate_content_blocks_value(
    value: &Value,
    path: &str,
    kind: ContentKind,
) -> Result<Vec<Value>, ApiError> {
    let array = value
        .as_array()
        .ok_or_else(|| invalid(format!("{path} must be an array")))?;
    for (index, block) in array.iter().enumerate() {
        validate_content_block(block, &format!("{path}[{index}]"), kind)?;
    }
    Ok(array.clone())
}

fn validate_content_block(block: &Value, path: &str, kind: ContentKind) -> Result<(), ApiError> {
    let object = require_object(block, path)?;
    let block_type = require_non_empty(object, "type", path)?;
    match (kind, block_type.as_str()) {
        (ContentKind::User, "text")
        | (ContentKind::ToolResult, "text")
        | (ContentKind::System, "text")
        | (ContentKind::TextOnly, "text") => {
            reject_unknown_keys(object, &["type", "text"], path)?;
            let text = require_string(object, "text", path)?;
            if text.is_empty() {
                return Err(invalid(format!("{path}.text must not be empty")));
            }
        }
        (ContentKind::User, "image") | (ContentKind::ToolResult, "image") => {
            reject_unknown_keys(object, &["type", "source"], path)?;
            validate_source(
                object
                    .get("source")
                    .ok_or_else(|| invalid(format!("{path}.source is required")))?,
                &format!("{path}.source"),
                false,
            )?;
        }
        (ContentKind::User, "document") | (ContentKind::ToolResult, "document") => {
            reject_unknown_keys(object, &["type", "source", "title", "context"], path)?;
            validate_source(
                object
                    .get("source")
                    .ok_or_else(|| invalid(format!("{path}.source is required")))?,
                &format!("{path}.source"),
                true,
            )?;
            for field in ["title", "context"] {
                if let Some(value) = object.get(field)
                    && !value.is_string()
                    && !value.is_null()
                {
                    return Err(invalid(format!("{path}.{field} must be a string or null")));
                }
            }
        }
        (ContentKind::User, "redacted") => {
            reject_unknown_keys(object, &["type"], path)?;
        }
        (ContentKind::ToolResult, "search_result") => {
            reject_unknown_keys(
                object,
                &["type", "citations", "content", "source", "title"],
                path,
            )?;
            let citations = object
                .get("citations")
                .ok_or_else(|| invalid(format!("{path}.citations is required")))?;
            let citations = require_object(citations, &format!("{path}.citations"))?;
            reject_unknown_keys(citations, &["enabled"], &format!("{path}.citations"))?;
            if !citations.get("enabled").is_some_and(Value::is_boolean) {
                return Err(invalid(format!(
                    "{path}.citations.enabled must be a boolean"
                )));
            }
            require_non_empty(object, "source", path)?;
            require_non_empty(object, "title", path)?;
            let content = object
                .get("content")
                .ok_or_else(|| invalid(format!("{path}.content is required")))?;
            validate_content_blocks_value(
                content,
                &format!("{path}.content"),
                ContentKind::TextOnly,
            )?;
        }
        (_, other) => {
            return Err(invalid(format!("{path}.type {other:?} is not supported")));
        }
    }
    Ok(())
}

fn validate_source(value: &Value, path: &str, allow_text: bool) -> Result<(), ApiError> {
    let object = require_object(value, path)?;
    let kind = require_non_empty(object, "type", path)?;
    match kind.as_str() {
        "base64" => {
            reject_unknown_keys(object, &["type", "data", "media_type"], path)?;
            let _ = require_string(object, "data", path)?;
            let media_type = require_non_empty(object, "media_type", path)?;
            if media_type.len() > 255 {
                return Err(invalid(format!("{path}.media_type is too long")));
            }
        }
        "url" => {
            reject_unknown_keys(object, &["type", "url"], path)?;
            let _ = require_non_empty(object, "url", path)?;
        }
        "file" => {
            reject_unknown_keys(object, &["type", "file_id"], path)?;
            let _ = require_non_empty(object, "file_id", path)?;
        }
        "text" if allow_text => {
            reject_unknown_keys(object, &["type", "data", "media_type"], path)?;
            let _ = require_string(object, "data", path)?;
            let media_type = require_non_empty(object, "media_type", path)?;
            if media_type != "text/plain" {
                return Err(invalid(format!(
                    "{path}.media_type must be text/plain for text sources"
                )));
            }
        }
        other => {
            return Err(invalid(format!("{path}.type {other:?} is not supported")));
        }
    }
    Ok(())
}

fn validate_rubric(value: &Value, path: &str) -> Result<(), ApiError> {
    let object = require_object(value, path)?;
    let kind = require_non_empty(object, "type", path)?;
    match kind.as_str() {
        "text" => {
            reject_unknown_keys(object, &["type", "content"], path)?;
            let content = require_string(object, "content", path)?;
            if content.len() > 262_144 {
                return Err(invalid(format!(
                    "{path}.content must be at most 262144 characters"
                )));
            }
        }
        "file" => {
            reject_unknown_keys(object, &["type", "file_id"], path)?;
            let _ = require_non_empty(object, "file_id", path)?;
        }
        other => {
            return Err(invalid(format!("{path}.type {other:?} is not supported")));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn agent_reference_accepts_short_and_override_forms() {
        assert_eq!(
            parse_agent_reference(&json!("agent_1")).expect("short").id,
            "agent_1"
        );
        let parsed = parse_agent_reference(&json!({
            "type": "agent_with_overrides",
            "id": "agent_1",
            "version": 2,
            "system": null
        }))
        .expect("override");
        assert_eq!(parsed.version, Some(2));
        assert!(parsed.overrides.is_some());
    }

    #[test]
    fn event_batch_enforces_system_message_rules() {
        let request = SendEventsRequest {
            events: vec![
                json!({"type": "user.message", "content": [{"type": "text", "text": "hi"}]}),
                json!({"type": "system.message", "content": [{"type": "text", "text": "ctx"}]}),
            ],
        };
        assert!(parse_send_events(&request).is_ok());
        let bad = SendEventsRequest {
            events: vec![
                json!({"type": "system.message", "content": [{"type": "text", "text": "ctx"}]}),
                json!({"type": "user.message", "content": [{"type": "text", "text": "hi"}]}),
            ],
        };
        assert!(parse_send_events(&bad).is_err());
    }

    #[test]
    fn lifecycle_events_are_not_sendable() {
        let request = SendEventsRequest {
            events: vec![json!({"type": "session.status_running"})],
        };
        assert!(parse_send_events(&request).is_err());
    }

    #[test]
    fn github_url_requires_https_host_and_no_credentials() {
        for valid in [
            "https://github.com/example/repo.git",
            "https://github.enterprise.example/team/repo",
        ] {
            assert!(validate_github_url(valid).is_ok(), "{valid}");
        }
        for invalid_url in [
            "http://github.com/example/repo.git",
            "ssh://git@github.com/example/repo.git",
            "git://github.com/example/repo.git",
            "git@github.com:example/repo.git",
            "https://user:token@github.com/example/repo.git",
            "https://github.com/example/repo.git#main",
            "https:///example/repo.git",
            "https://",
            "not a url",
        ] {
            assert!(
                validate_github_url(invalid_url).is_err(),
                "{invalid_url} should be rejected"
            );
        }
        let resource = serde_json::from_value::<SessionResourceParams>(json!({
            "type": "github_repository",
            "url": "http://github.com/example/repo.git",
            "authorization_token": "ghp_token"
        }))
        .expect("shape");
        assert!(resource.validate().is_err());
    }

    #[test]
    fn resource_validation_is_discriminated() {
        let file = serde_json::from_value::<SessionResourceParams>(json!({
            "type": "file",
            "file_id": "file_1"
        }))
        .expect("file");
        assert!(file.validate().is_ok());
        let bad = serde_json::from_value::<SessionResourceParams>(json!({
            "type": "file",
            "file_id": "file_1",
            "url": "https://example.com"
        }))
        .expect("shape");
        assert!(bad.validate().is_err());
        for mount_path in [".", "..", "/workspace/repo.", "/workspace/..."] {
            let resource = serde_json::from_value::<SessionResourceParams>(json!({
                "type": "file",
                "file_id": "file_1",
                "mount_path": mount_path
            }))
            .expect("shape");
            assert!(resource.validate().is_err(), "{mount_path}");
        }
    }

    #[test]
    fn session_title_and_metadata_counts_are_characters() {
        let request: CreateSessionRequest = serde_json::from_value(json!({
            "agent": "agent_1",
            "environment_id": "env_1",
            "title": "é".repeat(500),
            "metadata": {"k".repeat(64): "é".repeat(512)}
        }))
        .expect("deserialize");
        assert!(request.validate().is_ok());
        let request: CreateSessionRequest = serde_json::from_value(json!({
            "agent": "agent_1",
            "environment_id": "env_1",
            "title": "é".repeat(501)
        }))
        .expect("deserialize");
        assert!(request.validate().is_err());
        let request: UpdateSessionRequest = serde_json::from_value(json!({
            "title": "é".repeat(500)
        }))
        .expect("deserialize");
        assert!(request.validate().is_ok());
        let request: UpdateSessionRequest = serde_json::from_value(json!({
            "metadata": {"k".repeat(65): "v"}
        }))
        .expect("deserialize");
        assert!(request.validate().is_err());
        let request: UpdateSessionRequest = serde_json::from_value(json!({
            "metadata": {"k": "é".repeat(513)}
        }))
        .expect("deserialize");
        assert!(request.validate().is_err());
    }

    #[test]
    fn agent_override_rejects_dangling_mcp_references() {
        assert!(
            parse_agent_reference(&json!({
                "type": "agent_with_overrides",
                "id": "agent_1",
                "tools": [{"type": "mcp_toolset", "mcp_server_name": "missing"}],
                "mcp_servers": []
            }))
            .is_err()
        );
        let request: UpdateSessionRequest = serde_json::from_value(json!({
            "agent": {
                "tools": [{"type": "mcp_toolset", "mcp_server_name": "missing"}],
                "mcp_servers": []
            }
        }))
        .expect("deserialize");
        assert!(request.validate().is_err());
    }
}
