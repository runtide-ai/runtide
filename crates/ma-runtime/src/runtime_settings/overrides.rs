// SPDX-License-Identifier: Apache-2.0

//! Explicit workspace runtime setting overrides and PATCH parsing.

use ma_harness::thinking::ThinkingContentPolicy;
use serde_json::{Map, Value, json};

use crate::config::{
    MAX_HARNESS_MAX_MODEL_ATTEMPTS, MAX_HARNESS_MODEL_TIMEOUT_SECONDS,
    MAX_MCP_DISCOVERY_TIMEOUT_SECONDS, MAX_MCP_MAX_CATALOG_BYTES, MAX_MCP_MAX_CURSOR_BYTES,
    MAX_MCP_MAX_DESCRIPTION_CHARS, MAX_MCP_MAX_EAGER_CATALOG_BYTES, MAX_MCP_MAX_EAGER_TOOLS,
    MAX_MCP_MAX_LIST_PAGES, MAX_MCP_MAX_PAGE_RESPONSE_BYTES, MAX_MCP_MAX_TOOL_NAME_BYTES,
    MAX_MCP_MAX_TOOL_SCHEMA_BYTES, MAX_MCP_MAX_TOOLS, MAX_MULTIAGENT_MAX_CONCURRENT_THREADS,
    MAX_MULTIAGENT_MAX_THREADS_PER_SESSION, MAX_THINKING_CONTENT_MAX_BYTES,
    MAX_WEB_FETCH_MAX_BYTES, MAX_WEB_FETCH_MAX_REDIRECTS, MAX_WEB_TIMEOUT_SECONDS,
    MIN_THINKING_CONTENT_MAX_BYTES, McpLoadMode,
};

use super::{RuntimeSettingsError, insert};

/// Explicit per-key workspace overrides; absent fields follow deployment defaults.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RuntimeSettingsOverrides {
    /// Override for `thinking_content_enabled`.
    pub thinking_content_enabled: Option<bool>,
    /// Override for `thinking_content_max_bytes`.
    pub thinking_content_max_bytes: Option<usize>,
    /// Override for `harness_max_model_attempts`.
    pub harness_max_model_attempts: Option<u32>,
    /// Override for `harness_model_timeout_seconds`.
    pub harness_model_timeout_seconds: Option<u64>,
    /// Override for `multiagent_max_concurrent_threads`.
    pub multiagent_max_concurrent_threads: Option<u32>,
    /// Override for `multiagent_max_threads_per_session`.
    pub multiagent_max_threads_per_session: Option<u32>,
    /// Override for `mcp_discovery_timeout_seconds`.
    pub mcp_discovery_timeout_seconds: Option<u64>,
    /// Override for `mcp_max_list_pages`.
    pub mcp_max_list_pages: Option<usize>,
    /// Override for `mcp_max_tools`.
    pub mcp_max_tools: Option<usize>,
    /// Override for `mcp_max_cursor_bytes`.
    pub mcp_max_cursor_bytes: Option<usize>,
    /// Override for `mcp_max_tool_name_bytes`.
    pub mcp_max_tool_name_bytes: Option<usize>,
    /// Override for `mcp_max_tool_schema_bytes`.
    pub mcp_max_tool_schema_bytes: Option<usize>,
    /// Override for `mcp_max_catalog_bytes`.
    pub mcp_max_catalog_bytes: Option<usize>,
    /// Override for `mcp_max_page_response_bytes`.
    pub mcp_max_page_response_bytes: Option<usize>,
    /// Override for `mcp_max_description_chars`.
    pub mcp_max_description_chars: Option<usize>,
    /// Override for `mcp_load_mode`.
    pub mcp_load_mode: Option<McpLoadMode>,
    /// Override for `mcp_max_eager_tools`.
    pub mcp_max_eager_tools: Option<usize>,
    /// Override for `mcp_max_eager_catalog_bytes`.
    pub mcp_max_eager_catalog_bytes: Option<usize>,
    /// Override for `web_timeout_seconds`.
    pub web_timeout_seconds: Option<u64>,
    /// Override for `web_fetch_max_bytes`.
    pub web_fetch_max_bytes: Option<usize>,
    /// Override for `web_fetch_max_redirects`.
    pub web_fetch_max_redirects: Option<usize>,
}

impl RuntimeSettingsOverrides {
    /// Parses persisted override JSON strictly, rejecting unknown keys, wrong
    /// types, out-of-range values, and null entries.
    pub fn from_stored_json(value: &Value) -> Result<Self, RuntimeSettingsError> {
        let object = value.as_object().ok_or_else(|| {
            RuntimeSettingsError::invalid("runtime settings overrides must be a JSON object")
        })?;
        let mut overrides = Self::default();
        for (key, entry) in object {
            if entry.is_null() {
                return Err(RuntimeSettingsError::invalid(format!(
                    "{key} must not be null in stored overrides"
                )));
            }
            overrides.set(key, entry)?;
        }
        Ok(overrides)
    }

    /// Parses persisted override JSON tolerantly for read paths.
    ///
    /// Unknown keys, null entries, wrong types, and out-of-range values are
    /// dropped with a warning so GET, PATCH, and harness steps continue to
    /// work against rows written by an older or incompatible version.
    pub fn from_stored_json_tolerant(value: &Value) -> Self {
        let Some(object) = value.as_object() else {
            tracing::warn!(
                "stored workspace runtime settings overrides are not a JSON object; ignoring them"
            );
            return Self::default();
        };
        let mut overrides = Self::default();
        for (key, entry) in object {
            if entry.is_null() {
                tracing::warn!(
                    key = %key,
                    "ignoring null stored workspace runtime setting override"
                );
                continue;
            }
            if let Err(error) = overrides.set(key, entry) {
                tracing::warn!(
                    key = %key,
                    %error,
                    "ignoring invalid stored workspace runtime setting override"
                );
            }
        }
        overrides
    }

    /// Applies a PATCH body (`null` clears a key, a valid value sets it) and
    /// returns the resulting overrides.
    pub fn patched(self, patch: &Value) -> Result<Self, RuntimeSettingsError> {
        let object = patch.as_object().ok_or_else(|| {
            RuntimeSettingsError::invalid("runtime settings patch must be a JSON object")
        })?;
        let mut next = self;
        for (key, entry) in object {
            if entry.is_null() {
                next.clear(key)?;
            } else {
                next.set(key, entry)?;
            }
        }
        Ok(next)
    }

    /// Returns whether no overrides are set.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.to_json().as_object().is_some_and(Map::is_empty)
    }

    /// Renders only explicitly overridden keys as a JSON object.
    #[must_use]
    pub fn to_json(&self) -> Value {
        let mut map = Map::new();
        if let Some(value) = self.thinking_content_enabled {
            insert(&mut map, "thinking_content_enabled", json!(value));
        }
        if let Some(value) = self.thinking_content_max_bytes {
            insert(&mut map, "thinking_content_max_bytes", json!(value));
        }
        if let Some(value) = self.harness_max_model_attempts {
            insert(&mut map, "harness_max_model_attempts", json!(value));
        }
        if let Some(value) = self.harness_model_timeout_seconds {
            insert(&mut map, "harness_model_timeout_seconds", json!(value));
        }
        if let Some(value) = self.multiagent_max_concurrent_threads {
            insert(&mut map, "multiagent_max_concurrent_threads", json!(value));
        }
        if let Some(value) = self.multiagent_max_threads_per_session {
            insert(&mut map, "multiagent_max_threads_per_session", json!(value));
        }
        if let Some(value) = self.mcp_discovery_timeout_seconds {
            insert(&mut map, "mcp_discovery_timeout_seconds", json!(value));
        }
        if let Some(value) = self.mcp_max_list_pages {
            insert(&mut map, "mcp_max_list_pages", json!(value));
        }
        if let Some(value) = self.mcp_max_tools {
            insert(&mut map, "mcp_max_tools", json!(value));
        }
        if let Some(value) = self.mcp_max_cursor_bytes {
            insert(&mut map, "mcp_max_cursor_bytes", json!(value));
        }
        if let Some(value) = self.mcp_max_tool_name_bytes {
            insert(&mut map, "mcp_max_tool_name_bytes", json!(value));
        }
        if let Some(value) = self.mcp_max_tool_schema_bytes {
            insert(&mut map, "mcp_max_tool_schema_bytes", json!(value));
        }
        if let Some(value) = self.mcp_max_catalog_bytes {
            insert(&mut map, "mcp_max_catalog_bytes", json!(value));
        }
        if let Some(value) = self.mcp_max_page_response_bytes {
            insert(&mut map, "mcp_max_page_response_bytes", json!(value));
        }
        if let Some(value) = self.mcp_max_description_chars {
            insert(&mut map, "mcp_max_description_chars", json!(value));
        }
        if let Some(value) = self.mcp_load_mode {
            insert(&mut map, "mcp_load_mode", json!(value.as_str()));
        }
        if let Some(value) = self.mcp_max_eager_tools {
            insert(&mut map, "mcp_max_eager_tools", json!(value));
        }
        if let Some(value) = self.mcp_max_eager_catalog_bytes {
            insert(&mut map, "mcp_max_eager_catalog_bytes", json!(value));
        }
        if let Some(value) = self.web_timeout_seconds {
            insert(&mut map, "web_timeout_seconds", json!(value));
        }
        if let Some(value) = self.web_fetch_max_bytes {
            insert(&mut map, "web_fetch_max_bytes", json!(value));
        }
        if let Some(value) = self.web_fetch_max_redirects {
            insert(&mut map, "web_fetch_max_redirects", json!(value));
        }
        Value::Object(map)
    }

    fn set(&mut self, key: &str, value: &Value) -> Result<(), RuntimeSettingsError> {
        match key {
            "thinking_content_enabled" => {
                self.thinking_content_enabled = Some(parse_bool(key, value)?);
            }
            "thinking_content_max_bytes" => {
                self.thinking_content_max_bytes = Some(parse_bounded_usize(
                    key,
                    value,
                    MIN_THINKING_CONTENT_MAX_BYTES,
                    MAX_THINKING_CONTENT_MAX_BYTES,
                )?);
            }
            "harness_max_model_attempts" => {
                self.harness_max_model_attempts = Some(parse_bounded_u32(
                    key,
                    value,
                    1,
                    MAX_HARNESS_MAX_MODEL_ATTEMPTS,
                )?);
            }
            "harness_model_timeout_seconds" => {
                self.harness_model_timeout_seconds = Some(parse_bounded_u64(
                    key,
                    value,
                    1,
                    MAX_HARNESS_MODEL_TIMEOUT_SECONDS,
                )?);
            }
            "multiagent_max_concurrent_threads" => {
                self.multiagent_max_concurrent_threads = Some(parse_bounded_u32(
                    key,
                    value,
                    1,
                    MAX_MULTIAGENT_MAX_CONCURRENT_THREADS,
                )?);
            }
            "multiagent_max_threads_per_session" => {
                self.multiagent_max_threads_per_session = Some(parse_bounded_u32(
                    key,
                    value,
                    1,
                    MAX_MULTIAGENT_MAX_THREADS_PER_SESSION,
                )?);
            }
            "mcp_discovery_timeout_seconds" => {
                self.mcp_discovery_timeout_seconds = Some(parse_bounded_u64(
                    key,
                    value,
                    1,
                    MAX_MCP_DISCOVERY_TIMEOUT_SECONDS,
                )?);
            }
            "mcp_max_list_pages" => {
                self.mcp_max_list_pages =
                    Some(parse_bounded_usize(key, value, 1, MAX_MCP_MAX_LIST_PAGES)?);
            }
            "mcp_max_tools" => {
                self.mcp_max_tools = Some(parse_bounded_usize(key, value, 1, MAX_MCP_MAX_TOOLS)?);
            }
            "mcp_max_cursor_bytes" => {
                self.mcp_max_cursor_bytes = Some(parse_bounded_usize(
                    key,
                    value,
                    1,
                    MAX_MCP_MAX_CURSOR_BYTES,
                )?);
            }
            "mcp_max_tool_name_bytes" => {
                self.mcp_max_tool_name_bytes = Some(parse_bounded_usize(
                    key,
                    value,
                    1,
                    MAX_MCP_MAX_TOOL_NAME_BYTES,
                )?);
            }
            "mcp_max_tool_schema_bytes" => {
                self.mcp_max_tool_schema_bytes = Some(parse_bounded_usize(
                    key,
                    value,
                    1,
                    MAX_MCP_MAX_TOOL_SCHEMA_BYTES,
                )?);
            }
            "mcp_max_catalog_bytes" => {
                self.mcp_max_catalog_bytes = Some(parse_bounded_usize(
                    key,
                    value,
                    1,
                    MAX_MCP_MAX_CATALOG_BYTES,
                )?);
            }
            "mcp_max_page_response_bytes" => {
                self.mcp_max_page_response_bytes = Some(parse_bounded_usize(
                    key,
                    value,
                    1,
                    MAX_MCP_MAX_PAGE_RESPONSE_BYTES,
                )?);
            }
            "mcp_max_description_chars" => {
                self.mcp_max_description_chars = Some(parse_bounded_usize(
                    key,
                    value,
                    1,
                    MAX_MCP_MAX_DESCRIPTION_CHARS,
                )?);
            }
            "mcp_load_mode" => {
                self.mcp_load_mode = Some(parse_load_mode(key, value)?);
            }
            "mcp_max_eager_tools" => {
                self.mcp_max_eager_tools =
                    Some(parse_bounded_usize(key, value, 1, MAX_MCP_MAX_EAGER_TOOLS)?);
            }
            "mcp_max_eager_catalog_bytes" => {
                self.mcp_max_eager_catalog_bytes = Some(parse_bounded_usize(
                    key,
                    value,
                    1,
                    MAX_MCP_MAX_EAGER_CATALOG_BYTES,
                )?);
            }
            "web_timeout_seconds" => {
                self.web_timeout_seconds =
                    Some(parse_bounded_u64(key, value, 1, MAX_WEB_TIMEOUT_SECONDS)?);
            }
            "web_fetch_max_bytes" => {
                self.web_fetch_max_bytes =
                    Some(parse_bounded_usize(key, value, 1, MAX_WEB_FETCH_MAX_BYTES)?);
            }
            "web_fetch_max_redirects" => {
                self.web_fetch_max_redirects = Some(parse_bounded_usize(
                    key,
                    value,
                    0,
                    MAX_WEB_FETCH_MAX_REDIRECTS,
                )?);
            }
            other => return Err(unknown_key(other)),
        }
        Ok(())
    }

    fn clear(&mut self, key: &str) -> Result<(), RuntimeSettingsError> {
        match key {
            "thinking_content_enabled" => self.thinking_content_enabled = None,
            "thinking_content_max_bytes" => self.thinking_content_max_bytes = None,
            "harness_max_model_attempts" => self.harness_max_model_attempts = None,
            "harness_model_timeout_seconds" => self.harness_model_timeout_seconds = None,
            "multiagent_max_concurrent_threads" => self.multiagent_max_concurrent_threads = None,
            "multiagent_max_threads_per_session" => {
                self.multiagent_max_threads_per_session = None;
            }
            "mcp_discovery_timeout_seconds" => self.mcp_discovery_timeout_seconds = None,
            "mcp_max_list_pages" => self.mcp_max_list_pages = None,
            "mcp_max_tools" => self.mcp_max_tools = None,
            "mcp_max_cursor_bytes" => self.mcp_max_cursor_bytes = None,
            "mcp_max_tool_name_bytes" => self.mcp_max_tool_name_bytes = None,
            "mcp_max_tool_schema_bytes" => self.mcp_max_tool_schema_bytes = None,
            "mcp_max_catalog_bytes" => self.mcp_max_catalog_bytes = None,
            "mcp_max_page_response_bytes" => self.mcp_max_page_response_bytes = None,
            "mcp_max_description_chars" => self.mcp_max_description_chars = None,
            "mcp_load_mode" => self.mcp_load_mode = None,
            "mcp_max_eager_tools" => self.mcp_max_eager_tools = None,
            "mcp_max_eager_catalog_bytes" => self.mcp_max_eager_catalog_bytes = None,
            "web_timeout_seconds" => self.web_timeout_seconds = None,
            "web_fetch_max_bytes" => self.web_fetch_max_bytes = None,
            "web_fetch_max_redirects" => self.web_fetch_max_redirects = None,
            other => return Err(unknown_key(other)),
        }
        Ok(())
    }
}

/// Returns the effective thinking-content policy for a workspace against a
/// deployment base policy.
#[must_use]
pub const fn effective_thinking_policy(
    overrides: RuntimeSettingsOverrides,
    base: ThinkingContentPolicy,
) -> ThinkingContentPolicy {
    ThinkingContentPolicy {
        enabled: match overrides.thinking_content_enabled {
            Some(value) => value,
            None => base.enabled,
        },
        max_bytes: match overrides.thinking_content_max_bytes {
            Some(value) => value,
            None => base.max_bytes,
        },
    }
}

fn unknown_key(key: &str) -> RuntimeSettingsError {
    RuntimeSettingsError::invalid(format!("unknown runtime setting {key:?}"))
}

fn parse_bool(key: &str, value: &Value) -> Result<bool, RuntimeSettingsError> {
    value
        .as_bool()
        .ok_or_else(|| RuntimeSettingsError::invalid(format!("{key} must be a boolean")))
}

fn parse_load_mode(key: &str, value: &Value) -> Result<McpLoadMode, RuntimeSettingsError> {
    let raw = value.as_str().ok_or_else(|| {
        RuntimeSettingsError::invalid(format!(
            "{key} must be one of auto, essential, or discoverable"
        ))
    })?;
    McpLoadMode::parse(raw).map_err(|_| {
        RuntimeSettingsError::invalid(format!(
            "{key} must be one of auto, essential, or discoverable"
        ))
    })
}

fn parse_bounded_u64(
    key: &str,
    value: &Value,
    min: u64,
    max: u64,
) -> Result<u64, RuntimeSettingsError> {
    let parsed = value
        .as_u64()
        .ok_or_else(|| RuntimeSettingsError::invalid(format!("{key} must be an integer")))?;
    if parsed < min || parsed > max {
        return Err(RuntimeSettingsError::invalid(format!(
            "{key} must be between {min} and {max}"
        )));
    }
    Ok(parsed)
}

fn parse_bounded_u32(
    key: &str,
    value: &Value,
    min: u32,
    max: u32,
) -> Result<u32, RuntimeSettingsError> {
    let parsed = parse_bounded_u64(key, value, u64::from(min), u64::from(max))?;
    u32::try_from(parsed).map_err(|_| {
        RuntimeSettingsError::invalid(format!("{key} must be between {min} and {max}"))
    })
}

fn parse_bounded_usize(
    key: &str,
    value: &Value,
    min: usize,
    max: usize,
) -> Result<usize, RuntimeSettingsError> {
    let min_u64 = u64::try_from(min).unwrap_or(u64::MAX);
    let max_u64 = u64::try_from(max).unwrap_or(u64::MAX);
    let parsed = parse_bounded_u64(key, value, min_u64, max_u64)?;
    usize::try_from(parsed).map_err(|_| {
        RuntimeSettingsError::invalid(format!("{key} must be between {min} and {max}"))
    })
}
