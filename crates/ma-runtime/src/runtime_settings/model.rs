// SPDX-License-Identifier: Apache-2.0

//! Effective typed workspace runtime settings values.

use std::fmt;

use ma_harness::mcp::{
    DEFAULT_MCP_DISCOVERY_TIMEOUT_SECONDS, DEFAULT_MCP_MAX_CATALOG_BYTES,
    DEFAULT_MCP_MAX_CURSOR_BYTES, DEFAULT_MCP_MAX_DESCRIPTION_CHARS, DEFAULT_MCP_MAX_LIST_PAGES,
    DEFAULT_MCP_MAX_PAGE_RESPONSE_BYTES, DEFAULT_MCP_MAX_TOOL_NAME_BYTES,
    DEFAULT_MCP_MAX_TOOL_SCHEMA_BYTES, DEFAULT_MCP_MAX_TOOLS,
};
use serde_json::{Map, Value, json};

use crate::config::{
    Config, DEFAULT_HARNESS_MAX_MODEL_ATTEMPTS, DEFAULT_HARNESS_MODEL_TIMEOUT_SECONDS,
    DEFAULT_MCP_MAX_EAGER_CATALOG_BYTES, DEFAULT_MCP_MAX_EAGER_TOOLS,
    DEFAULT_MULTIAGENT_MAX_CONCURRENT_THREADS, DEFAULT_MULTIAGENT_MAX_THREADS_PER_SESSION,
    DEFAULT_THINKING_CONTENT_MAX_BYTES, DEFAULT_WEB_FETCH_MAX_BYTES,
    DEFAULT_WEB_FETCH_MAX_REDIRECTS, DEFAULT_WEB_TIMEOUT_SECONDS, MAX_HARNESS_MAX_MODEL_ATTEMPTS,
    MAX_HARNESS_MODEL_TIMEOUT_SECONDS, MAX_MCP_DISCOVERY_TIMEOUT_SECONDS,
    MAX_MCP_MAX_CATALOG_BYTES, MAX_MCP_MAX_CURSOR_BYTES, MAX_MCP_MAX_DESCRIPTION_CHARS,
    MAX_MCP_MAX_EAGER_CATALOG_BYTES, MAX_MCP_MAX_EAGER_TOOLS, MAX_MCP_MAX_LIST_PAGES,
    MAX_MCP_MAX_PAGE_RESPONSE_BYTES, MAX_MCP_MAX_TOOL_NAME_BYTES, MAX_MCP_MAX_TOOL_SCHEMA_BYTES,
    MAX_MCP_MAX_TOOLS, MAX_MULTIAGENT_MAX_CONCURRENT_THREADS,
    MAX_MULTIAGENT_MAX_THREADS_PER_SESSION, MAX_THINKING_CONTENT_MAX_BYTES,
    MAX_WEB_FETCH_MAX_BYTES, MAX_WEB_FETCH_MAX_REDIRECTS, MAX_WEB_TIMEOUT_SECONDS,
    MIN_THINKING_CONTENT_MAX_BYTES, McpLoadMode,
};

use super::overrides::RuntimeSettingsOverrides;
use super::{RuntimeSettingsError, insert};

/// The 21 workspace-overridable runtime settings with effective typed values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeSettings {
    /// Whether the opt-in `runtide.thinking` extension emits events and previews.
    pub thinking_content_enabled: bool,
    /// Maximum UTF-8 bytes persisted/previewed per readable thinking block.
    pub thinking_content_max_bytes: usize,
    /// Maximum model attempts per harness step.
    pub harness_max_model_attempts: u32,
    /// Per-attempt model timeout in seconds.
    pub harness_model_timeout_seconds: u64,
    /// Maximum unsettled active child delegations per multiagent session.
    pub multiagent_max_concurrent_threads: u32,
    /// Maximum total child threads created per multiagent session.
    pub multiagent_max_threads_per_session: u32,
    /// Overall MCP discovery deadline in seconds.
    pub mcp_discovery_timeout_seconds: u64,
    /// Maximum MCP `tools/list` pages per server.
    pub mcp_max_list_pages: usize,
    /// Maximum MCP tools accepted per server.
    pub mcp_max_tools: usize,
    /// Maximum MCP `nextCursor` size in bytes.
    pub mcp_max_cursor_bytes: usize,
    /// Maximum MCP tool name size in bytes.
    pub mcp_max_tool_name_bytes: usize,
    /// Maximum compact MCP tool schema size in bytes.
    pub mcp_max_tool_schema_bytes: usize,
    /// Maximum accumulated MCP catalog size per server in bytes.
    pub mcp_max_catalog_bytes: usize,
    /// Maximum raw MCP page response size in bytes.
    pub mcp_max_page_response_bytes: usize,
    /// Maximum sanitized MCP tool description length in characters.
    pub mcp_max_description_chars: usize,
    /// Default MCP exposure mode.
    pub mcp_load_mode: McpLoadMode,
    /// Auto-group eager MCP tool-count threshold.
    pub mcp_max_eager_tools: usize,
    /// Auto-group eager MCP catalog-byte threshold.
    pub mcp_max_eager_catalog_bytes: usize,
    /// Per-operation web tool timeout in seconds.
    pub web_timeout_seconds: u64,
    /// Maximum response bytes read for one `web_fetch`.
    pub web_fetch_max_bytes: usize,
    /// Maximum redirects followed by one `web_fetch`.
    pub web_fetch_max_redirects: usize,
}

impl Default for RuntimeSettings {
    fn default() -> Self {
        Self {
            thinking_content_enabled: false,
            thinking_content_max_bytes: DEFAULT_THINKING_CONTENT_MAX_BYTES,
            harness_max_model_attempts: DEFAULT_HARNESS_MAX_MODEL_ATTEMPTS,
            harness_model_timeout_seconds: DEFAULT_HARNESS_MODEL_TIMEOUT_SECONDS,
            multiagent_max_concurrent_threads: DEFAULT_MULTIAGENT_MAX_CONCURRENT_THREADS,
            multiagent_max_threads_per_session: DEFAULT_MULTIAGENT_MAX_THREADS_PER_SESSION,
            mcp_discovery_timeout_seconds: DEFAULT_MCP_DISCOVERY_TIMEOUT_SECONDS,
            mcp_max_list_pages: DEFAULT_MCP_MAX_LIST_PAGES,
            mcp_max_tools: DEFAULT_MCP_MAX_TOOLS,
            mcp_max_cursor_bytes: DEFAULT_MCP_MAX_CURSOR_BYTES,
            mcp_max_tool_name_bytes: DEFAULT_MCP_MAX_TOOL_NAME_BYTES,
            mcp_max_tool_schema_bytes: DEFAULT_MCP_MAX_TOOL_SCHEMA_BYTES,
            mcp_max_catalog_bytes: DEFAULT_MCP_MAX_CATALOG_BYTES,
            mcp_max_page_response_bytes: DEFAULT_MCP_MAX_PAGE_RESPONSE_BYTES,
            mcp_max_description_chars: DEFAULT_MCP_MAX_DESCRIPTION_CHARS,
            mcp_load_mode: McpLoadMode::Auto,
            mcp_max_eager_tools: DEFAULT_MCP_MAX_EAGER_TOOLS,
            mcp_max_eager_catalog_bytes: DEFAULT_MCP_MAX_EAGER_CATALOG_BYTES,
            web_timeout_seconds: DEFAULT_WEB_TIMEOUT_SECONDS,
            web_fetch_max_bytes: DEFAULT_WEB_FETCH_MAX_BYTES,
            web_fetch_max_redirects: DEFAULT_WEB_FETCH_MAX_REDIRECTS,
        }
    }
}

impl RuntimeSettings {
    /// Builds deployment defaults from the loaded server configuration.
    #[must_use]
    pub fn from_config(config: &Config) -> Self {
        Self {
            thinking_content_enabled: config.harness.thinking_content_enabled,
            thinking_content_max_bytes: config.harness.thinking_content_max_bytes,
            harness_max_model_attempts: config.harness.max_model_attempts,
            harness_model_timeout_seconds: config.harness.model_timeout_seconds,
            multiagent_max_concurrent_threads: config.multiagent.max_concurrent_threads,
            multiagent_max_threads_per_session: config.multiagent.max_threads_per_session,
            mcp_discovery_timeout_seconds: config.mcp.discovery.timeout_seconds,
            mcp_max_list_pages: config.mcp.discovery.max_list_pages,
            mcp_max_tools: config.mcp.discovery.max_tools,
            mcp_max_cursor_bytes: config.mcp.discovery.max_cursor_bytes,
            mcp_max_tool_name_bytes: config.mcp.discovery.max_tool_name_bytes,
            mcp_max_tool_schema_bytes: config.mcp.discovery.max_tool_schema_bytes,
            mcp_max_catalog_bytes: config.mcp.discovery.max_catalog_bytes,
            mcp_max_page_response_bytes: config.mcp.discovery.max_page_response_bytes,
            mcp_max_description_chars: config.mcp.discovery.max_description_chars,
            mcp_load_mode: config.mcp.exposure.load_mode,
            mcp_max_eager_tools: config.mcp.exposure.max_eager_tools,
            mcp_max_eager_catalog_bytes: config.mcp.exposure.max_eager_catalog_bytes,
            web_timeout_seconds: config.web.timeout_seconds,
            web_fetch_max_bytes: config.web.fetch_max_bytes,
            web_fetch_max_redirects: config.web.fetch_max_redirects,
        }
    }

    /// Validates every field range and cross-field constraint.
    pub fn validate(self) -> Result<Self, RuntimeSettingsError> {
        validate_between(
            "thinking_content_max_bytes",
            self.thinking_content_max_bytes,
            MIN_THINKING_CONTENT_MAX_BYTES,
            MAX_THINKING_CONTENT_MAX_BYTES,
        )?;
        validate_between(
            "harness_max_model_attempts",
            self.harness_max_model_attempts,
            1,
            MAX_HARNESS_MAX_MODEL_ATTEMPTS,
        )?;
        validate_between(
            "harness_model_timeout_seconds",
            self.harness_model_timeout_seconds,
            1,
            MAX_HARNESS_MODEL_TIMEOUT_SECONDS,
        )?;
        validate_between(
            "multiagent_max_concurrent_threads",
            self.multiagent_max_concurrent_threads,
            1,
            MAX_MULTIAGENT_MAX_CONCURRENT_THREADS,
        )?;
        validate_between(
            "multiagent_max_threads_per_session",
            self.multiagent_max_threads_per_session,
            1,
            MAX_MULTIAGENT_MAX_THREADS_PER_SESSION,
        )?;
        validate_between(
            "mcp_discovery_timeout_seconds",
            self.mcp_discovery_timeout_seconds,
            1,
            MAX_MCP_DISCOVERY_TIMEOUT_SECONDS,
        )?;
        validate_between(
            "mcp_max_list_pages",
            self.mcp_max_list_pages,
            1,
            MAX_MCP_MAX_LIST_PAGES,
        )?;
        validate_between("mcp_max_tools", self.mcp_max_tools, 1, MAX_MCP_MAX_TOOLS)?;
        validate_between(
            "mcp_max_cursor_bytes",
            self.mcp_max_cursor_bytes,
            1,
            MAX_MCP_MAX_CURSOR_BYTES,
        )?;
        validate_between(
            "mcp_max_tool_name_bytes",
            self.mcp_max_tool_name_bytes,
            1,
            MAX_MCP_MAX_TOOL_NAME_BYTES,
        )?;
        validate_between(
            "mcp_max_tool_schema_bytes",
            self.mcp_max_tool_schema_bytes,
            1,
            MAX_MCP_MAX_TOOL_SCHEMA_BYTES,
        )?;
        validate_between(
            "mcp_max_catalog_bytes",
            self.mcp_max_catalog_bytes,
            1,
            MAX_MCP_MAX_CATALOG_BYTES,
        )?;
        validate_between(
            "mcp_max_page_response_bytes",
            self.mcp_max_page_response_bytes,
            1,
            MAX_MCP_MAX_PAGE_RESPONSE_BYTES,
        )?;
        validate_between(
            "mcp_max_description_chars",
            self.mcp_max_description_chars,
            1,
            MAX_MCP_MAX_DESCRIPTION_CHARS,
        )?;
        validate_between(
            "mcp_max_eager_tools",
            self.mcp_max_eager_tools,
            1,
            MAX_MCP_MAX_EAGER_TOOLS,
        )?;
        validate_between(
            "mcp_max_eager_catalog_bytes",
            self.mcp_max_eager_catalog_bytes,
            1,
            MAX_MCP_MAX_EAGER_CATALOG_BYTES,
        )?;
        validate_between(
            "web_timeout_seconds",
            self.web_timeout_seconds,
            1,
            MAX_WEB_TIMEOUT_SECONDS,
        )?;
        validate_between(
            "web_fetch_max_bytes",
            self.web_fetch_max_bytes,
            1,
            MAX_WEB_FETCH_MAX_BYTES,
        )?;
        validate_between(
            "web_fetch_max_redirects",
            self.web_fetch_max_redirects,
            0,
            MAX_WEB_FETCH_MAX_REDIRECTS,
        )?;
        if self.mcp_max_page_response_bytes < self.mcp_max_catalog_bytes {
            return Err(RuntimeSettingsError::invalid(format!(
                "mcp_max_page_response_bytes ({}) must be at least mcp_max_catalog_bytes ({})",
                self.mcp_max_page_response_bytes, self.mcp_max_catalog_bytes
            )));
        }
        Ok(self)
    }

    /// Overlays explicit workspace overrides and validates the merged effective values.
    pub fn apply_overrides(
        self,
        overrides: &RuntimeSettingsOverrides,
    ) -> Result<Self, RuntimeSettingsError> {
        let mut effective = self;
        if let Some(value) = overrides.thinking_content_enabled {
            effective.thinking_content_enabled = value;
        }
        if let Some(value) = overrides.thinking_content_max_bytes {
            effective.thinking_content_max_bytes = value;
        }
        if let Some(value) = overrides.harness_max_model_attempts {
            effective.harness_max_model_attempts = value;
        }
        if let Some(value) = overrides.harness_model_timeout_seconds {
            effective.harness_model_timeout_seconds = value;
        }
        if let Some(value) = overrides.multiagent_max_concurrent_threads {
            effective.multiagent_max_concurrent_threads = value;
        }
        if let Some(value) = overrides.multiagent_max_threads_per_session {
            effective.multiagent_max_threads_per_session = value;
        }
        if let Some(value) = overrides.mcp_discovery_timeout_seconds {
            effective.mcp_discovery_timeout_seconds = value;
        }
        if let Some(value) = overrides.mcp_max_list_pages {
            effective.mcp_max_list_pages = value;
        }
        if let Some(value) = overrides.mcp_max_tools {
            effective.mcp_max_tools = value;
        }
        if let Some(value) = overrides.mcp_max_cursor_bytes {
            effective.mcp_max_cursor_bytes = value;
        }
        if let Some(value) = overrides.mcp_max_tool_name_bytes {
            effective.mcp_max_tool_name_bytes = value;
        }
        if let Some(value) = overrides.mcp_max_tool_schema_bytes {
            effective.mcp_max_tool_schema_bytes = value;
        }
        if let Some(value) = overrides.mcp_max_catalog_bytes {
            effective.mcp_max_catalog_bytes = value;
        }
        if let Some(value) = overrides.mcp_max_page_response_bytes {
            effective.mcp_max_page_response_bytes = value;
        }
        if let Some(value) = overrides.mcp_max_description_chars {
            effective.mcp_max_description_chars = value;
        }
        if let Some(value) = overrides.mcp_load_mode {
            effective.mcp_load_mode = value;
        }
        if let Some(value) = overrides.mcp_max_eager_tools {
            effective.mcp_max_eager_tools = value;
        }
        if let Some(value) = overrides.mcp_max_eager_catalog_bytes {
            effective.mcp_max_eager_catalog_bytes = value;
        }
        if let Some(value) = overrides.web_timeout_seconds {
            effective.web_timeout_seconds = value;
        }
        if let Some(value) = overrides.web_fetch_max_bytes {
            effective.web_fetch_max_bytes = value;
        }
        if let Some(value) = overrides.web_fetch_max_redirects {
            effective.web_fetch_max_redirects = value;
        }
        effective.validate()
    }

    /// Renders all 21 effective values as a JSON object.
    #[must_use]
    pub fn to_json(&self) -> Value {
        let mut map = Map::new();
        insert(
            &mut map,
            "thinking_content_enabled",
            json!(self.thinking_content_enabled),
        );
        insert(
            &mut map,
            "thinking_content_max_bytes",
            json!(self.thinking_content_max_bytes),
        );
        insert(
            &mut map,
            "harness_max_model_attempts",
            json!(self.harness_max_model_attempts),
        );
        insert(
            &mut map,
            "harness_model_timeout_seconds",
            json!(self.harness_model_timeout_seconds),
        );
        insert(
            &mut map,
            "multiagent_max_concurrent_threads",
            json!(self.multiagent_max_concurrent_threads),
        );
        insert(
            &mut map,
            "multiagent_max_threads_per_session",
            json!(self.multiagent_max_threads_per_session),
        );
        insert(
            &mut map,
            "mcp_discovery_timeout_seconds",
            json!(self.mcp_discovery_timeout_seconds),
        );
        insert(
            &mut map,
            "mcp_max_list_pages",
            json!(self.mcp_max_list_pages),
        );
        insert(&mut map, "mcp_max_tools", json!(self.mcp_max_tools));
        insert(
            &mut map,
            "mcp_max_cursor_bytes",
            json!(self.mcp_max_cursor_bytes),
        );
        insert(
            &mut map,
            "mcp_max_tool_name_bytes",
            json!(self.mcp_max_tool_name_bytes),
        );
        insert(
            &mut map,
            "mcp_max_tool_schema_bytes",
            json!(self.mcp_max_tool_schema_bytes),
        );
        insert(
            &mut map,
            "mcp_max_catalog_bytes",
            json!(self.mcp_max_catalog_bytes),
        );
        insert(
            &mut map,
            "mcp_max_page_response_bytes",
            json!(self.mcp_max_page_response_bytes),
        );
        insert(
            &mut map,
            "mcp_max_description_chars",
            json!(self.mcp_max_description_chars),
        );
        insert(
            &mut map,
            "mcp_load_mode",
            json!(self.mcp_load_mode.as_str()),
        );
        insert(
            &mut map,
            "mcp_max_eager_tools",
            json!(self.mcp_max_eager_tools),
        );
        insert(
            &mut map,
            "mcp_max_eager_catalog_bytes",
            json!(self.mcp_max_eager_catalog_bytes),
        );
        insert(
            &mut map,
            "web_timeout_seconds",
            json!(self.web_timeout_seconds),
        );
        insert(
            &mut map,
            "web_fetch_max_bytes",
            json!(self.web_fetch_max_bytes),
        );
        insert(
            &mut map,
            "web_fetch_max_redirects",
            json!(self.web_fetch_max_redirects),
        );
        Value::Object(map)
    }
}

fn validate_between<T>(key: &str, value: T, min: T, max: T) -> Result<(), RuntimeSettingsError>
where
    T: PartialOrd + Copy + fmt::Display,
{
    if value < min || value > max {
        return Err(RuntimeSettingsError::invalid(format!(
            "{key} must be between {min} and {max}"
        )));
    }
    Ok(())
}
