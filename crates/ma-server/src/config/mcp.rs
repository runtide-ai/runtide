// SPDX-License-Identifier: Apache-2.0

//! Typed configuration for bounded MCP discovery, caching, and deferred exposure
//! (ADR 0053 Phases 1-3).

mod exposure;

use std::time::Duration;

use ma_harness::mcp::McpDiscoveryLimits;

use crate::harness::mcp_cache::DiscoveryCacheConfig;

use super::env::{optional, parse_non_negative, parse_positive};
use super::limits::parse_bounded_positive;
use super::{
    ConfigError, DEFAULT_MCP_DISCOVERY_TIMEOUT_SECONDS, DEFAULT_MCP_LIST_CACHE_MAX_BYTES,
    DEFAULT_MCP_LIST_CACHE_MAX_ENTRIES, DEFAULT_MCP_LIST_CACHE_TTL_SECONDS,
    DEFAULT_MCP_MAX_CATALOG_BYTES, DEFAULT_MCP_MAX_CURSOR_BYTES, DEFAULT_MCP_MAX_DESCRIPTION_CHARS,
    DEFAULT_MCP_MAX_LIST_PAGES, DEFAULT_MCP_MAX_PAGE_RESPONSE_BYTES,
    DEFAULT_MCP_MAX_TOOL_NAME_BYTES, DEFAULT_MCP_MAX_TOOL_SCHEMA_BYTES, DEFAULT_MCP_MAX_TOOLS,
    ENV_MCP_DISCOVERY_TIMEOUT_SECONDS, ENV_MCP_LIST_CACHE_MAX_BYTES,
    ENV_MCP_LIST_CACHE_MAX_ENTRIES, ENV_MCP_LIST_CACHE_TTL_SECONDS, ENV_MCP_MAX_CATALOG_BYTES,
    ENV_MCP_MAX_CURSOR_BYTES, ENV_MCP_MAX_DESCRIPTION_CHARS, ENV_MCP_MAX_LIST_PAGES,
    ENV_MCP_MAX_PAGE_RESPONSE_BYTES, ENV_MCP_MAX_TOOL_NAME_BYTES, ENV_MCP_MAX_TOOL_SCHEMA_BYTES,
    ENV_MCP_MAX_TOOLS, MAX_MCP_DISCOVERY_TIMEOUT_SECONDS, MAX_MCP_MAX_CATALOG_BYTES,
    MAX_MCP_MAX_CURSOR_BYTES, MAX_MCP_MAX_DESCRIPTION_CHARS, MAX_MCP_MAX_LIST_PAGES,
    MAX_MCP_MAX_PAGE_RESPONSE_BYTES, MAX_MCP_MAX_TOOL_NAME_BYTES, MAX_MCP_MAX_TOOL_SCHEMA_BYTES,
    MAX_MCP_MAX_TOOLS,
};

pub(crate) use self::exposure::{EXPOSURE_SETTINGS, exposure_row_values};
pub use self::exposure::{McpExposureConfig, McpLoadMode, McpServerPolicy};

/// Deployment limits for one MCP tool discovery run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct McpDiscoveryConfig {
    /// Single overall discovery deadline in seconds.
    pub timeout_seconds: u64,
    /// Maximum `tools/list` pages requested per server.
    pub max_list_pages: usize,
    /// Maximum tools accepted per server.
    pub max_tools: usize,
    /// Maximum `nextCursor` size in UTF-8 bytes.
    pub max_cursor_bytes: usize,
    /// Maximum tool name size in UTF-8 bytes.
    pub max_tool_name_bytes: usize,
    /// Maximum compact serialized input-schema size in bytes.
    pub max_tool_schema_bytes: usize,
    /// Maximum accumulated compact catalog size in bytes per server.
    pub max_catalog_bytes: usize,
    /// Maximum raw JSON/SSE page response size in bytes.
    pub max_page_response_bytes: usize,
    /// Maximum sanitized/truncated description length in Unicode scalar values.
    pub max_description_chars: usize,
    /// Successful discovery cache TTL in seconds (`0` disables caching).
    pub list_cache_ttl_seconds: u64,
    /// Global discovery-cache weight cap in bytes; least-recently-used entries are evicted.
    pub list_cache_max_bytes: usize,
    /// Global discovery-cache entry cap; least-recently-used entries are evicted.
    pub list_cache_max_entries: usize,
}

impl Default for McpDiscoveryConfig {
    fn default() -> Self {
        Self {
            timeout_seconds: DEFAULT_MCP_DISCOVERY_TIMEOUT_SECONDS,
            max_list_pages: DEFAULT_MCP_MAX_LIST_PAGES,
            max_tools: DEFAULT_MCP_MAX_TOOLS,
            max_cursor_bytes: DEFAULT_MCP_MAX_CURSOR_BYTES,
            max_tool_name_bytes: DEFAULT_MCP_MAX_TOOL_NAME_BYTES,
            max_tool_schema_bytes: DEFAULT_MCP_MAX_TOOL_SCHEMA_BYTES,
            max_catalog_bytes: DEFAULT_MCP_MAX_CATALOG_BYTES,
            max_page_response_bytes: DEFAULT_MCP_MAX_PAGE_RESPONSE_BYTES,
            max_description_chars: DEFAULT_MCP_MAX_DESCRIPTION_CHARS,
            list_cache_ttl_seconds: DEFAULT_MCP_LIST_CACHE_TTL_SECONDS,
            list_cache_max_bytes: DEFAULT_MCP_LIST_CACHE_MAX_BYTES,
            list_cache_max_entries: DEFAULT_MCP_LIST_CACHE_MAX_ENTRIES,
        }
    }
}

impl McpDiscoveryConfig {
    /// Converts this configuration into the harness discovery limits.
    #[must_use]
    pub const fn limits(self) -> McpDiscoveryLimits {
        McpDiscoveryLimits {
            timeout: Duration::from_secs(self.timeout_seconds),
            max_list_pages: self.max_list_pages,
            max_tools: self.max_tools,
            max_cursor_bytes: self.max_cursor_bytes,
            max_tool_name_bytes: self.max_tool_name_bytes,
            max_tool_schema_bytes: self.max_tool_schema_bytes,
            max_catalog_bytes: self.max_catalog_bytes,
            max_page_response_bytes: self.max_page_response_bytes,
            max_description_chars: self.max_description_chars,
        }
    }

    /// Converts the discovery-cache settings into the harness cache configuration.
    #[must_use]
    pub const fn cache_config(self) -> DiscoveryCacheConfig {
        DiscoveryCacheConfig {
            ttl: Duration::from_secs(self.list_cache_ttl_seconds),
            max_entries: self.list_cache_max_entries,
            max_bytes: self.list_cache_max_bytes,
        }
    }
}

pub(super) fn parse<F>(lookup: &F) -> Result<McpDiscoveryConfig, ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    let timeout_seconds = parse_bounded_positive::<u64>(
        ENV_MCP_DISCOVERY_TIMEOUT_SECONDS,
        optional(lookup, ENV_MCP_DISCOVERY_TIMEOUT_SECONDS),
        DEFAULT_MCP_DISCOVERY_TIMEOUT_SECONDS,
        MAX_MCP_DISCOVERY_TIMEOUT_SECONDS,
    )?;
    let max_list_pages = parse_bounded_positive::<usize>(
        ENV_MCP_MAX_LIST_PAGES,
        optional(lookup, ENV_MCP_MAX_LIST_PAGES),
        DEFAULT_MCP_MAX_LIST_PAGES,
        MAX_MCP_MAX_LIST_PAGES,
    )?;
    let max_tools = parse_bounded_positive::<usize>(
        ENV_MCP_MAX_TOOLS,
        optional(lookup, ENV_MCP_MAX_TOOLS),
        DEFAULT_MCP_MAX_TOOLS,
        MAX_MCP_MAX_TOOLS,
    )?;
    let max_cursor_bytes = parse_bounded_positive::<usize>(
        ENV_MCP_MAX_CURSOR_BYTES,
        optional(lookup, ENV_MCP_MAX_CURSOR_BYTES),
        DEFAULT_MCP_MAX_CURSOR_BYTES,
        MAX_MCP_MAX_CURSOR_BYTES,
    )?;
    let max_tool_name_bytes = parse_bounded_positive::<usize>(
        ENV_MCP_MAX_TOOL_NAME_BYTES,
        optional(lookup, ENV_MCP_MAX_TOOL_NAME_BYTES),
        DEFAULT_MCP_MAX_TOOL_NAME_BYTES,
        MAX_MCP_MAX_TOOL_NAME_BYTES,
    )?;
    let max_tool_schema_bytes = parse_bounded_positive::<usize>(
        ENV_MCP_MAX_TOOL_SCHEMA_BYTES,
        optional(lookup, ENV_MCP_MAX_TOOL_SCHEMA_BYTES),
        DEFAULT_MCP_MAX_TOOL_SCHEMA_BYTES,
        MAX_MCP_MAX_TOOL_SCHEMA_BYTES,
    )?;
    let max_catalog_bytes = parse_bounded_positive::<usize>(
        ENV_MCP_MAX_CATALOG_BYTES,
        optional(lookup, ENV_MCP_MAX_CATALOG_BYTES),
        DEFAULT_MCP_MAX_CATALOG_BYTES,
        MAX_MCP_MAX_CATALOG_BYTES,
    )?;
    let max_page_response_bytes = parse_bounded_positive::<usize>(
        ENV_MCP_MAX_PAGE_RESPONSE_BYTES,
        optional(lookup, ENV_MCP_MAX_PAGE_RESPONSE_BYTES),
        DEFAULT_MCP_MAX_PAGE_RESPONSE_BYTES,
        MAX_MCP_MAX_PAGE_RESPONSE_BYTES,
    )?;
    if max_page_response_bytes < max_catalog_bytes {
        return Err(ConfigError::Invalid {
            name: ENV_MCP_MAX_PAGE_RESPONSE_BYTES,
            reason: format!("must be at least MA_MCP_MAX_CATALOG_BYTES ({max_catalog_bytes})"),
        });
    }
    let max_description_chars = parse_bounded_positive::<usize>(
        ENV_MCP_MAX_DESCRIPTION_CHARS,
        optional(lookup, ENV_MCP_MAX_DESCRIPTION_CHARS),
        DEFAULT_MCP_MAX_DESCRIPTION_CHARS,
        MAX_MCP_MAX_DESCRIPTION_CHARS,
    )?;
    let list_cache_ttl_seconds = parse_non_negative::<u64>(
        ENV_MCP_LIST_CACHE_TTL_SECONDS,
        optional(lookup, ENV_MCP_LIST_CACHE_TTL_SECONDS),
        DEFAULT_MCP_LIST_CACHE_TTL_SECONDS,
    )?;
    let list_cache_max_bytes = parse_positive::<usize>(
        ENV_MCP_LIST_CACHE_MAX_BYTES,
        optional(lookup, ENV_MCP_LIST_CACHE_MAX_BYTES),
        DEFAULT_MCP_LIST_CACHE_MAX_BYTES,
    )?;
    let list_cache_max_entries = parse_positive::<usize>(
        ENV_MCP_LIST_CACHE_MAX_ENTRIES,
        optional(lookup, ENV_MCP_LIST_CACHE_MAX_ENTRIES),
        DEFAULT_MCP_LIST_CACHE_MAX_ENTRIES,
    )?;
    Ok(McpDiscoveryConfig {
        timeout_seconds,
        max_list_pages,
        max_tools,
        max_cursor_bytes,
        max_tool_name_bytes,
        max_tool_schema_bytes,
        max_catalog_bytes,
        max_page_response_bytes,
        max_description_chars,
        list_cache_ttl_seconds,
        list_cache_max_bytes,
        list_cache_max_entries,
    })
}

pub(super) use self::exposure::parse_exposure;
