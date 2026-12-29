// SPDX-License-Identifier: Apache-2.0

//! Typed configuration for MCP allowlist, bounded discovery, caching, and
//! deferred exposure (ADR 0053 Phases 1-3).

pub(super) mod exposure;

use std::time::Duration;

use ma_harness::mcp::McpDiscoveryLimits;

use crate::harness::mcp_cache::DiscoveryCacheConfig;

use super::ConfigError;
use super::check::rows::{SettingRow, UNSET, push_plain};
use super::env::{optional, parse_non_negative, parse_positive};
use super::limits::{
    MAX_MCP_DISCOVERY_TIMEOUT_SECONDS, MAX_MCP_MAX_CATALOG_BYTES, MAX_MCP_MAX_CURSOR_BYTES,
    MAX_MCP_MAX_DESCRIPTION_CHARS, MAX_MCP_MAX_LIST_PAGES, MAX_MCP_MAX_PAGE_RESPONSE_BYTES,
    MAX_MCP_MAX_TOOL_NAME_BYTES, MAX_MCP_MAX_TOOL_SCHEMA_BYTES, MAX_MCP_MAX_TOOLS,
    parse_bounded_positive,
};
use super::load::LoadedConfig;
use super::schema::{SettingSpec, plain};

pub(crate) use self::exposure::{
    DEFAULT_MCP_MAX_EAGER_CATALOG_BYTES, DEFAULT_MCP_MAX_EAGER_TOOLS, EXPOSURE_SETTINGS,
};
pub use self::exposure::{McpExposureConfig, McpLoadMode, McpServerPolicy};

pub(crate) const ENV_MCP_ALLOWED_HOSTS: &str = "MA_MCP_ALLOWED_HOSTS";
pub(crate) const ENV_MCP_DISCOVERY_TIMEOUT_SECONDS: &str = "MA_MCP_DISCOVERY_TIMEOUT_SECONDS";
pub(crate) const ENV_MCP_MAX_LIST_PAGES: &str = "MA_MCP_MAX_LIST_PAGES";
pub(crate) const ENV_MCP_MAX_TOOLS: &str = "MA_MCP_MAX_TOOLS";
pub(crate) const ENV_MCP_MAX_CURSOR_BYTES: &str = "MA_MCP_MAX_CURSOR_BYTES";
pub(crate) const ENV_MCP_MAX_TOOL_NAME_BYTES: &str = "MA_MCP_MAX_TOOL_NAME_BYTES";
pub(crate) const ENV_MCP_MAX_TOOL_SCHEMA_BYTES: &str = "MA_MCP_MAX_TOOL_SCHEMA_BYTES";
pub(crate) const ENV_MCP_MAX_CATALOG_BYTES: &str = "MA_MCP_MAX_CATALOG_BYTES";
pub(crate) const ENV_MCP_MAX_PAGE_RESPONSE_BYTES: &str = "MA_MCP_MAX_PAGE_RESPONSE_BYTES";
pub(crate) const ENV_MCP_MAX_DESCRIPTION_CHARS: &str = "MA_MCP_MAX_DESCRIPTION_CHARS";
pub(crate) const ENV_MCP_LIST_CACHE_TTL_SECONDS: &str = "MA_MCP_LIST_CACHE_TTL_SECONDS";
pub(crate) const ENV_MCP_LIST_CACHE_MAX_BYTES: &str = "MA_MCP_LIST_CACHE_MAX_BYTES";
pub(crate) const ENV_MCP_LIST_CACHE_MAX_ENTRIES: &str = "MA_MCP_LIST_CACHE_MAX_ENTRIES";

const DEFAULT_MCP_DISCOVERY_TIMEOUT_SECONDS: u64 =
    ma_harness::mcp::DEFAULT_MCP_DISCOVERY_TIMEOUT_SECONDS;
const DEFAULT_MCP_MAX_LIST_PAGES: usize = ma_harness::mcp::DEFAULT_MCP_MAX_LIST_PAGES;
const DEFAULT_MCP_MAX_TOOLS: usize = ma_harness::mcp::DEFAULT_MCP_MAX_TOOLS;
const DEFAULT_MCP_MAX_CURSOR_BYTES: usize = ma_harness::mcp::DEFAULT_MCP_MAX_CURSOR_BYTES;
const DEFAULT_MCP_MAX_TOOL_NAME_BYTES: usize = ma_harness::mcp::DEFAULT_MCP_MAX_TOOL_NAME_BYTES;
const DEFAULT_MCP_MAX_TOOL_SCHEMA_BYTES: usize = ma_harness::mcp::DEFAULT_MCP_MAX_TOOL_SCHEMA_BYTES;
const DEFAULT_MCP_MAX_CATALOG_BYTES: usize = ma_harness::mcp::DEFAULT_MCP_MAX_CATALOG_BYTES;
const DEFAULT_MCP_MAX_PAGE_RESPONSE_BYTES: usize =
    ma_harness::mcp::DEFAULT_MCP_MAX_PAGE_RESPONSE_BYTES;
const DEFAULT_MCP_MAX_DESCRIPTION_CHARS: usize = ma_harness::mcp::DEFAULT_MCP_MAX_DESCRIPTION_CHARS;
const DEFAULT_MCP_LIST_CACHE_TTL_SECONDS: u64 =
    crate::harness::mcp_cache::DEFAULT_DISCOVERY_CACHE_TTL_SECONDS;
const DEFAULT_MCP_LIST_CACHE_MAX_BYTES: usize =
    crate::harness::mcp_cache::DEFAULT_DISCOVERY_CACHE_MAX_BYTES;
const DEFAULT_MCP_LIST_CACHE_MAX_ENTRIES: usize =
    crate::harness::mcp_cache::DEFAULT_DISCOVERY_CACHE_MAX_ENTRIES;

/// Grouped MCP runtime configuration: allowlisted hosts, discovery limits, and exposure.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct McpConfig {
    /// Explicitly allowlisted MCP hostnames in production.
    pub allowed_hosts: Vec<String>,
    /// Bounded MCP discovery limits (ADR 0053 Phase 1).
    pub discovery: McpDiscoveryConfig,
    /// Deferred MCP exposure mode and per-server overrides (ADR 0053 Phase 3).
    pub exposure: McpExposureConfig,
}

impl McpConfig {
    pub(super) fn parse<F>(lookup: &F) -> Result<Self, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let allowed_hosts = optional(lookup, ENV_MCP_ALLOWED_HOSTS)
            .map(|value| {
                value
                    .split(',')
                    .map(str::trim)
                    .filter(|host| !host.is_empty())
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        let discovery = parse_discovery(lookup)?;
        let exposure = exposure::parse_exposure(lookup)?;
        Ok(Self {
            allowed_hosts,
            discovery,
            exposure,
        })
    }

    pub(super) fn push_rows(&self, rows: &mut Vec<SettingRow>, loaded: &LoadedConfig) {
        let hosts = if self.allowed_hosts.is_empty() {
            UNSET.to_owned()
        } else {
            self.allowed_hosts.join(",")
        };
        push_plain(rows, loaded, "mcp_allowed_hosts", hosts);
        let mcp = &self.discovery;
        push_plain(
            rows,
            loaded,
            "mcp_discovery_timeout_seconds",
            mcp.timeout_seconds.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "mcp_max_list_pages",
            mcp.max_list_pages.to_string(),
        );
        push_plain(rows, loaded, "mcp_max_tools", mcp.max_tools.to_string());
        push_plain(
            rows,
            loaded,
            "mcp_max_cursor_bytes",
            mcp.max_cursor_bytes.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "mcp_max_tool_name_bytes",
            mcp.max_tool_name_bytes.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "mcp_max_tool_schema_bytes",
            mcp.max_tool_schema_bytes.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "mcp_max_catalog_bytes",
            mcp.max_catalog_bytes.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "mcp_max_page_response_bytes",
            mcp.max_page_response_bytes.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "mcp_max_description_chars",
            mcp.max_description_chars.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "mcp_list_cache_ttl_seconds",
            mcp.list_cache_ttl_seconds.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "mcp_list_cache_max_bytes",
            mcp.list_cache_max_bytes.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "mcp_list_cache_max_entries",
            mcp.list_cache_max_entries.to_string(),
        );
        for (key, value) in exposure::exposure_row_values(&self.exposure) {
            push_plain(rows, loaded, key, value);
        }
    }
}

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

fn parse_discovery<F>(lookup: &F) -> Result<McpDiscoveryConfig, ConfigError>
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

pub(crate) const SETTINGS: &[SettingSpec] = &[
    plain(
        "mcp_allowed_hosts",
        ENV_MCP_ALLOWED_HOSTS,
        "Comma-separated MCP hostnames allowed to resolve privately in production.",
    ),
    plain(
        "mcp_discovery_timeout_seconds",
        ENV_MCP_DISCOVERY_TIMEOUT_SECONDS,
        "Single overall MCP discovery deadline in seconds (range 1-300).",
    ),
    plain(
        "mcp_max_list_pages",
        ENV_MCP_MAX_LIST_PAGES,
        "Maximum MCP tools/list pages per server (range 1-1024).",
    ),
    plain(
        "mcp_max_tools",
        ENV_MCP_MAX_TOOLS,
        "Maximum MCP tools accepted per server (range 1-65536).",
    ),
    plain(
        "mcp_max_cursor_bytes",
        ENV_MCP_MAX_CURSOR_BYTES,
        "Maximum MCP nextCursor size in UTF-8 bytes (range 1-1048576).",
    ),
    plain(
        "mcp_max_tool_name_bytes",
        ENV_MCP_MAX_TOOL_NAME_BYTES,
        "Maximum MCP tool name size in UTF-8 bytes (range 1-4096).",
    ),
    plain(
        "mcp_max_tool_schema_bytes",
        ENV_MCP_MAX_TOOL_SCHEMA_BYTES,
        "Maximum compact MCP tool schema size in bytes (range 1-16777216).",
    ),
    plain(
        "mcp_max_catalog_bytes",
        ENV_MCP_MAX_CATALOG_BYTES,
        "Maximum accumulated MCP catalog size per server (range 1-33554432).",
    ),
    plain(
        "mcp_max_page_response_bytes",
        ENV_MCP_MAX_PAGE_RESPONSE_BYTES,
        "Maximum raw MCP page response size in bytes (range 1-67108864, at least mcp_max_catalog_bytes).",
    ),
    plain(
        "mcp_max_description_chars",
        ENV_MCP_MAX_DESCRIPTION_CHARS,
        "Maximum sanitized MCP description length in characters (range 1-65536).",
    ),
    plain(
        "mcp_list_cache_ttl_seconds",
        ENV_MCP_LIST_CACHE_TTL_SECONDS,
        "Successful MCP discovery cache TTL in seconds (non-negative; 0 disables caching).",
    ),
    plain(
        "mcp_list_cache_max_bytes",
        ENV_MCP_LIST_CACHE_MAX_BYTES,
        "Global MCP discovery cache weight cap in bytes with LRU eviction (positive).",
    ),
    plain(
        "mcp_list_cache_max_entries",
        ENV_MCP_LIST_CACHE_MAX_ENTRIES,
        "Global MCP discovery cache entry cap with LRU eviction (positive).",
    ),
];
