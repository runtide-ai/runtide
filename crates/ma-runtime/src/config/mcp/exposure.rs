// SPDX-License-Identifier: Apache-2.0

//! Deployment MCP exposure mode, per-server overrides, and settings rows (ADR 0053 Phase 3).

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use ma_harness::mcp::McpDiscoveryLimits;
use serde_json::{Map, Value, json};

use crate::harness::mcp_cache::canonical_credential_url;

use super::super::ConfigError;
use super::super::env::optional;
use super::super::limits::{
    MAX_MCP_MAX_EAGER_CATALOG_BYTES, MAX_MCP_MAX_EAGER_TOOLS, parse_bounded_positive,
};
use super::super::schema::{SettingSpec, plain};

const DEFAULT_MCP_LOAD_MODE: &str = "auto";
pub(crate) const DEFAULT_MCP_MAX_EAGER_TOOLS: usize = 24;
pub(crate) const DEFAULT_MCP_MAX_EAGER_CATALOG_BYTES: usize = 32_768;
pub(crate) const ENV_MCP_LOAD_MODE: &str = "MA_MCP_LOAD_MODE";
pub(crate) const ENV_MCP_MAX_EAGER_TOOLS: &str = "MA_MCP_MAX_EAGER_TOOLS";
pub(crate) const ENV_MCP_MAX_EAGER_CATALOG_BYTES: &str = "MA_MCP_MAX_EAGER_CATALOG_BYTES";
pub(crate) const ENV_MCP_SERVER_POLICIES_JSON: &str = "MA_MCP_SERVER_POLICIES_JSON";

/// Deployment MCP server exposure mode.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum McpLoadMode {
    /// Eager when the auto group fits both eager thresholds; otherwise deferred.
    #[default]
    Auto,
    /// All enabled tools are eager.
    Essential,
    /// All enabled tools are deferred.
    Discoverable,
}

impl McpLoadMode {
    /// Parses `auto`, `essential`, or `discoverable`.
    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "auto" => Ok(Self::Auto),
            "essential" => Ok(Self::Essential),
            "discoverable" => Ok(Self::Discoverable),
            other => Err(format!(
                "expected auto, essential, or discoverable, got {other:?}"
            )),
        }
    }

    /// Returns the configuration spelling of this mode.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Essential => "essential",
            Self::Discoverable => "discoverable",
        }
    }
}

/// Per-server MCP deployment override keyed by canonical server URL.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct McpServerPolicy {
    /// Optional load-mode override.
    pub load_mode: Option<McpLoadMode>,
    /// Optional discovery tool-count cap override.
    pub max_tools: Option<usize>,
    /// Optional discovery catalog-byte cap override.
    pub max_catalog_bytes: Option<usize>,
    /// Optional discovery cache TTL override in seconds (`0` disables caching).
    pub list_cache_ttl_secs: Option<u64>,
}

impl McpServerPolicy {
    /// Applies this policy's discovery limit overrides to `limits`.
    #[must_use]
    pub fn apply_discovery_limits(&self, mut limits: McpDiscoveryLimits) -> McpDiscoveryLimits {
        if let Some(max_tools) = self.max_tools {
            limits.max_tools = max_tools;
        }
        if let Some(max_catalog_bytes) = self.max_catalog_bytes {
            limits.max_catalog_bytes = max_catalog_bytes;
        }
        limits
    }

    /// Returns this policy's cache TTL override or `default`.
    #[must_use]
    pub fn effective_cache_ttl(&self, default: Duration) -> Duration {
        self.list_cache_ttl_secs
            .map_or(default, Duration::from_secs)
    }
}

/// Deployment MCP exposure configuration and per-server override map.
#[derive(Clone, PartialEq, Eq)]
pub struct McpExposureConfig {
    /// Default server exposure mode.
    pub load_mode: McpLoadMode,
    /// Auto-group eager tool-count threshold.
    pub max_eager_tools: usize,
    /// Auto-group eager catalog-byte threshold.
    pub max_eager_catalog_bytes: usize,
    /// Per-server policy overrides keyed by canonical MCP server URL.
    pub server_policies: BTreeMap<String, McpServerPolicy>,
}

impl Default for McpExposureConfig {
    fn default() -> Self {
        Self {
            load_mode: McpLoadMode::default(),
            max_eager_tools: DEFAULT_MCP_MAX_EAGER_TOOLS,
            max_eager_catalog_bytes: DEFAULT_MCP_MAX_EAGER_CATALOG_BYTES,
            server_policies: BTreeMap::new(),
        }
    }
}

impl fmt::Debug for McpExposureConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("McpExposureConfig")
            .field("load_mode", &self.load_mode)
            .field("max_eager_tools", &self.max_eager_tools)
            .field("max_eager_catalog_bytes", &self.max_eager_catalog_bytes)
            .field("server_policy_count", &self.server_policies.len())
            .finish()
    }
}

impl McpExposureConfig {
    /// Returns the policy override for a canonical MCP server URL.
    #[must_use]
    pub fn server_policy(&self, canonical_url: &str) -> Option<&McpServerPolicy> {
        self.server_policies.get(canonical_url)
    }

    /// Returns the effective load mode for a canonical MCP server URL.
    #[must_use]
    pub fn effective_load_mode(&self, canonical_url: &str) -> McpLoadMode {
        self.server_policy(canonical_url)
            .and_then(|policy| policy.load_mode)
            .unwrap_or(self.load_mode)
    }

    /// Returns effective discovery limits for a canonical MCP server URL.
    #[must_use]
    pub fn effective_discovery_limits(
        &self,
        base: McpDiscoveryLimits,
        canonical_url: &str,
    ) -> McpDiscoveryLimits {
        self.server_policy(canonical_url)
            .map_or(base, |policy| policy.apply_discovery_limits(base))
    }

    /// Returns the effective discovery cache TTL for a canonical MCP server URL.
    #[must_use]
    pub fn effective_cache_ttl(&self, default: Duration, canonical_url: &str) -> Duration {
        self.server_policy(canonical_url)
            .map_or(default, |policy| policy.effective_cache_ttl(default))
    }

    /// Renders configured policies as JSON with URL query strings redacted.
    #[must_use]
    pub fn redacted_policies_json(&self) -> String {
        let mut object = Map::new();
        for (url, policy) in &self.server_policies {
            let mut fields = Map::new();
            if let Some(mode) = policy.load_mode {
                fields.insert(
                    "load_mode".to_owned(),
                    Value::String(mode.as_str().to_owned()),
                );
            }
            if let Some(max_tools) = policy.max_tools {
                fields.insert("max_tools".to_owned(), json!(max_tools));
            }
            if let Some(max_catalog_bytes) = policy.max_catalog_bytes {
                fields.insert("max_catalog_bytes".to_owned(), json!(max_catalog_bytes));
            }
            if let Some(ttl) = policy.list_cache_ttl_secs {
                fields.insert("list_cache_ttl_secs".to_owned(), json!(ttl));
            }
            object.insert(redact_url_query(url), Value::Object(fields));
        }
        Value::Object(object).to_string()
    }
}

pub(crate) fn parse_exposure<F>(lookup: &F) -> Result<McpExposureConfig, ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    let load_mode = match optional(lookup, ENV_MCP_LOAD_MODE) {
        None => {
            McpLoadMode::parse(DEFAULT_MCP_LOAD_MODE).map_err(|reason| ConfigError::Invalid {
                name: ENV_MCP_LOAD_MODE,
                reason,
            })?
        }
        Some(value) => McpLoadMode::parse(&value).map_err(|reason| ConfigError::Invalid {
            name: ENV_MCP_LOAD_MODE,
            reason,
        })?,
    };
    let max_eager_tools = parse_bounded_positive::<usize>(
        ENV_MCP_MAX_EAGER_TOOLS,
        optional(lookup, ENV_MCP_MAX_EAGER_TOOLS),
        DEFAULT_MCP_MAX_EAGER_TOOLS,
        MAX_MCP_MAX_EAGER_TOOLS,
    )?;
    let max_eager_catalog_bytes = parse_bounded_positive::<usize>(
        ENV_MCP_MAX_EAGER_CATALOG_BYTES,
        optional(lookup, ENV_MCP_MAX_EAGER_CATALOG_BYTES),
        DEFAULT_MCP_MAX_EAGER_CATALOG_BYTES,
        MAX_MCP_MAX_EAGER_CATALOG_BYTES,
    )?;
    let server_policies = parse_server_policies(optional(lookup, ENV_MCP_SERVER_POLICIES_JSON))?;
    Ok(McpExposureConfig {
        load_mode,
        max_eager_tools,
        max_eager_catalog_bytes,
        server_policies,
    })
}

fn invalid_policies(reason: impl Into<String>) -> ConfigError {
    ConfigError::Invalid {
        name: ENV_MCP_SERVER_POLICIES_JSON,
        reason: reason.into(),
    }
}

fn parse_server_policies(
    raw: Option<String>,
) -> Result<BTreeMap<String, McpServerPolicy>, ConfigError> {
    let Some(raw) = raw else {
        return Ok(BTreeMap::new());
    };
    let value: Value = serde_json::from_str(&raw).map_err(|_| {
        invalid_policies("expected a JSON object keyed by canonical MCP server URL")
    })?;
    let object = value.as_object().ok_or_else(|| {
        invalid_policies("expected a JSON object keyed by canonical MCP server URL")
    })?;
    let mut policies = BTreeMap::new();
    for (index, (raw_url, raw_policy)) in object.iter().enumerate() {
        let canonical = canonical_credential_url(raw_url).ok_or_else(|| {
            invalid_policies(format!(
                "server policies[{index}] key must be an http or https URL"
            ))
        })?;
        if policies.contains_key(&canonical) {
            return Err(invalid_policies(
                "server policies contain duplicate keys after canonical URL normalization",
            ));
        }
        let policy = parse_server_policy(raw_policy)
            .map_err(|reason| invalid_policies(format!("server policies[{index}]: {reason}")))?;
        policies.insert(canonical, policy);
    }
    Ok(policies)
}

fn parse_server_policy(value: &Value) -> Result<McpServerPolicy, String> {
    let object = value
        .as_object()
        .ok_or_else(|| "policy must be an object".to_owned())?;
    for key in object.keys() {
        if !matches!(
            key.as_str(),
            "load_mode" | "max_tools" | "max_catalog_bytes" | "list_cache_ttl_secs"
        ) {
            return Err(format!("unknown key {key:?}"));
        }
    }
    let load_mode = match object.get("load_mode") {
        None => None,
        Some(Value::String(mode)) => Some(McpLoadMode::parse(mode)?),
        Some(_) => return Err("load_mode must be a string".to_owned()),
    };
    let max_tools = parse_policy_positive(object.get("max_tools"), "max_tools")?;
    let max_catalog_bytes =
        parse_policy_positive(object.get("max_catalog_bytes"), "max_catalog_bytes")?;
    let list_cache_ttl_secs = match object.get("list_cache_ttl_secs") {
        None => None,
        Some(value) => Some(
            value
                .as_u64()
                .ok_or_else(|| "list_cache_ttl_secs must be a non-negative integer".to_owned())?,
        ),
    };
    Ok(McpServerPolicy {
        load_mode,
        max_tools,
        max_catalog_bytes,
        list_cache_ttl_secs,
    })
}

fn parse_policy_positive(value: Option<&Value>, field: &str) -> Result<Option<usize>, String> {
    let Some(value) = value else {
        return Ok(None);
    };
    let raw = value
        .as_u64()
        .filter(|raw| *raw > 0)
        .ok_or_else(|| format!("{field} must be a positive integer"))?;
    let parsed = usize::try_from(raw).map_err(|_| format!("{field} is out of range"))?;
    Ok(Some(parsed))
}

fn redact_url_query(canonical_url: &str) -> String {
    match canonical_url.split_once('?') {
        Some((base, _)) => format!("{base}?<redacted>"),
        None => canonical_url.to_owned(),
    }
}

pub(crate) fn exposure_row_values(config: &McpExposureConfig) -> Vec<(&'static str, String)> {
    vec![
        ("mcp_load_mode", config.load_mode.as_str().to_owned()),
        ("mcp_max_eager_tools", config.max_eager_tools.to_string()),
        (
            "mcp_max_eager_catalog_bytes",
            config.max_eager_catalog_bytes.to_string(),
        ),
        ("mcp_server_policies_json", config.redacted_policies_json()),
    ]
}

pub(crate) const EXPOSURE_SETTINGS: &[SettingSpec] = &[
    plain(
        "mcp_load_mode",
        ENV_MCP_LOAD_MODE,
        "Default MCP exposure mode: auto, essential, or discoverable.",
    ),
    plain(
        "mcp_max_eager_tools",
        ENV_MCP_MAX_EAGER_TOOLS,
        "Auto-group eager MCP tool-count threshold (range 1-1024).",
    ),
    plain(
        "mcp_max_eager_catalog_bytes",
        ENV_MCP_MAX_EAGER_CATALOG_BYTES,
        "Auto-group eager MCP catalog-byte threshold (range 1-16777216).",
    ),
    plain(
        "mcp_server_policies_json",
        ENV_MCP_SERVER_POLICIES_JSON,
        "Per-server MCP policy overrides keyed by canonical server URL.",
    ),
];
