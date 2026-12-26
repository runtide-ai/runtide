// SPDX-License-Identifier: Apache-2.0

//! Controlled server-side execution for the `web_fetch` and `web_search` built-in tools.

use std::time::Duration;

use serde_json::{Value, json};

use crate::config::{Config, WebConfig};
use crate::runtime_settings::RuntimeSettingsOverrides;

mod fetch;
mod outbound;
mod search;

const MAX_FETCH_REDIRECTS: usize = 10;

/// Official-compatible error code for a failed web tool call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WebToolErrorCode {
    /// Tool input was missing or malformed.
    InvalidToolInput,
    /// Fetch URL exceeded the maximum length.
    UrlTooLong,
    /// Target URL or resolved address violates outbound policy.
    UrlNotAllowed,
    /// Upstream could not be reached or returned an error status.
    UrlNotAccessible,
    /// Response content type is not text-like.
    UnsupportedContentType,
    /// Upstream rate limited the request.
    TooManyRequests,
    /// Web tools or backend are unavailable.
    Unavailable,
    /// Search query exceeded the maximum length.
    QueryTooLong,
    /// Search response exceeded the size limit.
    RequestTooLarge,
}

impl WebToolErrorCode {
    /// Stable wire spelling used in typed tool error results.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InvalidToolInput => "invalid_tool_input",
            Self::UrlTooLong => "url_too_long",
            Self::UrlNotAllowed => "url_not_allowed",
            Self::UrlNotAccessible => "url_not_accessible",
            Self::UnsupportedContentType => "unsupported_content_type",
            Self::TooManyRequests => "too_many_requests",
            Self::Unavailable => "unavailable",
            Self::QueryTooLong => "query_too_long",
            Self::RequestTooLarge => "request_too_large",
        }
    }
}

/// Typed failure for a web tool call, without credentials or raw upstream bodies.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{}: {}", .code.as_str(), .message)]
pub struct WebToolError {
    /// Official-compatible error code.
    pub code: WebToolErrorCode,
    /// Operator- and model-safe message.
    pub message: String,
}

impl WebToolError {
    /// Creates a typed web tool error.
    #[must_use]
    pub fn new(code: WebToolErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

/// Configuration failure while constructing a [`WebRuntime`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WebRuntimeConfigError {
    /// Timeout, response size, or redirect limit is outside the accepted bounds.
    #[error("invalid web tool limits")]
    InvalidLimits,
    /// Configured search endpoint failed outbound policy validation.
    #[error("{0}")]
    InvalidSearchEndpoint(String),
}

/// Domain allow/block filter extracted from typed `web_fetch` / `web_search` tool config.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WebDomainFilter {
    /// If non-empty, only hosts matching one of these domains are permitted.
    pub allowed_domains: Vec<String>,
    /// Hosts matching any of these domains are denied.
    pub blocked_domains: Vec<String>,
}

impl WebDomainFilter {
    /// Extracts the domain filter configured for `tool_name` (`web_fetch` or `web_search`)
    /// inside an agent snapshot's `agent_toolset_20260401` entry.
    #[must_use]
    pub fn from_agent_snapshot(snapshot: &Value, tool_name: &str) -> Self {
        let Some(tools) = snapshot.get("tools").and_then(Value::as_array) else {
            return Self::default();
        };
        let Some(toolset) = tools.iter().find(|entry| {
            entry.get("type").and_then(Value::as_str) == Some("agent_toolset_20260401")
        }) else {
            return Self::default();
        };
        let Some(configs) = toolset.get("configs").and_then(Value::as_array) else {
            return Self::default();
        };
        let Some(config) = configs
            .iter()
            .find(|entry| entry.get("name").and_then(Value::as_str) == Some(tool_name))
        else {
            return Self::default();
        };
        Self {
            allowed_domains: extract_domain_list(config.get("allowed_domains")),
            blocked_domains: extract_domain_list(config.get("blocked_domains")),
        }
    }

    /// Returns whether `host` is permitted by this domain filter.
    #[must_use]
    pub fn allows_host(&self, host: &str) -> bool {
        let normalized = normalize_domain(host);
        if normalized.is_empty() {
            return false;
        }
        if !self.allowed_domains.is_empty()
            && !self
                .allowed_domains
                .iter()
                .any(|pattern| host_matches_domain(&normalized, pattern))
        {
            return false;
        }
        if self
            .blocked_domains
            .iter()
            .any(|pattern| host_matches_domain(&normalized, pattern))
        {
            return false;
        }
        true
    }
}

fn extract_domain_list(value: Option<&Value>) -> Vec<String> {
    value
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(normalize_domain)
                .filter(|item| !item.is_empty())
                .collect()
        })
        .unwrap_or_default()
}

fn normalize_domain(raw: &str) -> String {
    let trimmed = raw.trim().trim_start_matches("*.").trim_end_matches('/');
    let host = trimmed.split('/').next().unwrap_or(trimmed);
    host.trim_end_matches('.').to_ascii_lowercase()
}

fn host_matches_domain(host: &str, domain: &str) -> bool {
    if host == domain {
        return true;
    }
    host.len() > domain.len()
        && host.ends_with(domain)
        && host.as_bytes()[host.len() - domain.len() - 1] == b'.'
}

/// Effective per-operation web limits resolved for one workspace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WebExecutionLimits {
    /// Per-operation timeout.
    pub timeout: Duration,
    /// Maximum response bytes read for one fetch.
    pub fetch_max_bytes: usize,
    /// Maximum redirects followed by one fetch.
    pub fetch_max_redirects: usize,
    /// Optional per-tool domain allow/block filter from the agent snapshot.
    pub domain_filter: WebDomainFilter,
}

/// Canonical result of one web tool execution.
#[derive(Debug, Clone, PartialEq)]
pub struct WebCallResult {
    /// Canonical `agent.tool_result` content blocks.
    pub content: Vec<Value>,
    /// Whether the call failed.
    pub is_error: bool,
}

/// Builds a typed error result for a web tool.
#[must_use]
pub fn error_result(tool: &str, error: WebToolError) -> WebCallResult {
    let text = format!("{tool}_error: {}: {}", error.code.as_str(), error.message);
    WebCallResult {
        content: vec![json!({"type": "text", "text": text})],
        is_error: true,
    }
}

/// Runtime for server-side `web_fetch` and `web_search` execution.
#[derive(Debug, Clone)]
pub struct WebRuntime {
    production: bool,
    config: WebConfig,
}

impl WebRuntime {
    /// Builds a web runtime from the typed server configuration.
    pub fn from_config(config: &Config) -> Result<Self, WebRuntimeConfigError> {
        Self::new(config.web.clone(), config.http.is_production())
    }

    /// Builds a web runtime from explicit configuration.
    pub fn new(config: WebConfig, production: bool) -> Result<Self, WebRuntimeConfigError> {
        if config.timeout_seconds == 0
            || config.fetch_max_bytes == 0
            || config.fetch_max_redirects > MAX_FETCH_REDIRECTS
        {
            return Err(WebRuntimeConfigError::InvalidLimits);
        }
        if let Some(endpoint) = &config.search_endpoint {
            ma_harness::mcp::validate_outbound_url(
                endpoint,
                "web search endpoint",
                production,
                &config.allowed_hosts,
            )
            .map_err(|error| WebRuntimeConfigError::InvalidSearchEndpoint(error.to_string()))?;
        }
        Ok(Self { production, config })
    }

    /// Executes one web tool call using effective per-workspace limits.
    pub async fn execute_with_limits(
        &self,
        tool: &str,
        input: &Value,
        limits: &WebExecutionLimits,
    ) -> WebCallResult {
        let outcome = match tool {
            "web_fetch" => self.fetch(input, limits).await,
            "web_search" => self.search(input, limits).await,
            _ => Err(WebToolError::new(
                WebToolErrorCode::InvalidToolInput,
                "unsupported web tool",
            )),
        };
        match outcome {
            Ok(content) => WebCallResult {
                content,
                is_error: false,
            },
            Err(error) => error_result(tool, error),
        }
    }

    /// Executes one web tool call using the runtime's deployment limits.
    pub async fn execute(&self, tool: &str, input: &Value) -> WebCallResult {
        let limits = self.default_limits();
        self.execute_with_limits(tool, input, &limits).await
    }

    /// Returns deployment-default execution limits.
    #[must_use]
    pub fn default_limits(&self) -> WebExecutionLimits {
        WebExecutionLimits {
            timeout: Duration::from_secs(self.config.timeout_seconds.max(1)),
            fetch_max_bytes: self.config.fetch_max_bytes,
            fetch_max_redirects: self.config.fetch_max_redirects,
            domain_filter: WebDomainFilter::default(),
        }
    }

    /// Applies explicit workspace overrides onto deployment limits while
    /// keeping global allowed hosts and search endpoint/key unchanged.
    #[must_use]
    pub fn effective_limits(&self, overrides: RuntimeSettingsOverrides) -> WebExecutionLimits {
        let base = self.default_limits();
        WebExecutionLimits {
            timeout: overrides
                .web_timeout_seconds
                .map_or(base.timeout, |seconds| Duration::from_secs(seconds.max(1))),
            fetch_max_bytes: overrides
                .web_fetch_max_bytes
                .unwrap_or(base.fetch_max_bytes),
            fetch_max_redirects: overrides
                .web_fetch_max_redirects
                .unwrap_or(base.fetch_max_redirects),
            domain_filter: base.domain_filter,
        }
    }
}
