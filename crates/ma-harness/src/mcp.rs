// SPDX-License-Identifier: Apache-2.0

//! Streamable HTTP MCP client and server URL safety checks.

use ma_tls::ensure_crypto_provider;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use rmcp::ServiceExt;
use rmcp::model::{CallToolRequestParams, ClientConfig};
use rmcp::transport::streamable_http_client::{
    StreamableHttpClientTransport, StreamableHttpClientTransportConfig,
};
use serde_json::{Map, Value, json};
use thiserror::Error;
use url::Url;

const CANCEL_TIMEOUT: Duration = Duration::from_secs(3);

pub(crate) mod content;
mod discovery;

pub use discovery::{
    DEFAULT_MCP_DISCOVERY_TIMEOUT_SECONDS, DEFAULT_MCP_MAX_CATALOG_BYTES,
    DEFAULT_MCP_MAX_CURSOR_BYTES, DEFAULT_MCP_MAX_DESCRIPTION_CHARS, DEFAULT_MCP_MAX_LIST_PAGES,
    DEFAULT_MCP_MAX_PAGE_RESPONSE_BYTES, DEFAULT_MCP_MAX_TOOL_NAME_BYTES,
    DEFAULT_MCP_MAX_TOOL_SCHEMA_BYTES, DEFAULT_MCP_MAX_TOOLS, McpDiscoveryLimits,
};

/// Classification of an MCP boundary failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum McpErrorKind {
    /// Authentication to the MCP server failed.
    Authentication,
    /// Connection, transport, timeout, or protocol failure.
    Connection,
}

/// MCP client failure with no credential material.
#[derive(Debug, Error, Clone)]
#[error("{message}")]
pub struct McpError {
    /// Failure classification.
    pub kind: McpErrorKind,
    /// Operator-safe message without secrets.
    pub message: String,
    connect_phase: bool,
    discovery_transient: bool,
    outcome_unknown: bool,
}

impl McpError {
    /// Official Managed Agents error type for this failure.
    #[must_use]
    pub const fn error_type(&self) -> &'static str {
        match self.kind {
            McpErrorKind::Authentication => "mcp_authentication_failed_error",
            McpErrorKind::Connection => "mcp_connection_failed_error",
        }
    }

    /// Returns whether the failure happened during connection setup
    /// (`initialize`), before any tool method could have executed.
    #[must_use]
    pub const fn is_connect_phase(&self) -> bool {
        self.connect_phase
    }

    /// Returns whether a discovery failure is transient and may be retried
    /// without terminating the session (ADR 0054).
    #[must_use]
    pub const fn is_discovery_transient(&self) -> bool {
        self.discovery_transient
    }

    /// Returns whether a tool call failed after its request was dispatched, so
    /// the server may have executed the tool and the outcome is unknown (ADR 0056).
    #[must_use]
    pub const fn is_outcome_unknown(&self) -> bool {
        self.outcome_unknown
    }

    fn connection(message: impl Into<String>) -> Self {
        Self {
            kind: McpErrorKind::Connection,
            message: message.into(),
            connect_phase: false,
            discovery_transient: true,
            outcome_unknown: false,
        }
    }

    fn outcome_unknown_connection(message: impl Into<String>) -> Self {
        Self {
            kind: McpErrorKind::Connection,
            message: message.into(),
            connect_phase: false,
            discovery_transient: true,
            outcome_unknown: true,
        }
    }

    fn permanent_connection(message: impl Into<String>) -> Self {
        Self {
            kind: McpErrorKind::Connection,
            message: message.into(),
            connect_phase: false,
            discovery_transient: false,
            outcome_unknown: false,
        }
    }

    fn authentication(message: impl Into<String>) -> Self {
        Self {
            kind: McpErrorKind::Authentication,
            message: message.into(),
            connect_phase: false,
            discovery_transient: false,
            outcome_unknown: false,
        }
    }

    fn connect_authentication(message: impl Into<String>) -> Self {
        Self {
            kind: McpErrorKind::Authentication,
            message: message.into(),
            connect_phase: true,
            discovery_transient: false,
            outcome_unknown: false,
        }
    }

    fn into_outcome_unknown(mut self) -> Self {
        self.outcome_unknown = true;
        self
    }
}

pub use crate::mcp_types::McpDiscoveredTool;

/// Result of one MCP tool call.
#[derive(Debug, Clone, PartialEq)]
pub struct McpCallResult {
    /// Anthropic-compatible result content blocks.
    pub content: Vec<Value>,
    /// Whether the MCP server reported an error result.
    pub is_error: bool,
}

/// Validates an MCP server URL against the deployment profile and host allowlist.
pub fn validate_mcp_url(
    raw_url: &str,
    production: bool,
    allowed_hosts: &[String],
) -> Result<(), McpError> {
    validate_outbound_url(raw_url, "MCP server URL", production, allowed_hosts).map(|_| ())
}

/// Validates a user-controlled outbound URL (`mcp_server_url` or OAuth
/// `token_endpoint`) against the deployment profile and host allowlist.
pub fn validate_outbound_url(
    raw_url: &str,
    subject: &str,
    production: bool,
    allowed_hosts: &[String],
) -> Result<Url, McpError> {
    let parsed = Url::parse(raw_url)
        .map_err(|error| McpError::permanent_connection(format!("invalid {subject}: {error}")))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(McpError::permanent_connection(format!(
            "{subject} must use http or https"
        )));
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(McpError::permanent_connection(format!(
            "{subject} must not contain embedded credentials"
        )));
    }
    if parsed.fragment().is_some() {
        return Err(McpError::permanent_connection(format!(
            "{subject} must not contain a fragment"
        )));
    }
    if production && parsed.scheme() != "https" {
        return Err(McpError::permanent_connection(format!(
            "{subject} must use https in production"
        )));
    }
    let host = normalized_host(
        parsed
            .host_str()
            .ok_or_else(|| McpError::permanent_connection(format!("{subject} has no host")))?,
    );
    if production && is_private_or_local_host(&host) && !host_allowlisted(&host, allowed_hosts) {
        return Err(McpError::permanent_connection(format!(
            "{subject} targets a private or local host without an allowlist entry"
        )));
    }
    Ok(parsed)
}

/// Returns whether `ip` is a globally routable unicast address.
#[must_use]
pub fn is_public_ip(ip: IpAddr) -> bool {
    is_global_ip(ip)
}

/// Lowercases a host and trims trailing DNS root dots and IPv6 brackets.
fn normalized_host(host: &str) -> String {
    let host = host.trim().to_ascii_lowercase();
    let host = host
        .strip_prefix('[')
        .and_then(|value| value.strip_suffix(']'))
        .unwrap_or(&host);
    host.trim_end_matches('.').to_owned()
}

fn host_allowlisted(host: &str, allowed_hosts: &[String]) -> bool {
    let host = normalized_host(host);
    allowed_hosts
        .iter()
        .any(|allowed| normalized_host(allowed.trim()) == host)
}

fn is_private_or_local_host(host: &str) -> bool {
    let host = normalized_host(host);
    if host == "localhost" || host.ends_with(".localhost") || host == "localhost.localdomain" {
        return true;
    }
    if let Ok(ip) = host.parse::<IpAddr>() {
        return !is_global_ip(ip);
    }
    false
}

fn is_global_ip(ip: IpAddr) -> bool {
    ma_domain::net::is_global_ip(ip)
}

fn map_initialize_error(error: rmcp::service::ClientInitializeError) -> McpError {
    if error.is_authorization_required() || auth_failure_text(&error.to_string()) {
        return McpError::connect_authentication("MCP server authentication failed");
    }
    McpError::connection("MCP server connection failed")
}

fn map_service_error(error: rmcp::ServiceError) -> McpError {
    if error.is_authorization_required() || auth_failure_text(&error.to_string()) {
        return McpError::authentication("MCP server authentication failed");
    }
    McpError::connection("MCP server request failed")
}

fn auth_failure_text(message: &str) -> bool {
    let message = message.to_ascii_lowercase();
    message.contains("401 unauthorized")
        || message.contains("403 forbidden")
        || message.contains("authorization required")
        || message.contains("insufficient scope")
}

/// Resolves a validated outbound URL to addresses and rejects non-global
/// destinations in production unless the host is allowlisted.
///
/// The returned addresses are intended for client-side DNS pinning so the
/// checked address is the connected address.
pub async fn resolve_outbound_addrs(
    parsed: &Url,
    subject: &str,
    production: bool,
    allowed_hosts: &[String],
    timeout: Duration,
) -> Result<(Vec<SocketAddr>, Option<String>), McpError> {
    let raw_host = parsed
        .host_str()
        .ok_or_else(|| McpError::permanent_connection(format!("{subject} has no host")))?;
    let host = normalized_host(raw_host);
    let port = parsed
        .port_or_known_default()
        .ok_or_else(|| McpError::permanent_connection(format!("{subject} has no port")))?;
    let address = if let Ok(ip) = host.parse::<IpAddr>() {
        vec![SocketAddr::new(ip, port)]
    } else {
        let resolved =
            tokio::time::timeout(timeout, tokio::net::lookup_host((host.as_str(), port)))
                .await
                .map_err(|_| McpError::connection(format!("{subject} host resolution timed out")))?
                .map_err(|_| {
                    McpError::connection(format!("{subject} host could not be resolved"))
                })?;
        let addrs: Vec<SocketAddr> = resolved.collect();
        if addrs.is_empty() {
            return Err(McpError::connection(format!(
                "{subject} host resolved to no addresses"
            )));
        }
        addrs
    };
    if production
        && !host_allowlisted(&host, allowed_hosts)
        && address.iter().any(|addr| !is_global_ip(addr.ip()))
    {
        return Err(McpError::permanent_connection(format!(
            "{subject} host resolves to a non-global address without an allowlist entry"
        )));
    }
    let is_literal_ip = host.parse::<IpAddr>().is_ok();
    let override_host = if is_literal_ip {
        None
    } else {
        Some(raw_host.to_ascii_lowercase())
    };
    Ok((address, override_host))
}

async fn connect(
    url: &str,
    bearer: Option<&str>,
    timeout: Duration,
    production: bool,
    allowed_hosts: &[String],
) -> Result<rmcp::service::RunningService<rmcp::RoleClient, ClientConfig>, McpError> {
    ensure_crypto_provider();
    let parsed = validate_outbound_url(url, "MCP server URL", production, allowed_hosts)?;
    let (addrs, override_host) = resolve_outbound_addrs(
        &parsed,
        "MCP server URL",
        production,
        allowed_hosts,
        timeout,
    )
    .await?;
    let mut config = StreamableHttpClientTransportConfig::with_uri(url);
    if let Some(token) = bearer {
        config = config.auth_header(token);
    }
    let mut builder = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .pool_max_idle_per_host(0);
    if let Some(override_host) = override_host {
        builder = builder.resolve_to_addrs(&override_host, &addrs);
    }
    let http = builder
        .build()
        .map_err(|_| McpError::permanent_connection("MCP HTTP client could not be configured"))?;
    let transport = StreamableHttpClientTransport::with_client(http, config);
    let client = tokio::time::timeout(timeout, ClientConfig::default().serve(transport))
        .await
        .map_err(|_| McpError::connection("MCP server initialization timed out"))?
        .map_err(map_initialize_error)?;
    Ok(client)
}

/// Lists all tools exposed by one Streamable HTTP MCP server using default
/// bounded discovery limits.
pub async fn list_tools(
    url: &str,
    bearer: Option<&str>,
    timeout: Duration,
    production: bool,
    allowed_hosts: &[String],
) -> Result<Vec<McpDiscoveredTool>, McpError> {
    let limits = McpDiscoveryLimits {
        timeout,
        ..McpDiscoveryLimits::default()
    };
    list_tools_with_limits(url, bearer, production, allowed_hosts, &limits).await
}

/// Lists all tools exposed by one Streamable HTTP MCP server with explicit
/// fail-closed discovery limits (ADR 0053).
pub async fn list_tools_with_limits(
    url: &str,
    bearer: Option<&str>,
    production: bool,
    allowed_hosts: &[String],
    limits: &McpDiscoveryLimits,
) -> Result<Vec<McpDiscoveredTool>, McpError> {
    discovery::list_tools(url, bearer, production, allowed_hosts, limits).await
}

/// Calls one tool on one Streamable HTTP MCP server.
pub async fn call_tool(
    url: &str,
    bearer: Option<&str>,
    tool_name: &str,
    arguments: Value,
    timeout: Duration,
    production: bool,
    allowed_hosts: &[String],
) -> Result<McpCallResult, McpError> {
    let arguments = match arguments {
        Value::Object(map) => map,
        Value::Null => Map::new(),
        _ => {
            return Err(McpError::permanent_connection(
                "MCP tool arguments must be a JSON object",
            ));
        }
    };
    let client = connect(url, bearer, timeout, production, allowed_hosts).await?;
    let params = CallToolRequestParams::new(tool_name.to_owned()).with_arguments(arguments);
    let result = tokio::time::timeout(timeout, client.call_tool(params)).await;
    let result = match result {
        Ok(Ok(result)) => result,
        Ok(Err(error)) => {
            let _ = tokio::time::timeout(CANCEL_TIMEOUT, client.cancel()).await;
            let mapped = map_service_error(error);
            if mapped.kind == McpErrorKind::Authentication {
                return Err(mapped);
            }
            return Err(mapped.into_outcome_unknown());
        }
        Err(_) => {
            let _ = tokio::time::timeout(CANCEL_TIMEOUT, client.cancel()).await;
            return Err(McpError::outcome_unknown_connection(
                "MCP tool call timed out",
            ));
        }
    };
    let _ = tokio::time::timeout(CANCEL_TIMEOUT, client.cancel()).await;
    let mut content: Vec<Value> = content::blocks_to_canonical(result.content);
    if content.is_empty()
        && let Some(structured) = result.structured_content
    {
        let text = serde_json::to_string(&structured).unwrap_or_default();
        if !text.is_empty() {
            content.push(json!({"type": "text", "text": text}));
        }
    }
    if content.is_empty() {
        content.push(json!({"type": "text", "text": "MCP tool returned no content."}));
    }
    Ok(McpCallResult {
        content,
        is_error: result.is_error.unwrap_or(false),
    })
}
