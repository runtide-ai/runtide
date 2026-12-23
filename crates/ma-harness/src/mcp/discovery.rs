// SPDX-License-Identifier: Apache-2.0

//! Bounded, fail-closed MCP tool discovery (ADR 0053 Phase 1).

use std::future::Future;
use std::time::Duration;

use ma_tls::ensure_crypto_provider;
use rmcp::ServiceExt;
use rmcp::model::{ClientConfig, PaginatedRequestParams};
use rmcp::service::ClientInitializeError;
use rmcp::transport::streamable_http_client::{
    StreamableHttpClientTransport, StreamableHttpClientTransportConfig,
};
use serde_json::Value;

use super::{
    CANCEL_TIMEOUT, McpDiscoveredTool, McpError, map_initialize_error, map_service_error,
    resolve_outbound_addrs, validate_outbound_url,
};

/// Default overall discovery deadline in seconds.
pub const DEFAULT_MCP_DISCOVERY_TIMEOUT_SECONDS: u64 = 30;
/// Default maximum `tools/list` pages read for one server.
pub const DEFAULT_MCP_MAX_LIST_PAGES: usize = 64;
/// Default maximum tools accepted from one server.
pub const DEFAULT_MCP_MAX_TOOLS: usize = 2048;
/// Default maximum `nextCursor` size in UTF-8 bytes.
pub const DEFAULT_MCP_MAX_CURSOR_BYTES: usize = 65_536;
/// Default maximum MCP tool name size in UTF-8 bytes.
pub const DEFAULT_MCP_MAX_TOOL_NAME_BYTES: usize = 256;
/// Default maximum serialized tool input-schema size in bytes.
pub const DEFAULT_MCP_MAX_TOOL_SCHEMA_BYTES: usize = 65_536;
/// Default maximum accumulated per-server catalog size in bytes.
pub const DEFAULT_MCP_MAX_CATALOG_BYTES: usize = 4 * 1024 * 1024;
/// Default maximum raw JSON/SSE page response size in bytes.
pub const DEFAULT_MCP_MAX_PAGE_RESPONSE_BYTES: usize = 8 * 1024 * 1024;
/// Default maximum sanitized description length in Unicode scalar values.
pub const DEFAULT_MCP_MAX_DESCRIPTION_CHARS: usize = 2048;

/// Explicit fail-closed bounds applied to one MCP discovery run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct McpDiscoveryLimits {
    /// Single overall deadline covering connection initialization and all pages.
    pub timeout: Duration,
    /// Maximum `tools/list` pages requested.
    pub max_list_pages: usize,
    /// Maximum tools accumulated across all pages.
    pub max_tools: usize,
    /// Maximum `nextCursor` UTF-8 byte length.
    pub max_cursor_bytes: usize,
    /// Maximum tool name UTF-8 byte length.
    pub max_tool_name_bytes: usize,
    /// Maximum compact serialized input-schema byte length.
    pub max_tool_schema_bytes: usize,
    /// Maximum accumulated compact catalog byte length per server.
    pub max_catalog_bytes: usize,
    /// Maximum configured raw page response byte length.
    pub max_page_response_bytes: usize,
    /// Maximum sanitized/truncated description length in Unicode scalar values.
    pub max_description_chars: usize,
}

impl Default for McpDiscoveryLimits {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(DEFAULT_MCP_DISCOVERY_TIMEOUT_SECONDS),
            max_list_pages: DEFAULT_MCP_MAX_LIST_PAGES,
            max_tools: DEFAULT_MCP_MAX_TOOLS,
            max_cursor_bytes: DEFAULT_MCP_MAX_CURSOR_BYTES,
            max_tool_name_bytes: DEFAULT_MCP_MAX_TOOL_NAME_BYTES,
            max_tool_schema_bytes: DEFAULT_MCP_MAX_TOOL_SCHEMA_BYTES,
            max_catalog_bytes: DEFAULT_MCP_MAX_CATALOG_BYTES,
            max_page_response_bytes: DEFAULT_MCP_MAX_PAGE_RESPONSE_BYTES,
            max_description_chars: DEFAULT_MCP_MAX_DESCRIPTION_CHARS,
        }
    }
}

impl McpDiscoveryLimits {
    /// Transport JSON/SSE response cap enforced before parsing.
    #[must_use]
    pub const fn effective_page_cap(&self) -> usize {
        let double_catalog = self.max_catalog_bytes.saturating_mul(2);
        if self.max_page_response_bytes > double_catalog {
            self.max_page_response_bytes
        } else {
            double_catalog
        }
    }
}

pub(super) async fn list_tools(
    url: &str,
    bearer: Option<&str>,
    production: bool,
    allowed_hosts: &[String],
    limits: &McpDiscoveryLimits,
) -> Result<Vec<McpDiscoveredTool>, McpError> {
    ensure_crypto_provider();
    let deadline = deadline_after(limits.timeout);
    let client = connect(url, bearer, production, allowed_hosts, limits, deadline).await?;
    let result = discover_pages(&client, limits, deadline).await;
    let _ = tokio::time::timeout(CANCEL_TIMEOUT, client.cancel()).await;
    result
}

fn deadline_after(timeout: Duration) -> tokio::time::Instant {
    let now = tokio::time::Instant::now();
    now.checked_add(timeout).unwrap_or(now)
}

async fn before_deadline<T>(
    deadline: tokio::time::Instant,
    timeout: Duration,
    future: impl Future<Output = T>,
) -> Result<T, McpError> {
    tokio::time::timeout_at(deadline, future)
        .await
        .map_err(|_| timeout_error(timeout))
}

async fn connect(
    url: &str,
    bearer: Option<&str>,
    production: bool,
    allowed_hosts: &[String],
    limits: &McpDiscoveryLimits,
    deadline: tokio::time::Instant,
) -> Result<rmcp::service::RunningService<rmcp::RoleClient, ClientConfig>, McpError> {
    let parsed = validate_outbound_url(url, "MCP server URL", production, allowed_hosts)?;
    let resolution = before_deadline(
        deadline,
        limits.timeout,
        resolve_outbound_addrs(
            &parsed,
            "MCP server URL",
            production,
            allowed_hosts,
            limits.timeout,
        ),
    )
    .await??;
    let (addrs, override_host) = resolution;
    let page_cap = limits.effective_page_cap();
    let mut config = StreamableHttpClientTransportConfig::with_uri(url)
        .max_sse_event_size(page_cap)
        .max_json_response_size(page_cap);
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
    let served = before_deadline(
        deadline,
        limits.timeout,
        ClientConfig::default().serve(transport),
    )
    .await?;
    served.map_err(|error| map_discovery_initialize(error, limits))
}

fn map_discovery_initialize(error: ClientInitializeError, limits: &McpDiscoveryLimits) -> McpError {
    if response_too_large(&error) {
        return response_cap_error(limits, "initialize response");
    }
    map_initialize_error(error)
}

fn map_discovery_service_error(error: rmcp::ServiceError, limits: &McpDiscoveryLimits) -> McpError {
    if response_too_large(&error) {
        return response_cap_error(limits, "page response");
    }
    map_service_error(error)
}

fn response_too_large(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut current = Some(error);
    while let Some(error) = current {
        if error
            .to_string()
            .to_ascii_lowercase()
            .contains("exceeded the maximum size")
        {
            return true;
        }
        current = error.source();
    }
    false
}

async fn discover_pages(
    client: &rmcp::service::RunningService<rmcp::RoleClient, ClientConfig>,
    limits: &McpDiscoveryLimits,
    deadline: tokio::time::Instant,
) -> Result<Vec<McpDiscoveredTool>, McpError> {
    let mut tools = Vec::new();
    let mut catalog_bytes = 0usize;
    let mut pages = 0usize;
    let mut cursor: Option<String> = None;
    loop {
        if pages >= limits.max_list_pages {
            return Err(limit_error(
                "MA_MCP_MAX_LIST_PAGES",
                limits.max_list_pages,
                format!("requested page {} exceeds the cap", pages.saturating_add(1)),
            ));
        }
        pages += 1;
        let params = Some(PaginatedRequestParams::default().with_cursor(cursor));
        let page = before_deadline(deadline, limits.timeout, client.list_tools(params)).await?;
        let page = match page {
            Ok(page) => page,
            Err(error) => return Err(map_discovery_service_error(error, limits)),
        };
        let next_cursor = page.next_cursor;
        if let Some(cursor) = &next_cursor
            && cursor.len() > limits.max_cursor_bytes
        {
            return Err(limit_error(
                "MA_MCP_MAX_CURSOR_BYTES",
                limits.max_cursor_bytes,
                format!("next_cursor is {} bytes", cursor.len()),
            ));
        }
        let page_len = page.tools.len();
        let observed_tools = tools.len().saturating_add(page_len);
        if observed_tools > limits.max_tools {
            return Err(limit_error(
                "MA_MCP_MAX_TOOLS",
                limits.max_tools,
                format!("returned {observed_tools} tools"),
            ));
        }
        for tool in page.tools {
            let name = tool.name.to_string();
            if name.len() > limits.max_tool_name_bytes {
                return Err(limit_error(
                    "MA_MCP_MAX_TOOL_NAME_BYTES",
                    limits.max_tool_name_bytes,
                    format!("tool name is {} bytes", name.len()),
                ));
            }
            let input_schema = Value::Object((*tool.input_schema).clone());
            let schema_bytes = compact_len(&input_schema)?;
            if schema_bytes > limits.max_tool_schema_bytes {
                return Err(limit_error(
                    "MA_MCP_MAX_TOOL_SCHEMA_BYTES",
                    limits.max_tool_schema_bytes,
                    format!("tool input schema is {schema_bytes} bytes"),
                ));
            }
            let description = sanitize_description(
                tool.description.as_deref().unwrap_or(""),
                limits.max_description_chars,
            );
            let tool_bytes = compact_len(&name)?
                .saturating_add(compact_len(&description)?)
                .saturating_add(schema_bytes);
            let observed_catalog = catalog_bytes.saturating_add(tool_bytes);
            if observed_catalog > limits.max_catalog_bytes {
                return Err(limit_error(
                    "MA_MCP_MAX_CATALOG_BYTES",
                    limits.max_catalog_bytes,
                    format!("catalog reached {observed_catalog} bytes"),
                ));
            }
            catalog_bytes = observed_catalog;
            tools.push(McpDiscoveredTool {
                name,
                description,
                input_schema,
            });
        }
        cursor = next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    Ok(tools)
}

fn compact_len(value: &impl serde::Serialize) -> Result<usize, McpError> {
    serde_json::to_vec(value)
        .map(|bytes| bytes.len())
        .map_err(|_| {
            McpError::permanent_connection("MCP tool discovery could not serialize tool metadata")
        })
}

fn limit_error(limit: &'static str, cap: usize, observed: impl AsRef<str>) -> McpError {
    McpError::permanent_connection(format!("exceeded {limit} ({cap}): {}", observed.as_ref()))
}

fn response_cap_error(limits: &McpDiscoveryLimits, response_kind: &str) -> McpError {
    let effective = limits.effective_page_cap();
    McpError::permanent_connection(format!(
        "exceeded MA_MCP_MAX_PAGE_RESPONSE_BYTES ({}): {response_kind} exceeded effective page cap of {effective} bytes",
        limits.max_page_response_bytes
    ))
}

fn timeout_error(timeout: Duration) -> McpError {
    // Overall discovery deadlines are transient connection failures (ADR 0054).
    let label = if timeout.subsec_nanos() == 0 {
        timeout.as_secs().to_string()
    } else {
        format!("{:.3}", timeout.as_secs_f64())
    };
    McpError::connection(format!(
        "exceeded MA_MCP_DISCOVERY_TIMEOUT_SECONDS ({label}): MCP tool discovery timed out"
    ))
}

fn sanitize_description(raw: &str, max_chars: usize) -> String {
    let mut out = String::new();
    let mut count = 0usize;
    let mut pending_space = false;
    for ch in raw.chars() {
        if is_invisible_character(ch) {
            continue;
        }
        if ch.is_whitespace() {
            if !out.is_empty() {
                pending_space = true;
            }
            continue;
        }
        if ch.is_control() {
            continue;
        }
        if pending_space {
            if count.saturating_add(2) > max_chars {
                break;
            }
            out.push(' ');
            count += 1;
            pending_space = false;
        }
        if count >= max_chars {
            break;
        }
        out.push(ch);
        count += 1;
    }
    out
}

fn is_invisible_character(ch: char) -> bool {
    matches!(
        ch as u32,
        0x00AD
            | 0x061C
            | 0x180E
            | 0x200B..=0x200F
            | 0x202A..=0x202E
            | 0x2060..=0x206F
            | 0xFEFF
            | 0xFFF9..=0xFFFB
            | 0xE0000..=0xE007F
    )
}
