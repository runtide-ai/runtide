// SPDX-License-Identifier: Apache-2.0

//! Server-side MCP discovery, credential resolution, and tool calls.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use ma_harness::mcp::{self, McpCallResult, McpDiscoveredTool, McpError, McpErrorKind};
use ma_harness::policy::active_mcp_server_names;
use ma_store::Store;
use ma_store::kms::Kms;
use ma_store::sessions::SessionRow;
use ma_store::vaults::ResolvedMcpCredential;
use serde_json::Value;
use time::OffsetDateTime;
use url::Url;

use crate::mcp_oauth::{DEFAULT_OAUTH_TIMEOUT, McpOAuthService, RefreshOutcome};

/// MCP failure attributed to one configured server.
#[derive(Debug, Clone)]
pub(crate) struct McpRuntimeFailure {
    pub server_name: String,
    pub error_type: String,
    pub message: String,
}

impl McpRuntimeFailure {
    fn from_mcp(server_name: &str, error: McpError) -> Self {
        Self {
            server_name: server_name.to_owned(),
            error_type: error.error_type().to_owned(),
            message: error.message,
        }
    }

    fn connection(server_name: &str, message: impl Into<String>) -> Self {
        Self {
            server_name: server_name.to_owned(),
            error_type: "mcp_connection_failed_error".to_owned(),
            message: message.into(),
        }
    }

    fn authentication(server_name: &str, message: impl Into<String>) -> Self {
        Self {
            server_name: server_name.to_owned(),
            error_type: "mcp_authentication_failed_error".to_owned(),
            message: message.into(),
        }
    }
}

/// Resolved authorization material for one MCP connection attempt.
struct McpAuth {
    token: Option<String>,
    expires_at: Option<OffsetDateTime>,
    refreshable: bool,
    vault_id: Option<String>,
    credential_id: Option<String>,
}

impl McpAuth {
    fn anonymous() -> Self {
        Self {
            token: None,
            expires_at: None,
            refreshable: false,
            vault_id: None,
            credential_id: None,
        }
    }

    fn from_credential(credential: ResolvedMcpCredential) -> Self {
        let refreshable = credential.auth_type == "mcp_oauth" && credential.refreshable;
        Self {
            token: Some(credential.bearer_token),
            expires_at: credential.expires_at,
            refreshable,
            vault_id: Some(credential.vault_id),
            credential_id: Some(credential.credential_id),
        }
    }
}

/// Runtime adapter holding the store/KMS and deployment MCP policy.
#[derive(Clone)]
pub struct McpRuntime {
    store: Store,
    kms: Arc<dyn Kms>,
    production: bool,
    allowed_hosts: Vec<String>,
    timeout: Duration,
    oauth: McpOAuthService,
}

impl std::fmt::Debug for McpRuntime {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("McpRuntime")
            .field("production", &self.production)
            .field("allowed_hosts", &self.allowed_hosts)
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

impl McpRuntime {
    /// Creates an MCP runtime.
    pub fn new(
        store: Store,
        kms: Arc<dyn Kms>,
        production: bool,
        allowed_hosts: Vec<String>,
        timeout: Duration,
    ) -> Self {
        let oauth = McpOAuthService::new(
            store.clone(),
            kms.clone(),
            production,
            allowed_hosts.clone(),
            timeout.min(DEFAULT_OAUTH_TIMEOUT),
        );
        Self {
            store,
            kms,
            production,
            allowed_hosts,
            timeout,
            oauth,
        }
    }

    fn servers(session: &SessionRow) -> HashMap<String, String> {
        let mut servers = HashMap::new();
        if let Some(entries) = session
            .agent_snapshot
            .get("mcp_servers")
            .and_then(Value::as_array)
        {
            for entry in entries {
                if let (Some(name), Some(url)) = (
                    entry.get("name").and_then(Value::as_str),
                    entry.get("url").and_then(Value::as_str),
                ) {
                    servers.insert(name.to_owned(), url.to_owned());
                }
            }
        }
        servers
    }

    fn active_servers(session: &SessionRow) -> Vec<String> {
        active_mcp_server_names(&session.agent_snapshot)
    }

    pub(crate) fn resolve_server_url(
        &self,
        session: &SessionRow,
        server_name: &str,
    ) -> Result<String, McpRuntimeFailure> {
        let mut servers = Self::servers(session);
        let url = servers.remove(server_name).ok_or_else(|| {
            McpRuntimeFailure::connection(server_name, "MCP server is not configured")
        })?;
        mcp::validate_mcp_url(&url, self.production, &self.allowed_hosts)
            .map_err(|error| McpRuntimeFailure::from_mcp(server_name, error))?;
        Ok(url)
    }

    async fn matched_credential(
        &self,
        session: &SessionRow,
        server_name: &str,
        url: &str,
    ) -> Result<Option<ResolvedMcpCredential>, McpRuntimeFailure> {
        let credentials = self
            .store
            .resolve_session_mcp_credentials(
                session.workspace_id.as_str(),
                &session.vault_ids,
                self.kms.as_ref(),
            )
            .await
            .map_err(|error| {
                McpRuntimeFailure::connection(
                    server_name,
                    format!("MCP credential resolution failed: {error}"),
                )
            })?;
        let target = canonical_credential_url(url).ok_or_else(|| {
            McpRuntimeFailure::connection(server_name, "MCP server URL is invalid")
        })?;
        let mut matches = Vec::new();
        for credential in credentials {
            let Some(credential_url) = canonical_credential_url(&credential.mcp_server_url) else {
                return Err(McpRuntimeFailure::connection(
                    server_name,
                    "MCP credential server URL is invalid",
                ));
            };
            if credential_url == target {
                matches.push(credential);
            }
        }
        match matches.len() {
            0 => Ok(None),
            1 => Ok(matches.into_iter().next()),
            _ => Err(McpRuntimeFailure::connection(
                server_name,
                "multiple active vault credentials match this MCP server URL",
            )),
        }
    }

    async fn prepare_auth(
        &self,
        session: &SessionRow,
        server_name: &str,
        url: &str,
    ) -> Result<McpAuth, McpRuntimeFailure> {
        let Some(credential) = self.matched_credential(session, server_name, url).await? else {
            return Ok(McpAuth::anonymous());
        };
        let mut auth = McpAuth::from_credential(credential);
        let due = auth.refreshable
            && auth.expires_at.is_some_and(|expires_at| {
                expires_at <= OffsetDateTime::now_utc() + time::Duration::seconds(60)
            });
        if due {
            self.refresh_for_runtime(session, server_name, &mut auth)
                .await?;
        }
        Ok(auth)
    }

    async fn refresh_for_runtime(
        &self,
        session: &SessionRow,
        server_name: &str,
        auth: &mut McpAuth,
    ) -> Result<bool, McpRuntimeFailure> {
        let (Some(vault_id), Some(credential_id)) = (&auth.vault_id, &auth.credential_id) else {
            return Ok(false);
        };
        let outcome = self
            .oauth
            .refresh_credential(
                session.workspace_id.as_str(),
                vault_id,
                credential_id,
                auth.token.as_deref(),
                auth.expires_at,
                "system:mcp_oauth",
            )
            .await
            .map_err(|_| {
                McpRuntimeFailure::connection(server_name, "MCP credential refresh failed")
            })?;
        match outcome {
            RefreshOutcome::Succeeded {
                access_token,
                expires_at,
                ..
            } => {
                auth.token = Some(access_token);
                auth.expires_at = expires_at;
                Ok(true)
            }
            RefreshOutcome::NoRefreshToken { .. } => {
                auth.refreshable = false;
                Ok(false)
            }
            RefreshOutcome::Failed { .. } => Err(McpRuntimeFailure::authentication(
                server_name,
                "MCP credential refresh was rejected",
            )),
            RefreshOutcome::ConnectError { .. } => Err(McpRuntimeFailure::connection(
                server_name,
                "MCP credential refresh failed",
            )),
            RefreshOutcome::Conflict => Err(McpRuntimeFailure::connection(
                server_name,
                "MCP credential refresh conflicted",
            )),
            RefreshOutcome::NotFound => Err(McpRuntimeFailure::connection(
                server_name,
                "MCP credential is no longer active",
            )),
        }
    }

    /// Discovers tools for every active MCP toolset in the session snapshot.
    pub(crate) async fn discover(
        &self,
        session: &SessionRow,
    ) -> Result<BTreeMap<String, Vec<McpDiscoveredTool>>, McpRuntimeFailure> {
        let servers = Self::servers(session);
        let active = Self::active_servers(session);
        let mut discovered = BTreeMap::new();
        for server_name in active {
            let url = servers.get(&server_name).cloned().ok_or_else(|| {
                McpRuntimeFailure::connection(&server_name, "MCP server URL is missing")
            })?;
            mcp::validate_mcp_url(&url, self.production, &self.allowed_hosts)
                .map_err(|error| McpRuntimeFailure::from_mcp(&server_name, error))?;
            let mut auth = self.prepare_auth(session, &server_name, &url).await?;
            let mut retried = false;
            let tools = loop {
                match mcp::list_tools(
                    &url,
                    auth.token.as_deref(),
                    self.timeout,
                    self.production,
                    &self.allowed_hosts,
                )
                .await
                {
                    Ok(tools) => break tools,
                    Err(error) => {
                        if !retried
                            && error.kind == McpErrorKind::Authentication
                            && error.is_connect_phase()
                        {
                            retried = true;
                            if self
                                .refresh_for_runtime(session, &server_name, &mut auth)
                                .await?
                            {
                                continue;
                            }
                        }
                        return Err(McpRuntimeFailure::from_mcp(&server_name, error));
                    }
                }
            };
            discovered.insert(server_name, tools);
        }
        Ok(discovered)
    }

    /// Executes one discovered MCP tool call.
    pub(crate) async fn call_tool(
        &self,
        session: &SessionRow,
        server_name: &str,
        tool_name: &str,
        input: Value,
    ) -> Result<McpCallResult, McpRuntimeFailure> {
        let url = self.resolve_server_url(session, server_name)?;
        let mut auth = self.prepare_auth(session, server_name, &url).await?;
        let mut retried = false;
        loop {
            match mcp::call_tool(
                &url,
                auth.token.as_deref(),
                tool_name,
                input.clone(),
                self.timeout,
                self.production,
                &self.allowed_hosts,
            )
            .await
            {
                Ok(result) => return Ok(result),
                Err(error) => {
                    if !retried
                        && error.kind == McpErrorKind::Authentication
                        && error.is_connect_phase()
                    {
                        retried = true;
                        if self
                            .refresh_for_runtime(session, server_name, &mut auth)
                            .await?
                        {
                            continue;
                        }
                    }
                    return Err(McpRuntimeFailure::from_mcp(server_name, error));
                }
            }
        }
    }
}

/// Canonicalizes an MCP URL for credential matching.
///
/// Scheme and host are lowercased, default ports are omitted, trailing path
/// slashes are trimmed, and the query string is preserved.
pub(crate) fn canonical_credential_url(raw: &str) -> Option<String> {
    let url = Url::parse(raw).ok()?;
    let scheme = url.scheme();
    if !matches!(scheme, "http" | "https") {
        return None;
    }
    let host = url.host_str()?.trim_end_matches('.').to_ascii_lowercase();
    let port = match (url.port(), scheme) {
        (Some(80), "http") | (Some(443), "https") | (None, _) => None,
        (Some(port), _) => Some(port),
    };
    let port = port.map(|port| format!(":{port}")).unwrap_or_default();
    let path = url.path().trim_end_matches('/');
    let query = url
        .query()
        .map(|query| format!("?{query}"))
        .unwrap_or_default();
    Some(format!("{scheme}://{host}{port}{path}{query}"))
}

#[cfg(test)]
mod tests {
    use super::canonical_credential_url;

    #[test]
    fn credential_url_canonicalization_matches_equivalent_urls() {
        let base = canonical_credential_url("https://mcp.example.com/mcp").expect("canonical");
        assert_eq!(base, "https://mcp.example.com/mcp");
        assert_eq!(
            canonical_credential_url("HTTPS://MCP.EXAMPLE.COM:443/mcp/").as_deref(),
            Some(base.as_str())
        );
        assert_eq!(
            canonical_credential_url("https://mcp.example.com./mcp").as_deref(),
            Some(base.as_str())
        );
        assert_eq!(
            canonical_credential_url("http://Example.COM:80/mcp//").as_deref(),
            Some("http://example.com/mcp")
        );
        assert_eq!(
            canonical_credential_url("https://mcp.example.com/mcp/?a=1").as_deref(),
            Some("https://mcp.example.com/mcp?a=1")
        );
        assert_ne!(
            canonical_credential_url("https://mcp.example.com/mcp?a=1"),
            canonical_credential_url("https://mcp.example.com/mcp?a=2")
        );
        assert!(canonical_credential_url("not a url").is_none());
        assert!(canonical_credential_url("ssh://example.com/mcp").is_none());
    }
}
