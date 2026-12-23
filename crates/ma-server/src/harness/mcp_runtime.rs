// SPDX-License-Identifier: Apache-2.0

//! Server-side MCP discovery, credential resolution, and tool calls.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use ma_harness::mcp::{self, McpCallResult, McpDiscoveredTool, McpDiscoveryLimits, McpErrorKind};
use ma_harness::policy::active_mcp_server_names;
use ma_store::Store;
use ma_store::kms::Kms;
use ma_store::sessions::SessionRow;
use ma_store::vaults::ResolvedMcpCredential;

use crate::config::McpExposureConfig;
use crate::runtime_settings::RuntimeSettingsOverrides;
use serde_json::Value;
use time::OffsetDateTime;

pub(crate) use super::mcp_cache::canonical_credential_url;
use super::mcp_cache::{DiscoveryCache, DiscoveryCacheConfig};

mod policy;
mod support;
use self::support::McpAuth;
pub(crate) use self::support::McpRuntimeFailure;
use crate::mcp_oauth::{DEFAULT_OAUTH_TIMEOUT, McpOAuthService, RefreshOutcome};

/// Per-server discovery result with transient failures isolated per server.
#[derive(Debug)]
pub(crate) struct McpDiscoveryBatch {
    /// Tools discovered from servers that succeeded.
    pub tools: BTreeMap<String, Vec<McpDiscoveredTool>>,
    /// Transient failures that degraded only their own server.
    pub degraded: Vec<McpRuntimeFailure>,
}

/// Runtime adapter holding the store/KMS and deployment MCP policy.
#[derive(Clone)]
pub struct McpRuntime {
    store: Store,
    kms: Arc<dyn Kms>,
    production: bool,
    allowed_hosts: Vec<String>,
    timeout: Duration,
    discovery_limits: McpDiscoveryLimits,
    discovery_cache: Arc<DiscoveryCache>,
    exposure_config: McpExposureConfig,
    oauth: McpOAuthService,
}

impl std::fmt::Debug for McpRuntime {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("McpRuntime")
            .field("production", &self.production)
            .field("allowed_hosts", &self.allowed_hosts)
            .field("timeout", &self.timeout)
            .field("discovery_limits", &self.discovery_limits)
            .field("discovery_cache", &self.discovery_cache)
            .field("exposure_config", &self.exposure_config)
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
            discovery_limits: McpDiscoveryLimits::default(),
            discovery_cache: Arc::new(DiscoveryCache::default()),
            exposure_config: McpExposureConfig::default(),
            oauth,
        }
    }

    /// Overrides the discovery cache configuration (ADR 0053 Phase 2).
    #[must_use]
    pub fn with_discovery_cache_config(mut self, config: DiscoveryCacheConfig) -> Self {
        self.discovery_cache = Arc::new(DiscoveryCache::new(config));
        self
    }

    /// Shares a preconfigured discovery cache between runtimes.
    #[must_use]
    pub fn with_discovery_cache(mut self, cache: Arc<DiscoveryCache>) -> Self {
        self.discovery_cache = cache;
        self
    }

    /// Sets the deployment MCP exposure configuration and per-server policies.
    #[must_use]
    pub fn with_exposure_config(mut self, config: McpExposureConfig) -> Self {
        self.exposure_config = config;
        self
    }

    /// Returns the read-only deployment MCP exposure configuration.
    #[must_use]
    pub fn exposure_config(&self) -> &McpExposureConfig {
        &self.exposure_config
    }

    /// Returns the configured base MCP discovery limits.
    #[must_use]
    pub fn discovery_limits(&self) -> McpDiscoveryLimits {
        self.discovery_limits
    }

    /// Returns the configured base discovery-cache settings.
    #[must_use]
    pub fn discovery_cache_config(&self) -> DiscoveryCacheConfig {
        self.discovery_cache.config()
    }

    fn invalidate_discovery_cache(&self, workspace_id: &str, url: &str) {
        if let Some(canonical_url) = canonical_credential_url(url) {
            self.discovery_cache
                .invalidate_workspace_server(workspace_id, &canonical_url);
        }
    }

    /// Overrides the bounded MCP discovery limits (ADR 0053).
    #[must_use]
    pub fn with_discovery_limits(mut self, limits: McpDiscoveryLimits) -> Self {
        self.discovery_limits = limits;
        self
    }

    /// Overrides the overall MCP discovery deadline while keeping other defaults.
    #[must_use]
    pub fn with_discovery_timeout(mut self, timeout: Duration) -> Self {
        self.discovery_limits.timeout = timeout;
        self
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
        overrides: RuntimeSettingsOverrides,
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
            self.refresh_for_runtime(session, server_name, &mut auth, overrides)
                .await?;
        }
        Ok(auth)
    }

    async fn refresh_for_runtime(
        &self,
        session: &SessionRow,
        server_name: &str,
        auth: &mut McpAuth,
        overrides: RuntimeSettingsOverrides,
    ) -> Result<bool, McpRuntimeFailure> {
        let (Some(vault_id), Some(credential_id)) = (&auth.vault_id, &auth.credential_id) else {
            return Ok(false);
        };
        let outcome = self
            .oauth
            .clone()
            .with_timeout(self.effective_call_timeout(overrides))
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
                auth.refreshed = true;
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
            RefreshOutcome::ConnectError { .. } => Err(McpRuntimeFailure::transient_connection(
                server_name,
                "MCP credential refresh failed",
            )),
            RefreshOutcome::Conflict => Err(McpRuntimeFailure::transient_connection(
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
    ///
    /// Transient connection failures degrade only the affected server; the
    /// caller reports them and continues. Permanent, authentication, and limit
    /// failures remain terminal for the whole discovery pass (ADR 0054).
    pub(crate) async fn discover(
        &self,
        session: &SessionRow,
        overrides: RuntimeSettingsOverrides,
    ) -> Result<McpDiscoveryBatch, McpRuntimeFailure> {
        let servers = Self::servers(session);
        let active = Self::active_servers(session);
        let mut batch = McpDiscoveryBatch {
            tools: BTreeMap::new(),
            degraded: Vec::new(),
        };
        for server_name in active {
            let url = servers.get(&server_name).cloned().ok_or_else(|| {
                McpRuntimeFailure::connection(&server_name, "MCP server URL is missing")
            })?;
            match self
                .discover_server(session, &server_name, &url, overrides)
                .await
            {
                Ok(tools) => {
                    batch.tools.insert(server_name, tools);
                }
                Err(failure) if failure.transient => batch.degraded.push(failure),
                Err(failure) => return Err(failure),
            }
        }
        Ok(batch)
    }

    async fn discover_server(
        &self,
        session: &SessionRow,
        server_name: &str,
        url: &str,
        overrides: RuntimeSettingsOverrides,
    ) -> Result<Vec<McpDiscoveredTool>, McpRuntimeFailure> {
        let workspace_id = session.workspace_id.as_str();
        mcp::validate_mcp_url(url, self.production, &self.allowed_hosts)
            .map_err(|error| McpRuntimeFailure::from_discovery_mcp(server_name, error))?;
        let mut auth = match self
            .prepare_auth(session, server_name, url, overrides)
            .await
        {
            Ok(auth) => auth,
            Err(failure) => {
                self.invalidate_discovery_cache(workspace_id, url);
                return Err(failure);
            }
        };
        if auth.refreshed {
            self.invalidate_discovery_cache(workspace_id, url);
        }
        let canonical_url = canonical_credential_url(url).ok_or_else(|| {
            McpRuntimeFailure::connection(server_name, "MCP server URL is invalid")
        })?;
        let exposure_config = self.effective_exposure_config(overrides);
        let limits = exposure_config
            .effective_discovery_limits(self.effective_discovery_limits(overrides), &canonical_url);
        let cache_ttl =
            exposure_config.effective_cache_ttl(self.discovery_cache.config().ttl, &canonical_url);
        let mut key = Self::cache_key(session, &auth, &canonical_url, &limits);
        if !cache_ttl.is_zero()
            && let Some(tools) = self.discovery_cache.get(&key, Instant::now())
        {
            return Ok(tools);
        }
        let mut retried = false;
        let tools = loop {
            match mcp::list_tools_with_limits(
                url,
                auth.token.as_deref(),
                self.production,
                &self.allowed_hosts,
                &limits,
            )
            .await
            {
                Ok(tools) => break tools,
                Err(error) => {
                    if error.kind == McpErrorKind::Authentication {
                        self.invalidate_discovery_cache(workspace_id, url);
                    }
                    if !retried
                        && error.kind == McpErrorKind::Authentication
                        && error.is_connect_phase()
                    {
                        retried = true;
                        match self
                            .refresh_for_runtime(session, server_name, &mut auth, overrides)
                            .await
                        {
                            Ok(true) => {
                                key = Self::cache_key(session, &auth, &canonical_url, &limits);
                                continue;
                            }
                            Ok(false) => {}
                            Err(failure) => return Err(failure),
                        }
                    }
                    return Err(McpRuntimeFailure::from_discovery_mcp(server_name, error));
                }
            }
        };
        self.discovery_cache
            .insert_with_ttl(key, tools.clone(), cache_ttl, Instant::now());
        Ok(tools)
    }

    /// Executes one discovered MCP tool call.
    pub(crate) async fn call_tool(
        &self,
        session: &SessionRow,
        server_name: &str,
        tool_name: &str,
        input: Value,
        overrides: RuntimeSettingsOverrides,
    ) -> Result<McpCallResult, McpRuntimeFailure> {
        let url = self.resolve_server_url(session, server_name)?;
        let workspace_id = session.workspace_id.as_str();
        let mut auth = match self
            .prepare_auth(session, server_name, &url, overrides)
            .await
        {
            Ok(auth) => auth,
            Err(failure) => {
                self.invalidate_discovery_cache(workspace_id, &url);
                return Err(failure);
            }
        };
        if auth.refreshed {
            self.invalidate_discovery_cache(workspace_id, &url);
        }
        let call_timeout = self.effective_call_timeout(overrides);
        let mut retried = false;
        loop {
            match mcp::call_tool(
                &url,
                auth.token.as_deref(),
                tool_name,
                input.clone(),
                call_timeout,
                self.production,
                &self.allowed_hosts,
            )
            .await
            {
                Ok(result) => return Ok(result),
                Err(error) => {
                    if error.kind == McpErrorKind::Authentication {
                        self.invalidate_discovery_cache(workspace_id, &url);
                    }
                    if !retried
                        && error.kind == McpErrorKind::Authentication
                        && error.is_connect_phase()
                    {
                        retried = true;
                        if self
                            .refresh_for_runtime(session, server_name, &mut auth, overrides)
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
