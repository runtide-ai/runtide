// SPDX-License-Identifier: Apache-2.0

//! Native server-side harness runtime.

pub mod dispatcher;
mod history;
mod host;
mod interrupt_hub;
mod mcp;
pub mod mcp_cache;
mod mcp_exposure;
pub mod mcp_runtime;
mod model;
mod outcome;
mod process;
mod recovery;
pub mod registry_loader;
mod resources;
mod subagent;
mod support;
mod web;
pub mod web_runtime;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use ma_harness::driver::DriverError;
use ma_harness::mcp::McpDiscoveredTool;
use ma_harness::provider::ModelRouteResolver;
use ma_harness::registry::HarnessRegistry;
use ma_store::SessionEventNotice;
use ma_store::Store;
use ma_store::StoreError;
use ma_store::blob::BlobStore;
use ma_store::harness::{HarnessCommit, HarnessLease, MultiagentQuota};
use ma_store::sessions::SessionEventRow;
use serde_json::Value;

use self::mcp_runtime::{McpRuntime, McpRuntimeFailure};
use self::web_runtime::WebRuntime;

/// Errors returned by the harness runtime.
#[derive(Debug, thiserror::Error)]
pub enum HarnessError {
    /// A persistence operation failed.
    #[error(transparent)]
    Store(#[from] StoreError),
    /// The run lost its lease while performing an operation.
    #[error("harness lease lost {stage}")]
    LeaseLost {
        /// The stage during which the lease was found to be lost.
        stage: &'static str,
    },
    /// A pluggable harness driver reported an internal host error.
    #[error("harness driver error: {0}")]
    Driver(String),
}

impl From<DriverError> for HarnessError {
    fn from(error: DriverError) -> Self {
        match error {
            DriverError::LeaseLost { stage } => Self::LeaseLost { stage },
            DriverError::Host(message) => Self::Driver(message),
        }
    }
}

pub(super) const INTERRUPTED_RESULT: &str = "interrupted: the execution was lost before this tool finished; it was not re-run automatically";
pub(super) const UNKNOWN_TOOL_RESULT: &str = "Tool outcome unknown: operation may have committed; another attempt requires explicit authorization.";
pub(super) const DEFAULT_DENY_MESSAGE: &str = "Tool use was denied by the user.";
pub(super) const ENVIRONMENT_UNAVAILABLE: &str = "Tool execution environment is not available.";

pub(super) enum FencedOutcome<T> {
    Completed(T),
    Interrupted,
}

pub(super) enum McpDiscoveryOutcome {
    Ready(BTreeMap<String, Vec<McpDiscoveredTool>>),
    Interrupted,
    Failed(McpRuntimeFailure),
}

pub(super) struct ConfirmedMcpCall {
    pub(super) tool_use_id: String,
    pub(super) composed_name: String,
    pub(super) server_name: String,
    pub(super) tool_name: String,
    pub(super) input: Value,
}

pub(super) struct ConfirmedWebCall {
    pub(super) tool_use_id: String,
    pub(super) name: String,
    pub(super) input: Value,
}

/// Pluggable harness runtime configured with a driver registry and provider resolver.
#[derive(Clone)]
pub struct HarnessRuntime {
    store: Store,
    preview_store: Option<Store>,
    blob: Option<Arc<dyn BlobStore>>,
    resolver: Arc<dyn ModelRouteResolver>,
    registry: Arc<HarnessRegistry>,
    mcp: Option<Arc<McpRuntime>>,
    web: Option<Arc<WebRuntime>>,
    owner_id: String,
    lease_ttl_seconds: i64,
    max_model_attempts: u32,
    model_timeout: Duration,
    multiagent_quota: MultiagentQuota,
    interrupt_hub: Arc<interrupt_hub::InterruptHub>,
}

impl std::fmt::Debug for HarnessRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HarnessRuntime")
            .field("owner_id", &self.owner_id)
            .field("registry", &self.registry)
            .field("lease_ttl_seconds", &self.lease_ttl_seconds)
            .field("max_model_attempts", &self.max_model_attempts)
            .field("model_timeout", &self.model_timeout)
            .field("web_configured", &self.web.is_some())
            .finish_non_exhaustive()
    }
}

impl HarnessRuntime {
    /// Creates a runtime backed by the default [`HarnessRegistry`] (`native@1`).
    #[must_use]
    pub fn new(
        store: Store,
        resolver: Arc<dyn ModelRouteResolver>,
        owner_id: String,
        lease_ttl_seconds: i64,
        max_model_attempts: u32,
        model_timeout_seconds: u64,
    ) -> Self {
        Self {
            store,
            preview_store: None,
            blob: None,
            resolver,
            registry: Arc::new(HarnessRegistry::new()),
            mcp: None,
            web: None,
            owner_id,
            lease_ttl_seconds,
            max_model_attempts: max_model_attempts.max(1),
            model_timeout: Duration::from_secs(model_timeout_seconds.max(1)),
            multiagent_quota: MultiagentQuota {
                max_concurrent_threads: 8,
                max_threads_per_session: 64,
            },
            interrupt_hub: Arc::new(interrupt_hub::InterruptHub::new()),
        }
    }

    /// Configures per-session multiagent thread quotas enforced on delegation spawns.
    #[must_use]
    pub fn with_multiagent_quota(mut self, quota: MultiagentQuota) -> Self {
        self.multiagent_quota = quota;
        self
    }

    /// Overrides the per-attempt model timeout (intended for fine-grained scheduling and tests).
    #[must_use]
    pub fn with_model_timeout(mut self, timeout: Duration) -> Self {
        self.model_timeout = timeout.max(Duration::from_millis(1));
        self
    }

    /// Publishes ephemeral previews through a different store handle (the
    /// request/SSE store) while keeping durable writes on the runtime store.
    #[must_use]
    pub fn with_preview_store(mut self, store: Store) -> Self {
        self.preview_store = Some(store);
        self
    }

    /// Configures the executable harness driver registry used to dispatch sessions.
    #[must_use]
    pub fn with_registry(mut self, registry: Arc<HarnessRegistry>) -> Self {
        self.registry = registry;
        self
    }

    /// Configures the MCP runtime used for discovery and tool calls.
    #[must_use]
    pub fn with_mcp(mut self, mcp: Arc<McpRuntime>) -> Self {
        self.mcp = Some(mcp);
        self
    }

    /// Configures blob storage used to resolve workspace file media references.
    #[must_use]
    pub fn with_blob(mut self, blob: Arc<dyn BlobStore>) -> Self {
        self.blob = Some(blob);
        self
    }

    /// Configures the server-side web tools runtime.
    #[must_use]
    pub fn with_web(mut self, web: Arc<WebRuntime>) -> Self {
        self.web = Some(web);
        self
    }

    pub(super) fn lease_renew_interval(&self) -> Duration {
        let ttl_ms = u64::try_from(self.lease_ttl_seconds)
            .unwrap_or(0)
            .saturating_mul(1000);
        Duration::from_millis((ttl_ms / 4).max(100))
    }

    fn interrupt_hub(&self) -> &Arc<interrupt_hub::InterruptHub> {
        &self.interrupt_hub
    }

    /// Starts pumping session notifications into the interrupt hub.
    ///
    /// When the listener cannot be established the hub stays not-ready and interrupt
    /// checks fall back to direct database queries.
    pub async fn start_interrupt_notifications(
        &self,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) {
        let events = match self.store.subscribe_session_events().await {
            Ok(events) => events,
            Err(error) => {
                tracing::warn!(%error, "failed to subscribe interrupt notifications; using DB fallback");
                return;
            }
        };
        let readiness = match self.store.subscribe_listener_readiness().await {
            Ok(readiness) => readiness,
            Err(error) => {
                tracing::warn!(%error, "failed to subscribe notification readiness; using DB fallback");
                return;
            }
        };
        tokio::spawn(interrupt_hub::run_listener(
            Arc::clone(&self.interrupt_hub),
            events,
            readiness,
            shutdown,
        ));
    }

    /// Subscribes to the store's session event wakeups.
    pub async fn store_subscribe(
        &self,
    ) -> Result<tokio::sync::broadcast::Receiver<SessionEventNotice>, StoreError> {
        self.store.subscribe_session_events().await
    }

    /// Runs the bounded expired-worker recovery sweep.
    pub async fn reap_expired_worker_runs(
        &self,
        workspace_id: Option<&str>,
    ) -> Result<u64, StoreError> {
        self.store.wake_expired_worker_runs(workspace_id).await
    }

    /// Commits harness changes while recording canonical event append metrics.
    pub(super) async fn commit(
        &self,
        lease: &HarnessLease,
        commit: HarnessCommit,
    ) -> Result<Vec<SessionEventRow>, StoreError> {
        let events = commit.events.len() as u64;
        let started = std::time::Instant::now();
        let result = self.store.commit_harness(lease, commit).await;
        if result.is_ok() && events > 0 {
            crate::metrics::global().record_event_append(events, started.elapsed());
        }
        result
    }
}

#[cfg(test)]
mod tests;
