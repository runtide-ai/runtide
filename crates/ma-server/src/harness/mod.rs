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
mod transitions;
mod web;
pub mod web_runtime;

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use ma_harness::driver::DriverError;
use ma_harness::mcp::McpDiscoveredTool;
use ma_harness::provider::ModelRouteResolver;
use ma_harness::registry::HarnessRegistry;
use ma_harness::thinking::ThinkingContentPolicy;
use ma_store::SessionEventNotice;
use ma_store::Store;
use ma_store::StoreError;
use ma_store::blob::BlobStore;
use ma_store::harness::{HarnessCommit, HarnessLease, MultiagentQuota};
use ma_store::sessions::SessionEventRow;
use serde_json::Value;

use crate::runtime_settings::{RuntimeSettingsOverrides, effective_thinking_policy};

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
    /// Stored workspace runtime settings could not be resolved.
    #[error("workspace runtime settings error: {0}")]
    Settings(String),
}

/// Effective per-workspace runtime settings snapshotted for one harness step
/// or server-executed tool/multiagent operation.
#[derive(Debug, Clone, Copy)]
pub(super) struct StepRuntimeSettings {
    pub(super) overrides: RuntimeSettingsOverrides,
    pub(super) thinking_content: ThinkingContentPolicy,
    pub(super) max_model_attempts: u32,
    pub(super) model_timeout: Duration,
    pub(super) multiagent_quota: MultiagentQuota,
}

impl From<DriverError> for HarnessError {
    fn from(error: DriverError) -> Self {
        match error {
            DriverError::LeaseLost { stage, usage } => {
                if let Some(usage) = usage {
                    tracing::debug!(
                        stage,
                        input_tokens = usage.input_tokens.unwrap_or(0),
                        output_tokens = usage.output_tokens.unwrap_or(0),
                        "lease lost after provider reported usage; stale owner cannot bill it"
                    );
                }
                Self::LeaseLost { stage }
            }
            DriverError::Host(message) => Self::Driver(message),
        }
    }
}

pub(super) use ma_harness::step_commit::{DEFAULT_DENY_MESSAGE, UNKNOWN_TOOL_RESULT};
pub(super) const INTERRUPTED_RESULT: &str = "interrupted: the execution was lost before this tool finished; it was not re-run automatically";
pub(super) const ENVIRONMENT_UNAVAILABLE: &str = "Tool execution environment is not available.";

pub(super) enum FencedOutcome<T> {
    Completed(T),
    Interrupted,
}

pub(super) enum McpDiscoveryOutcome {
    Ready {
        tools: BTreeMap<String, Vec<McpDiscoveredTool>>,
        degraded: Vec<McpRuntimeFailure>,
    },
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
    thinking_content_default: ThinkingContentPolicy,
    multiagent_quota: MultiagentQuota,
    interrupt_hub: Arc<interrupt_hub::InterruptHub>,
    session_fanout: Option<Arc<crate::session_fanout::SessionEventFanout>>,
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
            thinking_content_default: ThinkingContentPolicy::disabled(),
            multiagent_quota: MultiagentQuota {
                max_concurrent_threads: 8,
                max_threads_per_session: 64,
            },
            interrupt_hub: Arc::new(interrupt_hub::InterruptHub::new()),
            session_fanout: None,
        }
    }

    /// Attaches the local SSE fan-out registry so committed harness events push
    /// directly to active local subscribers after transaction commit.
    #[must_use]
    pub fn with_session_fanout(
        mut self,
        session_fanout: Arc<crate::session_fanout::SessionEventFanout>,
    ) -> Self {
        self.session_fanout = Some(session_fanout);
        self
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

    /// Configures the deployment-default thinking-content policy (ADR 0059).
    ///
    /// Workspaces without an explicit override inherit `policy.enabled`; each
    /// harness step resolves the workspace override before building its host.
    #[must_use]
    pub fn with_thinking_content_policy(mut self, policy: ThinkingContentPolicy) -> Self {
        self.thinking_content_default = policy;
        self
    }

    /// Loads explicit workspace runtime-setting overrides for one operation.
    pub(super) async fn load_runtime_overrides(
        &self,
        workspace_id: &str,
    ) -> Result<RuntimeSettingsOverrides, HarnessError> {
        let Some(stored) = self
            .store
            .get_workspace_runtime_settings(workspace_id)
            .await?
        else {
            return Ok(RuntimeSettingsOverrides::default());
        };
        RuntimeSettingsOverrides::from_stored_json(&stored).map_err(|error| {
            tracing::error!(%error, "stored workspace runtime settings are invalid");
            HarnessError::Settings("stored workspace runtime settings are invalid".to_owned())
        })
    }

    /// Merges explicit overrides onto the runtime's deployment defaults.
    pub(super) fn resolve_step_settings(
        &self,
        overrides: RuntimeSettingsOverrides,
    ) -> StepRuntimeSettings {
        let thinking_content = effective_thinking_policy(overrides, self.thinking_content_default);
        let max_model_attempts = overrides
            .harness_max_model_attempts
            .unwrap_or(self.max_model_attempts)
            .max(1);
        let model_timeout = overrides
            .harness_model_timeout_seconds
            .map_or(self.model_timeout, |seconds| {
                Duration::from_secs(seconds.max(1))
            });
        let base = self.multiagent_quota;
        let multiagent_quota = MultiagentQuota {
            max_concurrent_threads: overrides
                .multiagent_max_concurrent_threads
                .map_or(base.max_concurrent_threads, i64::from),
            max_threads_per_session: overrides
                .multiagent_max_threads_per_session
                .map_or(base.max_threads_per_session, i64::from),
        };
        StepRuntimeSettings {
            overrides,
            thinking_content,
            max_model_attempts,
            model_timeout,
            multiagent_quota,
        }
    }

    /// Resolves effective settings for the workspace's next harness step.
    pub(super) async fn resolve_workspace_settings(
        &self,
        workspace_id: &str,
    ) -> Result<StepRuntimeSettings, HarnessError> {
        let overrides = self.load_runtime_overrides(workspace_id).await?;
        Ok(self.resolve_step_settings(overrides))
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

    /// Builds the session-notification listener that pumps events into the
    /// interrupt hub until shutdown.
    ///
    /// Returns `None` when subscriptions cannot be established; the hub stays
    /// not-ready and interrupt checks fall back to direct database queries.
    /// Callers own the returned future so server shutdown can supervise and join it.
    pub async fn interrupt_notification_listener(
        &self,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> Option<impl Future<Output = ()> + Send + 'static> {
        let events = match self.store.subscribe_session_events().await {
            Ok(events) => events,
            Err(error) => {
                tracing::warn!(%error, "failed to subscribe interrupt notifications; using DB fallback");
                return None;
            }
        };
        let readiness = match self.store.subscribe_listener_readiness().await {
            Ok(readiness) => readiness,
            Err(error) => {
                tracing::warn!(%error, "failed to subscribe notification readiness; using DB fallback");
                return None;
            }
        };
        Some(interrupt_hub::run_listener(
            Arc::clone(&self.interrupt_hub),
            events,
            readiness,
            shutdown,
        ))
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
        if let Ok(rows) = &result {
            if events > 0 {
                crate::metrics::global().record_event_append(events, started.elapsed());
            }
            if let Some(fanout) = &self.session_fanout
                && !rows.is_empty()
            {
                fanout.publish_committed(&lease.session_id, rows);
            }
        }
        result
    }
}

#[cfg(test)]
mod tests;
