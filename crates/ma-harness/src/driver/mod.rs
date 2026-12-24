// SPDX-License-Identifier: Apache-2.0

//! Executable pluggable `HarnessDriver` and controlled `HarnessHost` contract (ADR 0036).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

use crate::mcp_types::McpDiscoveredTool;
use crate::model::ModelUsage;
use crate::policy::{
    EvaluatedPermission, PermissionPolicy, ToolCatalog, active_mcp_server_names,
    is_delegation_tool_name, is_mcp_meta_tool_name,
};
use crate::provider::{ModelOutput, ModelProviderRoute, ProviderFailure};
use crate::thinking::{ThinkingContentBlock, ThinkingContentPolicy};

mod compaction;
mod multiagent;
mod step_input;
pub use self::compaction::{CompactionTrigger, DriverCompaction};
use self::multiagent::{snapshot_has_multiagent, validate_resolved_multiagent_snapshot};
pub use self::step_input::DriverStepInput;

/// Execution lane for a harness driver.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HarnessLane {
    /// Server-side loop delegating built-in tools to workers over Environment Work (ADR 0001).
    ServerLoop,
}

/// Capabilities declared by a harness driver for fail-closed admission checks.
///
/// Control-plane hard-enforced gates:
/// - `server_loop`: enforced at [`crate::registry::HarnessRegistry::register`] and admission time.
/// - `worker_tool_dispatch`, `custom_tools`, `tool_confirmation`, `mcp_tools`: enforced fail-closed
///   at agent creation/update, Admin binding, and session execution/tool commit time.
/// - `mcp_tool_exposure`: driver-cooperative runtime gate for deferred MCP exposure; drivers
///   without it remain eager-only and never receive internal MCP meta-tools.
/// - `subagents`: enforced fail-closed at session execution time via
///   [`HarnessCapabilities::validate_session_execution`] so Anthropic `/v1/agents` CRUD can still
///   persist `multiagent` metadata without silently executing it on unsupported drivers.
///
/// Driver-cooperative advertised metadata:
/// - `steering`, `interrupt`, `compaction`: advertised to operators and honored by cooperating
///   drivers via [`HarnessHost`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessCapabilities {
    /// Executes the turn loop on the control-plane server.
    pub server_loop: bool,
    /// Dispatches built-in tools to external workers over the Environment Work protocol.
    pub worker_tool_dispatch: bool,
    /// Supports mid-turn steering messages.
    pub steering: bool,
    /// Supports prompt cancellation on `user.interrupt`.
    pub interrupt: bool,
    /// Supports client-executed custom tools.
    pub custom_tools: bool,
    /// Supports `always_ask` tool confirmation flows.
    pub tool_confirmation: bool,
    /// Supports server-side MCP tool discovery and invocation.
    pub mcp_tools: bool,
    /// Supports deferred MCP tool exposure and internal MCP meta-tools.
    pub mcp_tool_exposure: bool,
    /// Supports subagent/task spawning.
    pub subagents: bool,
    /// Supports thread context compaction.
    pub compaction: bool,
}

impl HarnessCapabilities {
    /// Capabilities supported by the built-in `native@1` driver.
    #[must_use]
    pub const fn native_v1() -> Self {
        Self {
            server_loop: true,
            worker_tool_dispatch: true,
            steering: true,
            interrupt: true,
            custom_tools: true,
            tool_confirmation: true,
            mcp_tools: true,
            mcp_tool_exposure: true,
            subagents: true,
            compaction: true,
        }
    }

    /// Validates that an agent configuration does not require control-plane capabilities missing
    /// from this driver at creation, update, or Admin binding time.
    ///
    /// Fails closed for `server_loop`, built-in `worker_tool_dispatch`, `custom_tools`,
    /// `tool_confirmation` (`always_ask`), and active `mcp_tools`. `multiagent` execution is
    /// checked separately in [`Self::validate_session_execution`] so official Anthropic
    /// `/v1/agents` CRUD can continue persisting `multiagent` fields on `native@1`.
    /// `mcp_tool_exposure` is a runtime gate only: exposure mode is deployment policy, not
    /// snapshot data, so drivers without it stay eager legacy instead of rejecting snapshots.
    pub fn validate_agent_snapshot(&self, snapshot: &Value) -> Result<(), String> {
        if !self.server_loop {
            return Err("selected harness does not support server-loop execution".to_owned());
        }
        ToolCatalog::validate_snapshot_tools(snapshot).map_err(|error| match error {
            crate::HarnessError::InvalidData(message) => message,
            other => other.to_string(),
        })?;
        let catalog = ToolCatalog::from_snapshot(snapshot);
        if !self.worker_tool_dispatch && catalog.has_builtin_tools() {
            return Err(
                "selected harness does not support worker built-in tool dispatch".to_owned(),
            );
        }
        if !self.custom_tools && catalog.custom.values().any(|is_custom| *is_custom) {
            return Err("selected harness does not support custom tools".to_owned());
        }
        if !self.tool_confirmation && snapshot_requires_confirmation(snapshot, &catalog) {
            return Err(
                "selected harness does not support tool confirmation (always_ask) policies"
                    .to_owned(),
            );
        }
        if !self.mcp_tools && !active_mcp_server_names(snapshot).is_empty() {
            return Err("selected harness does not support MCP toolsets".to_owned());
        }
        Ok(())
    }

    /// Validates that a session snapshot is admissible for live execution by this driver.
    ///
    /// Runs [`Self::validate_agent_snapshot`] and additionally rejects `multiagent` configurations
    /// when `subagents` is `false` so multiagent configs are never silently ignored at runtime.
    pub fn validate_session_execution(&self, snapshot: &Value) -> Result<(), String> {
        self.validate_agent_snapshot(snapshot)?;
        if snapshot_has_multiagent(snapshot) {
            if !self.subagents {
                return Err(
                    "selected harness does not support multiagent/subagent execution".to_owned(),
                );
            }
            validate_resolved_multiagent_snapshot(snapshot)?;
        }
        Ok(())
    }

    /// Builds the control plane's authoritative [`ToolCatalog`] gated by these capabilities.
    ///
    /// Tool families or confirmation policies unsupported by this driver are stripped so a
    /// misbehaving driver cannot trigger built-in worker dispatch, custom tools, MCP execution,
    /// or `always_ask` flows it does not support.
    pub fn authoritative_tool_catalog(
        &self,
        snapshot: &Value,
        discovered_mcp: &BTreeMap<String, Vec<McpDiscoveredTool>>,
    ) -> Result<ToolCatalog, crate::HarnessError> {
        let empty = BTreeMap::new();
        let mcp = if self.mcp_tools {
            discovered_mcp
        } else {
            &empty
        };
        let mut catalog = ToolCatalog::from_snapshot_with_mcp(snapshot, mcp)?;
        self.filter_tool_catalog(&mut catalog);
        Ok(catalog)
    }

    /// Filters a derived [`ToolCatalog`] in place to the tool families and policies this driver
    /// supports. Also removes unsupported tool definitions so drivers cannot advertise tools they
    /// cannot execute or confirm.
    pub fn filter_tool_catalog(&self, catalog: &mut ToolCatalog) {
        if !self.worker_tool_dispatch {
            let (custom, mcp) = (&catalog.custom, &catalog.mcp);
            catalog.policies.retain(|name, _| {
                custom.contains_key(name)
                    || mcp.contains_key(name)
                    || is_delegation_tool_name(name)
                    || is_mcp_meta_tool_name(name)
            });
        }
        if !self.subagents {
            catalog
                .policies
                .retain(|name, _| !is_delegation_tool_name(name));
        }
        if !self.custom_tools {
            let custom = &catalog.custom;
            catalog
                .policies
                .retain(|name, _| !custom.contains_key(name));
            catalog.custom.clear();
        }
        if !self.mcp_tools {
            let mcp = &catalog.mcp;
            catalog.policies.retain(|name, _| !mcp.contains_key(name));
            catalog.clear_mcp_toolsets();
        }
        if !self.tool_confirmation {
            catalog
                .policies
                .retain(|_, policy| *policy != PermissionPolicy::AlwaysAsk);
        }
        let policies = &catalog.policies;
        catalog
            .tools
            .retain(|entry| policies.contains_key(entry.name()));
        if catalog.stable_base_tool_count() > catalog.tools.len() {
            catalog.reset_stable_base_tool_count();
        }
    }
}

fn snapshot_requires_confirmation(snapshot: &Value, catalog: &ToolCatalog) -> bool {
    if catalog
        .policies
        .keys()
        .any(|name| catalog.permission(name) == EvaluatedPermission::Ask)
    {
        return true;
    }
    let Some(entries) = snapshot.get("tools").and_then(Value::as_array) else {
        return false;
    };
    for entry in entries {
        if entry.get("type").and_then(Value::as_str) != Some("mcp_toolset") {
            continue;
        }
        let default_ask = entry
            .get("default_config")
            .and_then(|cfg| cfg.get("permission_policy"))
            .and_then(|pol| pol.get("type"))
            .and_then(Value::as_str)
            == Some("always_ask");
        if default_ask {
            return true;
        }
        if entry
            .get("configs")
            .and_then(Value::as_array)
            .is_some_and(|configs| {
                configs.iter().any(|cfg| {
                    cfg.get("permission_policy")
                        .and_then(|pol| pol.get("type"))
                        .and_then(Value::as_str)
                        == Some("always_ask")
                })
            })
        {
            return true;
        }
    }
    false
}

/// Publicly inspectable metadata describing one registered harness driver.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessDescriptor {
    /// Stable harness implementation identifier (for example `"native"`).
    pub id: String,
    /// Protocol version number (starts at `1`).
    pub version: i32,
    /// Execution lane.
    pub lane: HarnessLane,
    /// Operator-facing summary of the driver.
    pub description: String,
    /// Capability matrix enforced fail-closed at binding and execution time.
    pub capabilities: HarnessCapabilities,
}

/// Metadata supplied by a driver when recording the start of a model/reasoning attempt.
#[derive(Debug, Clone)]
pub struct DriverAttemptStart {
    /// Provider id (or external driver id).
    pub provider_id: String,
    /// Wire model id (or external target id).
    pub wire_model: String,
    /// Rendered system prompt (hashed by host into `request_manifest`).
    pub system_prompt: String,
    /// Number of projected messages in this step.
    pub message_count: usize,
    /// Number of exposed tools in this step.
    pub tool_count: usize,
    /// Deterministic SHA-256 fingerprint of the exposed tool catalog for this step.
    pub tools_sha256: String,
}

/// Identifiers assigned by the control plane when an attempt starts.
#[derive(Debug, Clone)]
pub struct DriverAttemptRef {
    /// Canonical `span.model_request_start` event id.
    pub start_id: String,
    /// Internal `harness_model_attempts` row id.
    pub attempt_id: String,
    /// Provider id recorded for this attempt.
    pub provider_id: String,
    /// Wire model id recorded for this attempt.
    pub wire_model: String,
    /// Canonical request manifest JSON.
    pub manifest: Value,
}

/// Result of calling [`HarnessHost::begin_attempt`].
#[derive(Debug, Clone)]
pub enum AttemptStartOutcome {
    /// Attempt started and committed; driver may now stream output.
    Started(DriverAttemptRef),
    /// An unhandled `user.interrupt` arrived before the attempt could start.
    Interrupted,
}

/// Retry record emitted when a retryable attempt fails and the driver will back off.
#[derive(Debug, Clone)]
pub struct DriverAttemptRetry {
    /// Attempt identifiers returned by [`HarnessHost::begin_attempt`].
    pub attempt: DriverAttemptRef,
    /// Classified failure details.
    pub failure: ProviderFailure,
    /// Usage reported by the provider before the attempt failed, if any.
    pub usage: Option<ModelUsage>,
}

/// Successful step output handed back to the control plane's single writer.
///
/// Tool permission policies and tool classifications are never accepted from the driver;
/// the control plane evaluates [`ModelOutput::tool_calls`] against its own authoritative
/// [`ToolCatalog`] derived from the frozen agent snapshot and discovered MCP tools.
#[derive(Debug, Clone)]
pub struct DriverStepOutput {
    /// Attempt identifiers assigned when the attempt began.
    pub attempt: DriverAttemptRef,
    /// Canonical extracted model output (texts, reasoning flag, tool calls, usage).
    pub output: ModelOutput,
    /// Pre-allocated `agent.thinking` preview event id, if emitted.
    pub thinking_event_id: Option<String>,
    /// Completed readable reasoning blocks for optional `runtide.thinking` commits.
    pub thinking_blocks: Vec<ThinkingContentBlock>,
    /// Pre-allocated `agent.message` preview event id, if emitted.
    pub message_event_id: Option<String>,
    /// Malformed tool call argument errors keyed by raw provider tool call id.
    pub invalid_tool_inputs: HashMap<String, String>,
}

/// Failed step details handed back to the control plane's single writer.
#[derive(Debug, Clone)]
pub struct DriverStepFailure {
    /// Attempt identifiers if the failure occurred after `begin_attempt`.
    pub attempt: Option<DriverAttemptRef>,
    /// Classified failure details.
    pub failure: ProviderFailure,
    /// Whether retry budget was exhausted (maps to `idle(retries_exhausted)` vs `terminated`).
    pub exhausted: bool,
    /// Usage reported by the provider before the attempt failed, if any.
    pub usage: Option<ModelUsage>,
}

/// Interrupted attempt details handed back to the control plane's single writer.
#[derive(Debug, Clone)]
pub struct DriverAttemptInterrupt {
    /// Attempt identifiers assigned when the attempt began.
    pub attempt: DriverAttemptRef,
    /// Usage reported by the provider before the interrupt was observed, if any.
    pub usage: Option<ModelUsage>,
}

/// Outcome returned by [`HarnessDriver::execute_step`].
#[derive(Debug, Clone)]
pub enum DriverStepOutcome {
    /// Step completed and produced canonical assistant output/tool calls.
    Completed(Box<DriverStepOutput>),
    /// Step was interrupted before an attempt was committed.
    InterruptedBeforeAttempt,
    /// Step was interrupted after an attempt was committed and needs abort cleanup.
    InterruptedAttempt(Box<DriverAttemptInterrupt>),
    /// Step failed terminally or exhausted retries.
    Failed(Box<DriverStepFailure>),
}

/// Errors that abort driver execution outside normal model failures.
#[derive(Debug, Error)]
pub enum DriverError {
    /// The control plane lost its run lease while the driver was active.
    #[error("harness lease lost {stage}")]
    LeaseLost {
        /// Stage during which lease loss was observed.
        stage: &'static str,
        /// Usage reported by the provider before lease loss was observed, if any.
        ///
        /// The stale owner cannot bill it (writes are lease-fenced); it is surfaced so callers
        /// that do not fence writes can still account for the consumed request.
        usage: Option<ModelUsage>,
    },
    /// Internal host persistence or coordination error.
    #[error("harness host error: {0}")]
    Host(String),
}

/// Controlled control-plane ports passed to a [`HarnessDriver`].
///
/// Drivers never receive direct database handles, KMS keys, Vault secrets, or HTTP contexts.
#[async_trait]
pub trait HarnessHost: Send + Sync {
    /// Resolves an agent model value to a provider route.
    fn resolve_model(&self, model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure>;

    /// Returns whether an unhandled `user.interrupt` is currently pending for this session.
    async fn check_interrupt(&self) -> Result<bool, DriverError>;

    /// Renews the current harness run lease; returns `false` when the lease was lost.
    async fn renew_lease(&self) -> Result<bool, DriverError>;

    /// Resolves a workspace-scoped file reference into inline base64 media for model requests.
    ///
    /// Returning `None` (the default) lets projection emit an explicit unavailable placeholder.
    async fn resolve_media_file(
        &self,
        file_id: &str,
    ) -> Result<Option<crate::media::ResolvedMediaFile>, DriverError> {
        let _ = file_id;
        Ok(None)
    }

    /// Recommended interval between periodic lease renewals during long steps.
    fn lease_renew_interval(&self) -> Duration;

    /// Returns the immutable thinking-content policy snapshot for the next attempt.
    ///
    /// Hosts capture the deployment configuration at the attempt boundary; the
    /// default keeps the optional ADR 0059 extension disabled.
    fn thinking_content_policy(&self) -> ThinkingContentPolicy {
        ThinkingContentPolicy::disabled()
    }

    /// Optional context window override for a resolved model route.
    ///
    /// The harness reads no environment variables; hosts that need deployment-specific
    /// window overrides can override this method. Unknown models otherwise pass through.
    fn context_window_override(&self, _provider_id: &str, _wire_model: &str) -> Option<u64> {
        None
    }

    /// Publishes a best-effort lossy SSE preview frame (`event_start` / `event_delta`).
    async fn emit_preview(&self, event: &str, data: Value);

    /// Atomically opens a model attempt (`session.status_running` if needed +
    /// `span.model_request_start` + `harness_model_attempts(state='started')`).
    async fn begin_attempt(
        &self,
        start: DriverAttemptStart,
    ) -> Result<AttemptStartOutcome, DriverError>;

    /// Records a failed retryable attempt and transitions the session to `rescheduling`.
    async fn record_attempt_retry(&self, retry: DriverAttemptRetry) -> Result<(), DriverError>;

    /// Appends a context-compaction checkpoint and records the compaction model call's usage.
    ///
    /// Hosts that cannot persist checkpoints reject this call so drivers advertising
    /// `compaction` fail loudly instead of silently dropping summaries.
    async fn commit_compaction(&self, compaction: DriverCompaction) -> Result<(), DriverError> {
        let _ = compaction;
        Err(DriverError::Host(
            "harness host does not support context compaction checkpoints".to_owned(),
        ))
    }
}

/// Executable pluggable harness driver pinned by `(id, version)`.
#[async_trait]
pub trait HarnessDriver: Send + Sync {
    /// Stable metadata and capability descriptor.
    fn descriptor(&self) -> HarnessDescriptor;

    /// Stable implementation id (convenience wrapper over `descriptor().id`).
    fn id(&self) -> &str;

    /// Protocol version (convenience wrapper over `descriptor().version`).
    fn version(&self) -> i32;

    /// Executes one turn step through the controlled [`HarnessHost`] ports.
    async fn execute_step(
        &self,
        host: &dyn HarnessHost,
        input: &DriverStepInput,
    ) -> Result<DriverStepOutcome, DriverError>;

    /// Gracefully releases any persistent driver resources (such as pooled subprocesses) on
    /// server shutdown.
    async fn shutdown(&self) {}
}
