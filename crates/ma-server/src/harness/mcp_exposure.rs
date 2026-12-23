// SPDX-License-Identifier: Apache-2.0

//! Frozen per-thread MCP exposure baseline preparation (ADR 0053 Phase 3).

use std::collections::BTreeMap;

use ma_harness::driver::HarnessCapabilities;
use ma_harness::mcp::McpDiscoveredTool;
use ma_harness::policy::{McpExposurePlan, ToolCatalog};
use ma_store::harness::{HarnessLease, HarnessMcpToolStateWrite};
use serde_json::Value;

use super::subagent::ThreadContext;
use super::{HarnessError, HarnessRuntime, McpDiscoveryOutcome, StepRuntimeSettings};

pub(super) mod support;
use self::support::{
    baseline_fingerprint_with_base, compute_mcp_baseline_with_base,
    deferred_servers_from_server_modes, filter_active_tools,
};

/// Frozen MCP exposure plan and persisted baseline/activation state for one thread.
#[derive(Debug, Clone)]
pub(super) struct McpThreadExposure {
    pub(super) plan: McpExposurePlan,
    pub(super) state: HarnessMcpToolStateWrite,
    /// Whether this step is using a transiently degraded discovery catalog.
    pub(super) degraded: bool,
}

/// Catalog, discovered MCP tools, and optional frozen exposure prepared for one step.
#[derive(Debug)]
pub(super) struct PreparedStepTools {
    pub(super) tools: ToolCatalog,
    pub(super) discovered_mcp: BTreeMap<String, Vec<McpDiscoveredTool>>,
    pub(super) mcp_exposure: Option<McpThreadExposure>,
}

impl HarnessRuntime {
    /// Discovers MCP tools and builds the authoritative catalog plus frozen exposure plan.
    pub(super) async fn prepare_step_tools(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        capabilities: &HarnessCapabilities,
        runtime_settings: StepRuntimeSettings,
    ) -> Result<Option<PreparedStepTools>, HarnessError> {
        let effective_session = ctx.effective_session_for_thread();
        let (discovered_mcp, degraded_discovery) = if capabilities.mcp_tools {
            match Box::pin(self.discover_mcp_tools(
                lease,
                &effective_session,
                runtime_settings.overrides,
            ))
            .await?
            {
                McpDiscoveryOutcome::Ready { tools, degraded } => {
                    let degraded_discovery = !degraded.is_empty();
                    if degraded_discovery {
                        self.report_mcp_degraded(lease, &degraded).await?;
                    }
                    (tools, degraded_discovery)
                }
                McpDiscoveryOutcome::Interrupted => {
                    self.cancel_after_interrupt(lease, ctx).await?;
                    return Ok(None);
                }
                McpDiscoveryOutcome::Failed(failure) => {
                    self.fail_mcp_terminal(lease, ctx, &failure).await?;
                    return Ok(None);
                }
            }
        } else {
            (BTreeMap::new(), false)
        };
        let mut tools = match capabilities
            .authoritative_tool_catalog(&ctx.thread.agent_snapshot, &discovered_mcp)
        {
            Ok(tools) => tools,
            Err(error) => {
                self.terminate_harness_error(lease, ctx, &error.to_string())
                    .await?;
                return Ok(None);
            }
        };
        let mcp_exposure = if capabilities.mcp_tool_exposure && self.mcp.is_some() {
            self.prepare_mcp_exposure(
                lease,
                ctx,
                &tools,
                degraded_discovery,
                runtime_settings.overrides,
            )
            .await?
        } else {
            None
        };
        if let Some(exposure) = &mcp_exposure {
            tools.apply_mcp_exposure(&exposure.plan);
            tracing::debug!(
                baseline_fingerprint = %exposure.state.baseline_fingerprint,
                deferred_servers = exposure.plan.deferred_server_count(),
                "applied frozen MCP exposure plan"
            );
        }
        Ok(Some(PreparedStepTools {
            tools,
            discovered_mcp,
            mcp_exposure,
        }))
    }

    /// Loads or computes the frozen per-thread MCP exposure baseline.
    ///
    /// Returns `None` when no MCP runtime is configured or the thread snapshot
    /// has no active MCP servers, preserving legacy eager behavior.
    pub(super) async fn prepare_mcp_exposure(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        catalog: &ToolCatalog,
        degraded: bool,
        overrides: crate::runtime_settings::RuntimeSettingsOverrides,
    ) -> Result<Option<McpThreadExposure>, HarnessError> {
        let Some(mcp) = &self.mcp else {
            return Ok(None);
        };
        let config = mcp.effective_exposure_config(overrides);
        let base_limits = mcp.effective_discovery_limits(overrides);
        let base_ttl = mcp.discovery_cache_config().ttl;
        let snapshot = &ctx.thread.agent_snapshot;
        let Some(fingerprint) =
            baseline_fingerprint_with_base(snapshot, &config, base_limits, base_ttl)
        else {
            return Ok(None);
        };
        let existing = self
            .store
            .get_harness_mcp_tool_state(&lease.workspace_id, &lease.session_id, &lease.thread_id)
            .await?;
        if let Some(row) = existing.filter(|row| row.baseline_fingerprint == fingerprint) {
            let deferred = deferred_servers_from_server_modes(&row.server_modes);
            let active_tools = filter_active_tools(&row.active_tools, &deferred, catalog);
            let state = HarnessMcpToolStateWrite {
                mode: row.mode,
                server_modes: row.server_modes,
                deferred_summary: row.deferred_summary,
                active_tools: Value::Array(
                    active_tools.iter().cloned().map(Value::String).collect(),
                ),
                baseline_fingerprint: row.baseline_fingerprint,
            };
            let plan = McpExposurePlan {
                deferred_servers: deferred,
                active_tools: active_tools.clone(),
                deferred_summary: state.deferred_summary.clone(),
            };
            return Ok(Some(McpThreadExposure {
                plan,
                state,
                degraded,
            }));
        }
        if degraded {
            // Never freeze an exposure baseline from an incomplete discovery:
            // keep available eager tools for this step and retry next step.
            return Ok(None);
        }
        let Some(baseline) =
            compute_mcp_baseline_with_base(snapshot, catalog, &config, base_limits, base_ttl)
        else {
            return Ok(None);
        };
        let state = HarnessMcpToolStateWrite {
            mode: baseline.mode.to_owned(),
            server_modes: baseline.server_modes,
            deferred_summary: baseline.deferred_summary,
            active_tools: Value::Array(Vec::new()),
            baseline_fingerprint: baseline.fingerprint,
        };
        self.store
            .upsert_harness_mcp_tool_state(
                &lease.workspace_id,
                &lease.session_id,
                &lease.thread_id,
                &state,
            )
            .await?;
        let plan = McpExposurePlan {
            deferred_servers: baseline.deferred_servers,
            active_tools: Vec::new(),
            deferred_summary: state.deferred_summary.clone(),
        };
        Ok(Some(McpThreadExposure {
            plan,
            state,
            degraded: false,
        }))
    }
}
