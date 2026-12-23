// SPDX-License-Identifier: Apache-2.0

//! Driver step preparation with one effective workspace runtime-settings snapshot.

use std::time::Duration;

use ma_harness::driver::{DriverStepInput, HarnessCapabilities};
use ma_harness::policy::ToolCatalog;
use ma_harness::retry::MAX_RETRY_AFTER_DELAY;
use ma_store::harness::HarnessLease;

use super::super::history::HarnessHistory;
use super::super::mcp_exposure::{McpThreadExposure, PreparedStepTools};
use super::super::subagent::ThreadContext;
use super::super::support::attempt_map;
use super::super::{HarnessError, HarnessRuntime, StepRuntimeSettings};

pub(super) struct PreparedDriverStep {
    pub(super) tools: ToolCatalog,
    pub(super) mcp_exposure: Option<McpThreadExposure>,
    pub(super) runtime_settings: StepRuntimeSettings,
    pub(super) input: DriverStepInput,
    pub(super) step_timeout: Duration,
}

impl HarnessRuntime {
    pub(super) async fn prepare_driver_step(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        capabilities: &HarnessCapabilities,
        history: &mut HarnessHistory,
        idle_requires_action: bool,
    ) -> Result<Option<PreparedDriverStep>, HarnessError> {
        let runtime_settings = self.resolve_workspace_settings(&lease.workspace_id).await?;
        let Some(prepared) = self
            .prepare_step_tools(lease, ctx, capabilities, runtime_settings)
            .await?
        else {
            return Ok(None);
        };
        let PreparedStepTools {
            tools,
            discovered_mcp,
            mcp_exposure,
        } = prepared;
        let memory_stores =
            super::super::resources::load_memory_store_resources(&self.store, lease).await?;
        let skills = super::super::resources::load_skill_resources(
            &self.store,
            &lease.workspace_id,
            &ctx.thread.agent_snapshot,
        )
        .await?;
        let thread_attempts = history.attempts_for_thread(&lease.thread_id);
        let input = DriverStepInput {
            workspace_id: lease.workspace_id.clone(),
            session_id: ctx.session.id.clone(),
            thread_id: lease.thread_id.clone(),
            session_status: ctx.effective_status().to_owned(),
            idle_requires_action,
            agent_snapshot: ctx.thread.agent_snapshot.clone(),
            events: history.thread_events_arc(&lease.thread_id),
            attempts: attempt_map(&thread_attempts),
            discovered_mcp,
            mcp_exposure: mcp_exposure
                .as_ref()
                .map(|exposure| exposure.plan.clone())
                .unwrap_or_default(),
            memory_stores,
            skills,
            max_attempts: runtime_settings.max_model_attempts,
            step_timeout: runtime_settings.model_timeout,
        };
        let step_timeout = driver_step_timeout(
            capabilities.compaction,
            runtime_settings.max_model_attempts,
            runtime_settings.model_timeout,
        );
        Ok(Some(PreparedDriverStep {
            tools,
            mcp_exposure,
            runtime_settings,
            input,
            step_timeout,
        }))
    }
}

fn driver_step_timeout(
    compaction: bool,
    max_model_attempts: u32,
    model_timeout: Duration,
) -> Duration {
    let attempts = max_model_attempts.max(1);
    let retry_budget = MAX_RETRY_AFTER_DELAY.saturating_mul(attempts.saturating_sub(1));
    let slack = model_timeout.min(Duration::from_secs(5));
    let compaction_budget = if compaction {
        model_timeout
    } else {
        Duration::ZERO
    };
    model_timeout
        .saturating_mul(attempts)
        .saturating_add(retry_budget)
        .saturating_add(compaction_budget)
        .saturating_add(slack)
}
