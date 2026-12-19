// SPDX-License-Identifier: Apache-2.0

//! Control-plane harness turn loop: recovery, admission, budget, and driver dispatch.

use std::collections::BTreeMap;
use std::time::Duration;

use ma_harness::context::MemoryStoreResource;
use ma_harness::driver::{DriverStepInput, DriverStepOutcome};
use ma_harness::events;
use ma_harness::policy::ToolCatalog;
use ma_harness::retry::MAX_RETRY_AFTER_DELAY;
use ma_store::harness::{
    ClaimedRun, HarnessAttemptWrite, HarnessCommit, HarnessLease, HarnessRunUpdate,
    HarnessSessionUpdate, HarnessToolCallRow,
};
use serde_json::{Value, json};

use super::history::HarnessHistory;
use super::host::ServerHarnessHost;
use super::recovery::RecoveryAction;
use super::support::{
    attempt_map, has_unhandled_interrupt, is_open_call, model_usage, new_event, route_result_parts,
    stop_reason_type,
};
use super::{HarnessError, HarnessRuntime, McpDiscoveryOutcome};

impl HarnessRuntime {
    /// Claims up to `limit` runnable harness runs in one store transaction.
    pub async fn claim_runs(
        &self,
        workspace_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<ClaimedRun>, ma_store::StoreError> {
        self.store
            .claim_harness_runs_batch(workspace_id, &self.owner_id, self.lease_ttl_seconds, limit)
            .await
    }

    /// Processes one run that was already claimed by the dispatcher.
    pub async fn run_claimed(&self, claimed: ClaimedRun) -> Result<(), HarnessError> {
        let run = crate::metrics::global().track_harness_run();
        let result = self.process(claimed).await;
        run.finish();
        result
    }

    /// Claims and runs one harness run (or returns false when none is runnable).
    pub async fn run_once(&self, workspace_id: Option<&str>) -> Result<bool, HarnessError> {
        let claimed = self
            .store
            .claim_harness_run(workspace_id, &self.owner_id, self.lease_ttl_seconds)
            .await?;
        let Some(claimed) = claimed else {
            return Ok(false);
        };
        match self.run_claimed(claimed).await {
            Ok(()) => Ok(true),
            Err(error) => {
                tracing::warn!(error = %error, "harness run processing failed");
                Ok(true)
            }
        }
    }

    async fn process(&self, claimed: ClaimedRun) -> Result<(), HarnessError> {
        let lease = claimed.lease;
        let interrupt = self.interrupt_hub().subscribe(&lease.session_id);
        let mut history = HarnessHistory::new();
        loop {
            if !self
                .store
                .renew_harness_lease(&lease, self.lease_ttl_seconds)
                .await?
            {
                return Ok(());
            }
            let (mut session, primary) = self
                .store
                .harness_session_context(&lease.workspace_id, &lease.session_id)
                .await?;
            if session.archived_at.is_some() {
                return Ok(());
            }
            let Some(driver) = self.resolve_admitted_driver(&lease, &session).await? else {
                return Ok(());
            };
            history.refresh(&self.store, &lease).await?;
            let all_calls = self
                .store
                .list_session_tool_calls(&lease.workspace_id, &lease.session_id)
                .await?;
            let open_calls: Vec<HarnessToolCallRow> = all_calls
                .into_iter()
                .filter(|call| is_open_call(&call.state))
                .collect();

            if self.close_stale_attempts(&lease, &mut history).await? {
                continue;
            }

            let stop_type = stop_reason_type(&session);
            let idle_requires_action =
                session.status == "idle" && stop_type.as_deref() == Some("requires_action");
            let interrupt_applies = matches!(session.status.as_str(), "running" | "rescheduling");
            if has_unhandled_interrupt(history.events(), lease.turn_start_seq)
                && interrupt_applies
                && !idle_requires_action
            {
                self.cancel_for_interrupt(&lease, &session, &open_calls, history.events())
                    .await?;
                return Ok(());
            }

            match Box::pin(self.settle_open_calls(
                &lease,
                &session,
                &open_calls,
                history.events(),
                idle_requires_action,
            ))
            .await?
            {
                RecoveryAction::Continue => continue,
                RecoveryAction::Done => return Ok(()),
                RecoveryAction::NoChanges => {}
            }

            if !open_calls.is_empty() {
                self.park_open_calls(&lease, &open_calls).await?;
                return Ok(());
            }

            if self.enforce_token_budget(&lease).await? {
                return Ok(());
            }

            let capabilities = driver.descriptor().capabilities;
            let discovered_mcp = if capabilities.mcp_tools {
                match Box::pin(self.discover_mcp_tools(&lease, &session)).await? {
                    McpDiscoveryOutcome::Ready(tools) => tools,
                    McpDiscoveryOutcome::Interrupted => {
                        self.cancel_after_interrupt(&lease, &session).await?;
                        return Ok(());
                    }
                    McpDiscoveryOutcome::Failed(failure) => {
                        self.fail_mcp_terminal(&lease, &failure).await?;
                        return Ok(());
                    }
                }
            } else {
                BTreeMap::new()
            };
            let tools = match capabilities
                .authoritative_tool_catalog(&session.agent_snapshot, &discovered_mcp)
            {
                Ok(tools) => tools,
                Err(error) => {
                    self.terminate_harness_error(&lease, &error.to_string())
                        .await?;
                    return Ok(());
                }
            };

            let memory_stores = self.load_memory_store_resources(&lease).await?;
            let input = DriverStepInput {
                workspace_id: lease.workspace_id.clone(),
                session_id: session.id.clone(),
                thread_id: primary,
                session_status: session.status.clone(),
                idle_requires_action,
                agent_snapshot: session.agent_snapshot.clone(),
                events: history.stored_events_arc(),
                attempts: attempt_map(history.attempts()),
                discovered_mcp,
                memory_stores,
                max_attempts: self.max_model_attempts,
                step_timeout: self.model_timeout,
            };
            let host = ServerHarnessHost::new(
                self,
                &lease,
                &interrupt,
                session.status.clone(),
                session.usage.clone(),
            );
            let step_timeout = self.driver_step_timeout(capabilities.compaction);
            let outcome = match tokio::time::timeout(
                step_timeout,
                driver.execute_step(&host, &input),
            )
            .await
            {
                Ok(result) => result?,
                Err(_) => {
                    self.terminate_harness_error(&lease, "harness driver step timed out")
                        .await?;
                    return Ok(());
                }
            };
            session.usage = host.current_usage();
            if Box::pin(self.apply_driver_outcome(
                &lease,
                &session,
                &tools,
                &open_calls,
                &mut history,
                outcome,
            ))
            .await?
            {
                continue;
            }
            return Ok(());
        }
    }

    fn driver_step_timeout(&self, compaction: bool) -> Duration {
        let attempts = self.max_model_attempts.max(1);
        let retry_budget = MAX_RETRY_AFTER_DELAY.saturating_mul(attempts.saturating_sub(1));
        let slack = self.model_timeout.min(Duration::from_secs(5));
        let compaction_budget = if compaction {
            self.model_timeout
        } else {
            Duration::ZERO
        };
        self.model_timeout
            .saturating_mul(attempts)
            .saturating_add(retry_budget)
            .saturating_add(compaction_budget)
            .saturating_add(slack)
    }

    async fn resolve_admitted_driver(
        &self,
        lease: &HarnessLease,
        session: &ma_store::sessions::SessionRow,
    ) -> Result<Option<std::sync::Arc<dyn ma_harness::driver::HarnessDriver>>, HarnessError> {
        let driver = match self
            .registry
            .resolve(&session.harness_id, session.harness_version)
        {
            Ok(driver) => driver,
            Err(_) => {
                self.terminate_harness_error(
                    lease,
                    &format!(
                        "unsupported harness {}@{}; driver is not registered",
                        session.harness_id, session.harness_version
                    ),
                )
                .await?;
                return Ok(None);
            }
        };
        if let Err(reason) = driver
            .descriptor()
            .capabilities
            .validate_session_execution(&session.agent_snapshot)
        {
            self.terminate_harness_error(lease, &reason).await?;
            return Ok(None);
        }
        Ok(Some(driver))
    }

    async fn terminate_harness_error(
        &self,
        lease: &HarnessLease,
        message: &str,
    ) -> Result<(), HarnessError> {
        let ts = events::now_timestamp();
        let err = events::session_error("model_request_failed_error", message, "terminal", &ts);
        let evs = vec![new_event(err), new_event(events::status_terminated(&ts))];
        self.commit(
            lease,
            HarnessCommit {
                events: evs,
                session: Some(HarnessSessionUpdate {
                    status: Some("terminated".to_owned()),
                    stop_reason: Some(Value::Null),
                    usage: None,
                }),
                run: HarnessRunUpdate {
                    state: Some("failed".to_owned()),
                    release_lease: true,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await?;
        Ok(())
    }

    async fn close_stale_attempts(
        &self,
        lease: &HarnessLease,
        history: &mut HarnessHistory,
    ) -> Result<bool, HarnessError> {
        if !history.has_stale_attempts() {
            return Ok(false);
        }
        let ts = events::now_timestamp();
        let mut evs = Vec::new();
        let mut attempts = Vec::new();
        for attempt in history.stale_attempts() {
            let end =
                events::model_request_end(&attempt.start_event_id, true, &model_usage(None), &ts);
            evs.push(new_event(end));
            attempts.push(HarnessAttemptWrite {
                id: attempt.id.clone(),
                start_event_id: attempt.start_event_id.clone(),
                provider_id: attempt.provider_id.clone(),
                wire_model: attempt.wire_model.clone(),
                request_manifest: attempt.request_manifest.clone(),
                state: "aborted".to_owned(),
                provider_state: attempt.provider_state.clone(),
                usage: attempt.usage.clone(),
                error: Some(json!({
                    "type": "model_request_failed_error",
                    "message": "model attempt was interrupted before completion",
                })),
            });
        }
        self.commit(
            lease,
            HarnessCommit {
                events: evs,
                attempts,
                ..Default::default()
            },
        )
        .await?;
        history.mark_stale_attempts_aborted();
        Ok(true)
    }

    async fn park_open_calls(
        &self,
        lease: &HarnessLease,
        open_calls: &[HarnessToolCallRow],
    ) -> Result<(), HarnessError> {
        let blocking: Vec<&HarnessToolCallRow> = open_calls
            .iter()
            .filter(|call| {
                matches!(
                    call.state.as_str(),
                    "pending_confirmation" | "waiting_custom_result"
                )
            })
            .collect();
        let state = if blocking.is_empty() {
            "waiting_worker"
        } else if blocking
            .iter()
            .any(|call| call.state == "pending_confirmation")
        {
            "waiting_confirmation"
        } else {
            "waiting_custom_tool"
        };
        self.park(lease, state).await
    }

    async fn enforce_token_budget(&self, lease: &HarnessLease) -> Result<bool, HarnessError> {
        if !self.store.token_budget_reached(&lease.workspace_id).await? {
            return Ok(false);
        }
        let ts = events::now_timestamp();
        let reason = events::stop_reason("budget_reached");
        let idle = events::status_idle(reason.clone(), &ts);
        self.commit(
            lease,
            HarnessCommit {
                events: vec![new_event(idle)],
                session: Some(HarnessSessionUpdate {
                    status: Some("idle".to_owned()),
                    stop_reason: Some(reason),
                    usage: None,
                }),
                run: HarnessRunUpdate {
                    state: Some("completed".to_owned()),
                    release_lease: true,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await?;
        Ok(true)
    }

    async fn load_memory_store_resources(
        &self,
        lease: &HarnessLease,
    ) -> Result<Vec<MemoryStoreResource>, HarnessError> {
        let resources = self
            .store
            .list_all_session_resources(&lease.workspace_id, &lease.session_id)
            .await?;
        Ok(resources
            .into_iter()
            .filter(|resource| resource.kind == "memory_store")
            .map(|resource| MemoryStoreResource {
                name: resource
                    .name
                    .or(resource.memory_store_id)
                    .unwrap_or_else(|| "memory".to_owned()),
                description: resource.description,
                mount_path: resource.mount_path,
                access: resource.access.unwrap_or_else(|| "read_write".to_owned()),
                instructions: resource.instructions,
            })
            .collect())
    }

    async fn apply_driver_outcome(
        &self,
        lease: &HarnessLease,
        session: &ma_store::sessions::SessionRow,
        tools: &ToolCatalog,
        open_calls: &[HarnessToolCallRow],
        history: &mut HarnessHistory,
        outcome: DriverStepOutcome,
    ) -> Result<bool, HarnessError> {
        match outcome {
            DriverStepOutcome::Completed(step) => {
                Box::pin(self.commit_model_output(
                    lease,
                    session,
                    tools,
                    &route_result_parts(&step.attempt.provider_id, &step.attempt.wire_model),
                    &step.attempt.start_id,
                    &step.attempt.attempt_id,
                    &step.attempt.manifest,
                    step.output,
                    step.thinking_event_id,
                    step.message_event_id,
                    &step.invalid_tool_inputs,
                ))
                .await
            }
            DriverStepOutcome::InterruptedBeforeAttempt => {
                history.refresh_events(&self.store, lease).await?;
                self.cancel_for_interrupt(lease, session, open_calls, history.events())
                    .await?;
                Ok(false)
            }
            DriverStepOutcome::InterruptedAttempt(attempt) => {
                self.abort_interrupted_stream(
                    lease,
                    open_calls,
                    &attempt.start_id,
                    &attempt.attempt_id,
                    &attempt.provider_id,
                    &attempt.wire_model,
                    &attempt.manifest,
                )
                .await?;
                Ok(false)
            }
            DriverStepOutcome::Failed(failed) => {
                self.commit_driver_failure(lease, *failed).await?;
                Ok(false)
            }
        }
    }
}
