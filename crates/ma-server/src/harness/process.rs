// SPDX-License-Identifier: Apache-2.0

//! Control-plane harness turn loop: recovery, admission, budget, and driver dispatch.

use ma_harness::driver::DriverStepOutcome;
use ma_harness::events;
use ma_harness::policy::ToolCatalog;
use ma_store::StoreError;
use ma_store::harness::{
    CancelChildrenMode, ClaimedRun, HarnessAttemptWrite, HarnessCommit, HarnessLease,
    HarnessRunUpdate, HarnessSessionUpdate, HarnessThreadUpdate, HarnessToolCallRow,
    INTERRUPT_PENDING_CONFLICT,
};
use serde_json::{Value, json};

use super::history::HarnessHistory;
use super::host::ServerHarnessHost;
use super::mcp_exposure::McpThreadExposure;
use super::recovery::RecoveryAction;
use super::subagent::ThreadContext;
use super::support::{is_open_call, model_usage, new_event, park_state, route_result_parts};
use super::{HarnessError, HarnessRuntime, StepRuntimeSettings};

mod step;
use self::step::PreparedDriverStep;

impl HarnessRuntime {
    /// Claims up to `limit` runnable harness runs in one store transaction.
    pub async fn claim_runs(
        &self,
        workspace_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<ClaimedRun>, StoreError> {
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
            let (session, thread, primary) = self
                .store
                .harness_run_context(&lease.workspace_id, &lease.session_id, &lease.thread_id)
                .await?;
            if session.archived_at.is_some() || thread.archived_at.is_some() {
                return Ok(());
            }
            let mut ctx = ThreadContext::new(session, thread, primary);
            let Some(driver) = self.resolve_admitted_driver(&lease, &ctx).await? else {
                return Ok(());
            };
            history.refresh(&self.store, &lease).await?;
            let open_calls: Vec<HarnessToolCallRow> = self
                .store
                .list_session_tool_calls(&lease.workspace_id, &lease.session_id)
                .await?
                .into_iter()
                .filter(|call| call.thread_id == lease.thread_id && is_open_call(&call.state))
                .collect();

            match self
                .step_recovery(&lease, &ctx, &open_calls, &mut history)
                .await?
            {
                RecoveryAction::Continue => continue,
                RecoveryAction::Done => return Ok(()),
                RecoveryAction::ReevaluateOutcome => {
                    let runtime_settings =
                        self.resolve_workspace_settings(&lease.workspace_id).await?;
                    if self
                        .reevaluate_lost_outcome_evaluation(&lease, &ctx, runtime_settings)
                        .await?
                    {
                        continue;
                    }
                    return Ok(());
                }
                RecoveryAction::NoChanges => {}
            }
            let idle_requires_action = ctx.idle_requires_action();

            let settle_result = Box::pin(self.settle_open_calls(
                &lease,
                &ctx,
                &open_calls,
                history.events(),
                idle_requires_action,
            ))
            .await;
            match settle_result {
                Ok(RecoveryAction::Continue) => continue,
                Ok(RecoveryAction::Done) => return Ok(()),
                Ok(RecoveryAction::NoChanges | RecoveryAction::ReevaluateOutcome) => {}
                Err(HarnessError::Store(StoreError::Conflict(message)))
                    if message == INTERRUPT_PENDING_CONFLICT =>
                {
                    self.cancel_after_interrupt_from_history(&lease, &ctx, &mut history)
                        .await?;
                    return Ok(());
                }
                Err(error) => return Err(error),
            }

            if !open_calls.is_empty() {
                self.park(&lease, park_state(&open_calls, &[])).await?;
                return Ok(());
            }

            if self.enforce_token_budget(&lease, &ctx).await? {
                return Ok(());
            }

            let capabilities = driver.descriptor().capabilities;
            let Some(PreparedDriverStep {
                mut tools,
                mut mcp_exposure,
                runtime_settings,
                input,
                step_timeout,
            }) = self
                .prepare_driver_step(
                    &lease,
                    &ctx,
                    &capabilities,
                    &mut history,
                    idle_requires_action,
                )
                .await?
            else {
                return Ok(());
            };
            let host = ServerHarnessHost::new(
                self,
                &lease,
                &ctx,
                &interrupt,
                runtime_settings.thinking_content,
            );
            let outcome = match tokio::time::timeout(
                step_timeout,
                driver.execute_step(&host, &input),
            )
            .await
            {
                Ok(result) => result?,
                Err(_) => {
                    history.refresh_attempts(&self.store, &lease).await?;
                    self.close_stale_attempts(&lease, &mut history).await?;
                    self.terminate_harness_error(&lease, &ctx, "harness driver step timed out")
                        .await?;
                    return Ok(());
                }
            };
            let mcp_compacted = host.mcp_compacted();
            let current_usage = host.current_usage();
            ctx.session.usage = current_usage;
            if mcp_compacted && let Some(exposure) = mcp_exposure.as_mut() {
                exposure.plan.active_tools.clear();
                exposure.state.active_tools = Value::Array(Vec::new());
                tools.apply_mcp_exposure(&exposure.plan);
            }
            if Box::pin(self.apply_driver_outcome(
                &lease,
                &ctx,
                &tools,
                &open_calls,
                &mut history,
                mcp_exposure.as_ref(),
                runtime_settings,
                outcome,
            ))
            .await?
            {
                continue;
            }
            return Ok(());
        }
    }

    async fn resolve_admitted_driver(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
    ) -> Result<Option<std::sync::Arc<dyn ma_harness::driver::HarnessDriver>>, HarnessError> {
        let driver = match self
            .registry
            .resolve(&ctx.session.harness_id, ctx.session.harness_version)
        {
            Ok(driver) => driver,
            Err(_) => {
                self.terminate_harness_error(
                    lease,
                    ctx,
                    &format!(
                        "unsupported harness {}@{}; driver is not registered",
                        ctx.session.harness_id, ctx.session.harness_version
                    ),
                )
                .await?;
                return Ok(None);
            }
        };
        let snapshot_to_validate = if ctx.is_child {
            &ctx.thread.agent_snapshot
        } else {
            &ctx.session.agent_snapshot
        };
        if let Err(reason) = driver
            .descriptor()
            .capabilities
            .validate_session_execution(snapshot_to_validate)
        {
            self.terminate_harness_error(lease, ctx, &reason).await?;
            return Ok(None);
        }
        Ok(Some(driver))
    }

    pub(super) async fn terminate_harness_error(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        message: &str,
    ) -> Result<(), HarnessError> {
        let ts = events::now_timestamp();
        let (next_status, stop_reason) = if ctx.is_child {
            ("idle", Some(events::stop_reason("retries_exhausted")))
        } else {
            ("terminated", Some(Value::Null))
        };
        let err = events::session_error("model_request_failed_error", message, "terminal", &ts);
        let evs = vec![
            new_event(err),
            ctx.status_event(next_status, stop_reason.clone(), &ts),
        ];
        let mut commit = HarnessCommit {
            events: evs,
            run: HarnessRunUpdate {
                state: Some("failed".to_owned()),
                release_lease: true,
                ..Default::default()
            },
            wake_parent_run: ctx.is_child,
            cancel_children: if !ctx.is_child && ctx.is_multiagent {
                CancelChildrenMode::AllActive
            } else {
                CancelChildrenMode::None
            },
            ..Default::default()
        };
        ctx.apply_status_to_commit(&mut commit, next_status, stop_reason, next_status == "idle");
        if !ctx.is_child && ctx.is_multiagent {
            commit.session = Some(HarnessSessionUpdate {
                status: Some("terminated".to_owned()),
                stop_reason: Some(Value::Null),
                usage: None,
            });
        }
        self.commit(lease, commit).await?;
        Ok(())
    }

    pub(super) async fn close_stale_attempts(
        &self,
        lease: &HarnessLease,
        history: &mut HarnessHistory,
    ) -> Result<bool, HarnessError> {
        if !history.has_stale_attempts_for_thread(&lease.thread_id) {
            return Ok(false);
        }
        let ts = events::now_timestamp();
        let mut evs = Vec::new();
        let mut attempts = Vec::new();
        for attempt in history.stale_attempts_for_thread(&lease.thread_id) {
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
        history.mark_stale_attempts_aborted_for_thread(&lease.thread_id);
        Ok(true)
    }

    async fn enforce_token_budget(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
    ) -> Result<bool, HarnessError> {
        if !self.store.token_budget_reached(&lease.workspace_id).await? {
            return Ok(false);
        }
        let ts = events::now_timestamp();
        if ctx.is_child {
            let budget = events::stop_reason("budget_reached");
            let mut commit = HarnessCommit {
                events: vec![ctx.status_event("terminated", None, &ts)],
                run: HarnessRunUpdate {
                    state: Some("cancelled".to_owned()),
                    release_lease: true,
                    ..Default::default()
                },
                wake_parent_run: true,
                ..Default::default()
            };
            ctx.apply_status_to_commit(&mut commit, "terminated", Some(budget), false);
            self.commit(lease, commit).await?;
            return Ok(true);
        }
        let reason = events::stop_reason("budget_reached");
        let idle = events::status_idle(reason.clone(), &ts);
        self.commit(
            lease,
            HarnessCommit {
                events: vec![new_event(idle)],
                session: Some(HarnessSessionUpdate {
                    status: Some("idle".to_owned()),
                    stop_reason: Some(reason.clone()),
                    usage: None,
                }),
                thread: Some(HarnessThreadUpdate {
                    status: Some("idle".to_owned()),
                    stop_reason: Some(reason),
                    snapshot_usage: true,
                }),
                cancel_children: if ctx.is_multiagent {
                    CancelChildrenMode::AllActive
                } else {
                    CancelChildrenMode::None
                },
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

    #[allow(clippy::too_many_arguments)]
    async fn apply_driver_outcome(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        tools: &ToolCatalog,
        open_calls: &[HarnessToolCallRow],
        history: &mut HarnessHistory,
        mcp_exposure: Option<&McpThreadExposure>,
        runtime_settings: StepRuntimeSettings,
        outcome: DriverStepOutcome,
    ) -> Result<bool, HarnessError> {
        match outcome {
            DriverStepOutcome::Completed(step) => {
                Box::pin(self.commit_model_output(
                    lease,
                    ctx,
                    tools,
                    &route_result_parts(&step.attempt.provider_id, &step.attempt.wire_model),
                    &step.attempt.start_id,
                    &step.attempt.attempt_id,
                    &step.attempt.manifest,
                    step.output,
                    step.thinking_event_id,
                    step.thinking_blocks,
                    step.message_event_id,
                    &step.invalid_tool_inputs,
                    mcp_exposure,
                    runtime_settings,
                    history.events(),
                ))
                .await
            }
            DriverStepOutcome::InterruptedBeforeAttempt => {
                history.refresh_events(&self.store, lease).await?;
                self.cancel_for_interrupt(lease, ctx, open_calls, history.events())
                    .await?;
                Ok(false)
            }
            DriverStepOutcome::InterruptedAttempt(interrupted) => {
                let attempt = &interrupted.attempt;
                self.abort_interrupted_stream(
                    lease,
                    ctx,
                    open_calls,
                    &attempt.start_id,
                    &attempt.attempt_id,
                    &attempt.provider_id,
                    &attempt.wire_model,
                    &attempt.manifest,
                    interrupted.usage.as_ref(),
                )
                .await?;
                Ok(false)
            }
            DriverStepOutcome::Failed(failed) => {
                self.commit_driver_failure(lease, ctx, *failed).await?;
                Ok(false)
            }
        }
    }
}
