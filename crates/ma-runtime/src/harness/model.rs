// SPDX-License-Identifier: Apache-2.0

use ma_harness::StoredEvent;
use ma_harness::driver::DriverStepOutput;
use ma_harness::events;
use ma_harness::policy::ToolCatalog;
use ma_harness::step_commit::output_event_drafts;
use ma_store::harness::{
    ChildThreadDispatch, HarnessAttemptWrite, HarnessCommit, HarnessLease,
    HarnessMcpToolStateWrite, HarnessRunUpdate, HarnessToolCallWrite,
};
use ma_store::sessions::NewSessionEvent;
use serde_json::{Value, json};

use self::tool_calls::{PendingMcpCall, PendingWebCall, ToolCallState, collect_tool_calls};
use super::mcp_exposure::McpThreadExposure;
use super::subagent::{ThreadContext, child_completion_events};
use super::support::{completed_call, model_usage, new_event, requires_action_reason};
use super::transitions::build_requires_action_park_commit;
use super::{ENVIRONMENT_UNAVAILABLE, HarnessError, HarnessRuntime, StepRuntimeSettings};

pub(super) mod mcp_retry_gate;
pub(super) mod tool_calls;

pub(super) struct ModelStepContext<'a> {
    pub(super) lease: &'a HarnessLease,
    pub(super) ctx: &'a ThreadContext,
    pub(super) tools: &'a ToolCatalog,
    pub(super) step: DriverStepOutput,
    pub(super) mcp_exposure: Option<&'a McpThreadExposure>,
    pub(super) runtime_settings: StepRuntimeSettings,
    pub(super) history_events: &'a [StoredEvent],
}

fn completed_attempt(step: &DriverStepOutput, usage_value: Value) -> HarnessAttemptWrite {
    let provider_state = serde_json::to_value(&step.output.provider_message)
        .map(|message| json!({"message": message}))
        .unwrap_or_else(|_| json!({}));
    HarnessAttemptWrite {
        id: step.attempt.attempt_id.clone(),
        start_event_id: step.attempt.start_id.clone(),
        provider_id: step.attempt.provider_id.clone(),
        wire_model: step.attempt.wire_model.clone(),
        request_manifest: step.attempt.manifest.clone(),
        state: "completed".to_owned(),
        provider_state,
        usage: usage_value,
        error: None,
    }
}

impl HarnessRuntime {
    pub(super) async fn commit_model_output(
        &self,
        commit: ModelStepContext<'_>,
    ) -> Result<bool, HarnessError> {
        Box::pin(self.commit_output(&commit)).await
    }

    async fn commit_output(&self, commit: &ModelStepContext<'_>) -> Result<bool, HarnessError> {
        let ts = events::now_timestamp();
        let mut evs: Vec<NewSessionEvent> = output_event_drafts(
            &commit.step.output,
            commit.step.thinking_event_id.as_deref(),
            &commit.step.thinking_blocks,
            commit.runtime_settings.thinking_content,
            commit.step.message_event_id.as_deref(),
            &ts,
        )
        .into_iter()
        .map(new_event)
        .collect();
        let mut state = collect_tool_calls(
            commit.tools,
            &commit.ctx.thread.id,
            commit.ctx.effective_agent_snapshot(),
            &commit.step,
            commit.mcp_exposure,
            commit.history_events,
            &mut evs,
            &ts,
        );
        self.dispatch_allowed_builtin_calls(commit, &mut evs, &mut state, &ts)
            .await?;
        self.execute_list_agents_calls(commit.lease, commit.ctx, &mut evs, &mut state, &ts)
            .await?;
        let (spawns, spawn_evs) = self
            .plan_delegation_calls(
                commit.lease,
                commit.ctx,
                &mut evs,
                &mut state,
                &ts,
                commit.runtime_settings.multiagent_quota,
            )
            .await?;
        let has_dispatched_builtin = state
            .writes
            .iter()
            .any(|call| call.family == "builtin" && call.state == "dispatched");
        let has_waiting_thread = state
            .writes
            .iter()
            .any(|call| call.family == "subagent" && call.state == "waiting_thread");
        if !state.allow_mcp.is_empty() || !state.allow_web.is_empty() {
            let future = self.commit_server_output(
                commit,
                evs,
                spawn_evs,
                spawns,
                state,
                has_dispatched_builtin,
                has_waiting_thread,
                &ts,
            );
            return Box::pin(future).await;
        }
        Box::pin(self.commit_terminal_output(
            commit,
            evs,
            spawn_evs,
            spawns,
            state,
            has_dispatched_builtin,
            has_waiting_thread,
            &ts,
        ))
        .await
    }

    async fn dispatch_allowed_builtin_calls(
        &self,
        commit: &ModelStepContext<'_>,
        evs: &mut Vec<NewSessionEvent>,
        state: &mut ToolCallState,
        ts: &str,
    ) -> Result<(), HarnessError> {
        if state.allow_builtin.is_empty() {
            return Ok(());
        }
        let work = self
            .store
            .ensure_harness_work(
                &commit.lease.workspace_id,
                &commit.lease.session_id,
                &commit.ctx.session.environment_id,
            )
            .await?;
        for pending in std::mem::take(&mut state.allow_builtin) {
            evs.push(new_event(pending.draft));
            if let Some(work) = &work {
                state.writes.push(HarnessToolCallWrite {
                    tool_use_id: pending.id,
                    family: "builtin".to_owned(),
                    name: pending.name,
                    state: "dispatched".to_owned(),
                    work_id: Some(work.id.clone()),
                    claim_generation: Some(work.claim_generation),
                    ..Default::default()
                });
            } else {
                let result =
                    events::agent_tool_result(&pending.id, ENVIRONMENT_UNAVAILABLE, true, ts);
                let result_id = result.id.clone();
                evs.push(new_event(result));
                state.writes.push(completed_call(
                    &pending.id,
                    "builtin",
                    &pending.name,
                    result_id,
                ));
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn persist_model_output_commit(
        &self,
        commit: &ModelStepContext<'_>,
        mut evs: Vec<NewSessionEvent>,
        spawn_evs: Vec<NewSessionEvent>,
        spawns: Vec<ChildThreadDispatch>,
        writes: Vec<HarnessToolCallWrite>,
        mcp_tool_state: Option<HarnessMcpToolStateWrite>,
        ts: &str,
    ) -> Result<(), HarnessError> {
        let usage_value = model_usage(commit.step.output.usage.as_ref());
        let end = events::model_request_end(&commit.step.attempt.start_id, false, &usage_value, ts);
        evs.push(new_event(end));
        evs.extend(spawn_evs);
        let usage_delta = usage_value.clone();
        let attempt = completed_attempt(&commit.step, usage_value);
        let has_spawns = !spawns.is_empty();
        self.commit(
            commit.lease,
            HarnessCommit {
                events: evs,
                usage_delta: Some(usage_delta),
                spawns,
                spawn_quota: has_spawns.then_some(commit.runtime_settings.multiagent_quota),
                recompute_session_aggregate: commit.ctx.is_multiagent && has_spawns,
                run: HarnessRunUpdate {
                    state: Some("running".to_owned()),
                    release_lease: false,
                    ..Default::default()
                },
                attempts: vec![attempt],
                tool_calls: writes,
                mcp_tool_state,
                ..Default::default()
            },
        )
        .await?;
        Ok(())
    }

    async fn execute_allowed_web_calls(
        &self,
        commit: &ModelStepContext<'_>,
        calls: Vec<PendingWebCall>,
    ) -> Result<bool, HarnessError> {
        for call in calls {
            if !self
                .execute_and_commit_web_call(
                    commit.lease,
                    commit.ctx,
                    &call.id,
                    &call.name,
                    call.input,
                    commit.runtime_settings.overrides,
                )
                .await?
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    async fn execute_allowed_mcp_calls(
        &self,
        commit: &ModelStepContext<'_>,
        calls: Vec<PendingMcpCall>,
    ) -> Result<bool, HarnessError> {
        for call in calls {
            if !self
                .execute_and_commit_mcp_call(
                    commit.lease,
                    commit.ctx,
                    &call.id,
                    &call.composed_name,
                    &call.server_name,
                    &call.tool_name,
                    call.input,
                    commit.runtime_settings.overrides,
                )
                .await?
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    #[allow(clippy::too_many_arguments)]
    async fn commit_server_output(
        &self,
        commit: &ModelStepContext<'_>,
        evs: Vec<NewSessionEvent>,
        spawn_evs: Vec<NewSessionEvent>,
        spawns: Vec<ChildThreadDispatch>,
        state: ToolCallState,
        has_dispatched_builtin: bool,
        has_waiting_thread: bool,
        ts: &str,
    ) -> Result<bool, HarnessError> {
        let ToolCallState {
            writes,
            mcp_tool_state,
            blocking_ids,
            has_pending_confirmation,
            has_custom,
            allow_mcp,
            allow_web,
            ..
        } = state;
        self.persist_model_output_commit(
            commit,
            evs,
            spawn_evs,
            spawns,
            writes,
            mcp_tool_state,
            ts,
        )
        .await?;
        if !self.execute_allowed_web_calls(commit, allow_web).await? {
            return Ok(false);
        }
        if !self.execute_allowed_mcp_calls(commit, allow_mcp).await? {
            return Ok(false);
        }
        if !blocking_ids.is_empty() {
            let run_state = waiting_run_state(has_pending_confirmation, has_custom);
            let park_commit =
                build_requires_action_park_commit(commit.ctx, &blocking_ids, run_state, ts);
            self.commit(commit.lease, park_commit).await?;
            return Ok(false);
        }
        if has_dispatched_builtin || has_waiting_thread {
            let run_state = if has_dispatched_builtin {
                "waiting_worker"
            } else {
                "waiting_thread"
            };
            self.park(commit.lease, run_state).await?;
            return Ok(false);
        }
        Ok(true)
    }

    #[allow(clippy::too_many_arguments)]
    async fn commit_terminal_output(
        &self,
        commit: &ModelStepContext<'_>,
        mut evs: Vec<NewSessionEvent>,
        spawn_evs: Vec<NewSessionEvent>,
        spawns: Vec<ChildThreadDispatch>,
        state: ToolCallState,
        has_dispatched_builtin: bool,
        has_waiting_thread: bool,
        ts: &str,
    ) -> Result<bool, HarnessError> {
        let ToolCallState {
            writes: call_writes,
            mcp_tool_state,
            blocking_ids,
            has_pending_confirmation,
            has_custom,
            ..
        } = state;
        let usage_value = model_usage(commit.step.output.usage.as_ref());
        evs.push(new_event(events::model_request_end(
            &commit.step.attempt.start_id,
            false,
            &usage_value,
            ts,
        )));
        evs.extend(spawn_evs);
        let usage_delta = usage_value.clone();
        let attempt = completed_attempt(&commit.step, usage_value);
        let has_spawns = !spawns.is_empty();
        let mut hcommit = HarnessCommit {
            usage_delta: Some(usage_delta),
            spawns,
            spawn_quota: has_spawns.then_some(commit.runtime_settings.multiagent_quota),
            recompute_session_aggregate: commit.ctx.is_multiagent && has_spawns,
            attempts: vec![attempt],
            tool_calls: call_writes.clone(),
            mcp_tool_state,
            ..Default::default()
        };
        let should_continue = if !blocking_ids.is_empty() {
            let reason = requires_action_reason(&blocking_ids);
            evs.push(commit.ctx.status_event("idle", Some(reason.clone()), ts));
            commit
                .ctx
                .apply_status_to_commit(&mut hcommit, "idle", Some(reason), true);
            hcommit.run.state =
                Some(waiting_run_state(has_pending_confirmation, has_custom).to_owned());
            hcommit.run.release_lease = true;
            false
        } else if has_dispatched_builtin || has_waiting_thread {
            hcommit.run.state = Some(
                if has_dispatched_builtin {
                    "waiting_worker"
                } else {
                    "waiting_thread"
                }
                .to_owned(),
            );
            hcommit.run.release_lease = true;
            false
        } else if !call_writes.is_empty() {
            hcommit.run.state = Some("running".to_owned());
            true
        } else if !commit.ctx.is_child
            && self
                .primary_outcome_pending(commit.lease, commit.ctx)
                .await?
        {
            hcommit.events = evs;
            return self
                .drive_primary_outcome_turn(
                    commit.lease,
                    commit.ctx,
                    hcommit,
                    ts,
                    commit.runtime_settings,
                )
                .await;
        } else {
            let reason = events::stop_reason_for_finish(&commit.step.output.finish);
            if commit.ctx.is_child {
                evs.extend(child_completion_events(
                    commit.ctx,
                    &commit.step.output.texts,
                    reason.clone(),
                    ts,
                ));
                hcommit.wake_parent_run = true;
            } else {
                evs.push(commit.ctx.status_event("idle", Some(reason.clone()), ts));
            }
            commit
                .ctx
                .apply_status_to_commit(&mut hcommit, "idle", Some(reason), true);
            hcommit.run.state = Some("completed".to_owned());
            hcommit.run.release_lease = true;
            false
        };
        hcommit.events = evs;
        self.commit(commit.lease, hcommit).await?;
        Ok(should_continue)
    }
}

fn waiting_run_state(has_pending_confirmation: bool, has_custom: bool) -> &'static str {
    if has_pending_confirmation {
        "waiting_confirmation"
    } else if has_custom {
        "waiting_custom_tool"
    } else {
        "waiting_worker"
    }
}
