// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use ma_harness::StoredEvent;
use ma_harness::events;
use ma_harness::policy::ToolCatalog;
use ma_harness::provider::ModelOutput;
use ma_harness::thinking::ThinkingContentBlock;
use ma_store::harness::{
    ChildThreadSpawn, HarnessCommit, HarnessLease, HarnessMcpToolStateWrite, HarnessRunUpdate,
    HarnessToolCallWrite,
};
use ma_store::sessions::NewSessionEvent;
use serde_json::Value;

use self::tool_calls::{PendingWebCall, ToolCallState, collect_tool_calls};
use super::mcp_exposure::McpThreadExposure;
use super::subagent::{ThreadContext, child_completion_events};
use super::support::{completed_call, model_usage, new_event, requires_action_reason};
use super::{ENVIRONMENT_UNAVAILABLE, HarnessError, HarnessRuntime, StepRuntimeSettings};

mod commit;
pub(super) use self::commit::ModelOutputCommit;
use self::commit::completed_attempt;
pub(super) use self::commit::output_events;

pub(super) mod mcp_retry_gate;
pub(super) mod tool_calls;

impl HarnessRuntime {
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn commit_model_output(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        tools: &ToolCatalog,
        route: &(&str, &str),
        start_id: &str,
        attempt_id: &str,
        manifest: &Value,
        output: ModelOutput,
        thinking_event_id: Option<String>,
        thinking_blocks: Vec<ThinkingContentBlock>,
        message_event_id: Option<String>,
        invalid_tool_inputs: &HashMap<String, String>,
        mcp_exposure: Option<&McpThreadExposure>,
        runtime_settings: StepRuntimeSettings,
        history_events: &[StoredEvent],
    ) -> Result<bool, HarnessError> {
        let commit = ModelOutputCommit {
            lease,
            ctx,
            tools,
            provider_id: route.0,
            wire_model: route.1,
            start_id,
            attempt_id,
            manifest,
            output,
            thinking_event_id,
            thinking_blocks,
            message_event_id,
            invalid_tool_inputs,
            mcp_exposure,
            runtime_settings,
            history_events,
        };
        Box::pin(self.commit_output(&commit)).await
    }

    async fn commit_output(&self, commit: &ModelOutputCommit<'_>) -> Result<bool, HarnessError> {
        let ts = events::now_timestamp();
        let mut evs = output_events(
            &commit.output,
            commit.thinking_event_id.as_deref(),
            &commit.thinking_blocks,
            commit.runtime_settings.thinking_content,
            commit.message_event_id.as_deref(),
            &ts,
        );
        let mut state = collect_tool_calls(commit, &mut evs, &ts);
        self.dispatch_allowed_builtin_calls(commit, &mut evs, &mut state, &ts)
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
        commit: &ModelOutputCommit<'_>,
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
        commit: &ModelOutputCommit<'_>,
        mut evs: Vec<NewSessionEvent>,
        spawn_evs: Vec<NewSessionEvent>,
        spawns: Vec<ChildThreadSpawn>,
        writes: Vec<HarnessToolCallWrite>,
        mcp_tool_state: Option<HarnessMcpToolStateWrite>,
        ts: &str,
    ) -> Result<(), HarnessError> {
        let usage_value = model_usage(commit.output.usage.as_ref());
        let end = events::model_request_end(commit.start_id, false, &usage_value, ts);
        evs.push(new_event(end));
        evs.extend(spawn_evs);
        let usage_delta = usage_value.clone();
        let attempt = completed_attempt(commit, usage_value);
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
        commit: &ModelOutputCommit<'_>,
        calls: Vec<PendingWebCall>,
    ) -> Result<bool, HarnessError> {
        for call in calls {
            let outcome = Box::pin(self.execute_web_call_fenced(
                commit.lease,
                &call.name,
                call.input,
                commit.runtime_settings.overrides,
            ))
            .await?;
            let Some(execution) = outcome else {
                self.cancel_after_interrupt(commit.lease, commit.ctx)
                    .await?;
                return Ok(false);
            };
            let result = events::agent_tool_result_blocks(
                &call.id,
                &execution.content,
                execution.is_error,
                &events::now_timestamp(),
            );
            let result_id = result.id.clone();
            self.commit(
                commit.lease,
                HarnessCommit {
                    events: vec![new_event(result)],
                    tool_calls: vec![completed_call(&call.id, "web", &call.name, result_id)],
                    ..Default::default()
                },
            )
            .await?;
        }
        Ok(true)
    }

    async fn execute_allowed_mcp_calls(
        &self,
        commit: &ModelOutputCommit<'_>,
        calls: Vec<tool_calls::PendingMcpCall>,
    ) -> Result<bool, HarnessError> {
        let effective_session = commit.ctx.effective_session_for_thread();
        for call in calls {
            let outcome = Box::pin(self.execute_mcp_call_fenced(
                commit.lease,
                &effective_session,
                &call.server_name,
                &call.tool_name,
                call.input,
                commit.runtime_settings.overrides,
            ))
            .await?;
            let Some((content, is_error)) = outcome else {
                self.cancel_after_interrupt(commit.lease, commit.ctx)
                    .await?;
                return Ok(false);
            };
            let result = events::agent_mcp_tool_result(
                &call.id,
                &content,
                is_error,
                &events::now_timestamp(),
            );
            let result_id = result.id.clone();
            self.commit(
                commit.lease,
                HarnessCommit {
                    events: vec![new_event(result)],
                    tool_calls: vec![completed_call(
                        &call.id,
                        "mcp",
                        &call.composed_name,
                        result_id,
                    )],
                    ..Default::default()
                },
            )
            .await?;
        }
        Ok(true)
    }

    #[allow(clippy::too_many_arguments)]
    async fn commit_server_output(
        &self,
        commit: &ModelOutputCommit<'_>,
        evs: Vec<NewSessionEvent>,
        spawn_evs: Vec<NewSessionEvent>,
        spawns: Vec<ChildThreadSpawn>,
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
            let reason = requires_action_reason(&blocking_ids);
            let run_state = waiting_run_state(has_pending_confirmation, has_custom);
            let mut park_commit = HarnessCommit {
                events: vec![commit.ctx.status_event("idle", Some(reason.clone()), ts)],
                run: HarnessRunUpdate {
                    state: Some(run_state.to_owned()),
                    release_lease: true,
                    ..Default::default()
                },
                ..Default::default()
            };
            commit
                .ctx
                .apply_status_to_commit(&mut park_commit, "idle", Some(reason), true);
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
        commit: &ModelOutputCommit<'_>,
        mut evs: Vec<NewSessionEvent>,
        spawn_evs: Vec<NewSessionEvent>,
        spawns: Vec<ChildThreadSpawn>,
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
        let usage_value = model_usage(commit.output.usage.as_ref());
        evs.push(new_event(events::model_request_end(
            commit.start_id,
            false,
            &usage_value,
            ts,
        )));
        evs.extend(spawn_evs);
        let usage_delta = usage_value.clone();
        let attempt = completed_attempt(commit, usage_value);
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
            let reason = events::stop_reason("end_turn");
            if commit.ctx.is_child {
                evs.extend(child_completion_events(
                    commit.ctx,
                    &commit.output.texts,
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
