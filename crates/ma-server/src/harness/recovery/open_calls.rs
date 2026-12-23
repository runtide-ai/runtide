// SPDX-License-Identifier: Apache-2.0

//! Recovery and settlement of open tool calls across builtin, custom, MCP, web, and subagent families.

use std::collections::HashMap;

use ma_harness::StoredEvent;
use ma_harness::events;
use ma_store::StoreError;
use ma_store::harness::{
    ChildDelegationState, HarnessCommit, HarnessLease, HarnessRunUpdate, HarnessToolCallRow,
    HarnessToolCallWrite,
};
use ma_store::sessions::NewSessionEvent;
use serde_json::Value;

use super::super::subagent::{ThreadContext, settle_subagent_open_call};
use super::super::support::{
    completed_call, find_canonical_result, find_user_result, new_event, park_state,
    requires_action_reason, tool_result_event, tool_result_event_from_content,
    work_generation_matches,
};
use super::super::{
    ConfirmedMcpCall, ConfirmedWebCall, HarnessError, HarnessRuntime, UNKNOWN_TOOL_RESULT,
};
use super::RecoveryAction;
use crate::runtime_settings::RuntimeSettingsOverrides;

#[derive(Default)]
pub(in crate::harness) struct OpenCallSettlement {
    pub(in crate::harness) evs: Vec<NewSessionEvent>,
    pub(in crate::harness) call_writes: Vec<HarnessToolCallWrite>,
    pub(in crate::harness) blocking_remaining: Vec<String>,
    pub(in crate::harness) confirmed_mcp: Vec<ConfirmedMcpCall>,
    pub(in crate::harness) confirmed_web: Vec<ConfirmedWebCall>,
    pub(in crate::harness) active_child_ids: Vec<String>,
}

impl HarnessRuntime {
    pub(in crate::harness) async fn settle_open_calls(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        open_calls: &[HarnessToolCallRow],
        event_rows: &[StoredEvent],
        idle_requires_action: bool,
    ) -> Result<RecoveryAction, HarnessError> {
        let child_ids: Vec<String> = open_calls
            .iter()
            .filter(|call| call.family == "subagent" || call.state == "waiting_thread")
            .filter_map(|call| call.child_thread_id.clone())
            .collect();
        let child_states = self
            .store
            .load_child_delegation_states(&lease.workspace_id, &lease.session_id, &child_ids)
            .await?;
        let mut settlement = OpenCallSettlement::default();
        let ts = events::now_timestamp();
        for call in open_calls {
            self.settle_open_call(
                lease,
                ctx,
                call,
                event_rows,
                &child_states,
                &mut settlement,
                &ts,
            )
            .await?;
        }
        for child_id in &settlement.active_child_ids {
            let _ = self
                .store
                .ensure_child_run_runnable(&lease.workspace_id, &lease.session_id, child_id)
                .await;
        }
        if !settlement.confirmed_web.is_empty() || !settlement.confirmed_mcp.is_empty() {
            return self
                .execute_confirmed_server_calls(
                    lease,
                    ctx,
                    open_calls,
                    settlement,
                    &ts,
                    idle_requires_action,
                )
                .await;
        }
        self.commit_remaining_open_calls(
            lease,
            ctx,
            open_calls,
            settlement,
            &ts,
            idle_requires_action,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn settle_open_call(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        call: &HarnessToolCallRow,
        event_rows: &[StoredEvent],
        child_states: &HashMap<String, ChildDelegationState>,
        settlement: &mut OpenCallSettlement,
        ts: &str,
    ) -> Result<(), HarnessError> {
        if let Some(result_id) = find_canonical_result(event_rows, &call.tool_use_id) {
            settlement.call_writes.push(completed_call(
                &call.tool_use_id,
                &call.family,
                &call.name,
                result_id,
            ));
            return Ok(());
        }
        if call.state != "pending_confirmation"
            && call.family != "subagent"
            && let Some(result) = find_user_result(event_rows, call)
        {
            let is_error = result
                .data
                .get("is_error")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let draft =
                tool_result_event_from_content(call, result.data.get("content"), is_error, ts);
            let id = draft.id.clone();
            settlement.evs.push(new_event(draft));
            settlement.call_writes.push(completed_call(
                &call.tool_use_id,
                &call.family,
                &call.name,
                id,
            ));
            return Ok(());
        }
        match call.state.as_str() {
            "pending_confirmation" => {
                self.settle_pending_confirmation(lease, ctx, call, event_rows, settlement, ts)
                    .await
            }
            "waiting_custom_result" => {
                settlement.blocking_remaining.push(call.tool_use_id.clone());
                Ok(())
            }
            "waiting_thread" => {
                let child_state = call
                    .child_thread_id
                    .as_deref()
                    .and_then(|id| child_states.get(id));
                if let Some(active_id) =
                    settle_subagent_open_call(call, child_state, ts, settlement)
                {
                    settlement.active_child_ids.push(active_id);
                }
                Ok(())
            }
            "dispatched" => {
                self.settle_dispatched_call(lease, ctx, call, settlement, ts)
                    .await
            }
            _ => Ok(()),
        }
    }

    async fn settle_dispatched_call(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        call: &HarnessToolCallRow,
        settlement: &mut OpenCallSettlement,
        ts: &str,
    ) -> Result<(), HarnessError> {
        let Some(work_id) = &call.work_id else {
            record_completed_result(call, UNKNOWN_TOOL_RESULT, true, ts, settlement);
            return Ok(());
        };
        let now = time::OffsetDateTime::now_utc();
        match self
            .store
            .get_environment_work(&lease.workspace_id, &ctx.session.environment_id, work_id)
            .await
        {
            Ok(work) => {
                let expired = matches!(work.state.as_str(), "starting" | "active")
                    && !ma_store::work::heartbeat_lease_live(
                        work.latest_heartbeat_at,
                        work.acknowledged_at,
                        work.claimed_at,
                        work.heartbeat_ttl_seconds,
                        now,
                    );
                let generation_matches =
                    work_generation_matches(call.claim_generation, work.claim_generation);
                if matches!(work.state.as_str(), "stopped" | "stopping")
                    || !generation_matches
                    || expired
                {
                    if expired && generation_matches {
                        let needed_elsewhere = self
                            .store
                            .other_threads_need_work(
                                &lease.workspace_id,
                                &lease.session_id,
                                &lease.thread_id,
                            )
                            .await
                            .unwrap_or(true);
                        if !needed_elsewhere {
                            let _ = self
                                .store
                                .stop_environment_work(
                                    &lease.workspace_id,
                                    &ctx.session.environment_id,
                                    work_id,
                                    true,
                                    None,
                                )
                                .await;
                        }
                    }
                    record_completed_result(call, UNKNOWN_TOOL_RESULT, true, ts, settlement);
                }
                Ok(())
            }
            Err(StoreError::NotFound) => {
                record_completed_result(call, UNKNOWN_TOOL_RESULT, true, ts, settlement);
                Ok(())
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn execute_confirmed_server_calls(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        open_calls: &[HarnessToolCallRow],
        settlement: OpenCallSettlement,
        ts: &str,
        idle_requires_action: bool,
    ) -> Result<RecoveryAction, HarnessError> {
        let OpenCallSettlement {
            evs,
            call_writes,
            blocking_remaining,
            confirmed_mcp,
            confirmed_web,
            ..
        } = settlement;
        self.commit(
            lease,
            HarnessCommit {
                events: evs,
                run: HarnessRunUpdate {
                    state: Some("running".to_owned()),
                    release_lease: false,
                    ..Default::default()
                },
                tool_calls: call_writes,
                ..Default::default()
            },
        )
        .await?;
        let overrides = self.load_runtime_overrides(&lease.workspace_id).await?;
        for confirmed in confirmed_web {
            if !self
                .execute_confirmed_web(lease, ctx, confirmed, overrides)
                .await?
            {
                return Ok(RecoveryAction::Done);
            }
        }
        for confirmed in confirmed_mcp {
            if !self
                .execute_confirmed_mcp(lease, ctx, confirmed, overrides)
                .await?
            {
                return Ok(RecoveryAction::Done);
            }
        }
        if !blocking_remaining.is_empty() {
            return self
                .park_blocking_after_server_call(lease, ctx, open_calls, &blocking_remaining, ts)
                .await;
        }
        if idle_requires_action {
            let mut commit = HarnessCommit {
                events: vec![ctx.status_event("running", None, ts)],
                run: HarnessRunUpdate {
                    state: Some("running".to_owned()),
                    ..Default::default()
                },
                ..Default::default()
            };
            ctx.apply_status_to_commit(&mut commit, "running", Some(Value::Null), false);
            self.commit(lease, commit).await?;
        }
        Ok(RecoveryAction::Continue)
    }

    async fn execute_confirmed_web(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        confirmed: ConfirmedWebCall,
        overrides: RuntimeSettingsOverrides,
    ) -> Result<bool, HarnessError> {
        let outcome = Box::pin(self.execute_web_call_fenced(
            lease,
            &confirmed.name,
            confirmed.input,
            overrides,
        ))
        .await?;
        let Some(execution) = outcome else {
            self.cancel_after_interrupt(lease, ctx).await?;
            return Ok(false);
        };
        let result = events::agent_tool_result_blocks(
            &confirmed.tool_use_id,
            &execution.content,
            execution.is_error,
            &events::now_timestamp(),
        );
        let result_id = result.id.clone();
        self.commit(
            lease,
            HarnessCommit {
                events: vec![new_event(result)],
                tool_calls: vec![completed_call(
                    &confirmed.tool_use_id,
                    "web",
                    &confirmed.name,
                    result_id,
                )],
                ..Default::default()
            },
        )
        .await?;
        Ok(true)
    }

    async fn execute_confirmed_mcp(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        confirmed: ConfirmedMcpCall,
        overrides: RuntimeSettingsOverrides,
    ) -> Result<bool, HarnessError> {
        let effective = ctx.effective_session_for_thread();
        let outcome = Box::pin(self.execute_mcp_call_fenced(
            lease,
            &effective,
            &confirmed.server_name,
            &confirmed.tool_name,
            confirmed.input,
            overrides,
        ))
        .await?;
        let Some((content, is_error)) = outcome else {
            self.cancel_after_interrupt(lease, ctx).await?;
            return Ok(false);
        };
        let result = events::agent_mcp_tool_result(
            &confirmed.tool_use_id,
            &content,
            is_error,
            &events::now_timestamp(),
        );
        let result_id = result.id.clone();
        self.commit(
            lease,
            HarnessCommit {
                events: vec![new_event(result)],
                tool_calls: vec![completed_call(
                    &confirmed.tool_use_id,
                    "mcp",
                    &confirmed.composed_name,
                    result_id,
                )],
                ..Default::default()
            },
        )
        .await?;
        Ok(true)
    }

    async fn commit_remaining_open_calls(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        open_calls: &[HarnessToolCallRow],
        settlement: OpenCallSettlement,
        ts: &str,
        idle_requires_action: bool,
    ) -> Result<RecoveryAction, HarnessError> {
        let OpenCallSettlement {
            mut evs,
            call_writes,
            blocking_remaining,
            ..
        } = settlement;
        if evs.is_empty() && call_writes.is_empty() {
            return Ok(RecoveryAction::NoChanges);
        }
        let mut commit = HarnessCommit {
            tool_calls: call_writes.clone(),
            ..Default::default()
        };
        let mut release = false;
        if !blocking_remaining.is_empty() {
            let reason = requires_action_reason(&blocking_remaining);
            evs.push(ctx.status_event("idle", Some(reason.clone()), ts));
            ctx.apply_status_to_commit(&mut commit, "idle", Some(reason), true);
            commit.run.state = Some(park_state(open_calls, &call_writes).to_owned());
            commit.run.release_lease = true;
            release = true;
        } else if idle_requires_action {
            evs.push(ctx.status_event("running", None, ts));
            ctx.apply_status_to_commit(&mut commit, "running", Some(Value::Null), false);
            commit.run.state = Some("running".to_owned());
        }
        commit.events = evs;
        self.commit(lease, commit).await?;
        if release {
            Ok(RecoveryAction::Done)
        } else {
            Ok(RecoveryAction::Continue)
        }
    }

    async fn park_blocking_after_server_call(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        open_calls: &[HarnessToolCallRow],
        blocking_remaining: &[String],
        ts: &str,
    ) -> Result<RecoveryAction, HarnessError> {
        let waiting_confirmation = blocking_remaining.iter().any(|id| {
            open_calls
                .iter()
                .any(|call| &call.tool_use_id == id && call.state == "pending_confirmation")
        });
        let state = if waiting_confirmation {
            "waiting_confirmation"
        } else {
            "waiting_custom_tool"
        };
        let reason = requires_action_reason(blocking_remaining);
        let mut commit = HarnessCommit {
            events: vec![ctx.status_event("idle", Some(reason.clone()), ts)],
            run: HarnessRunUpdate {
                state: Some(state.to_owned()),
                release_lease: true,
                ..Default::default()
            },
            ..Default::default()
        };
        ctx.apply_status_to_commit(&mut commit, "idle", Some(reason), true);
        self.commit(lease, commit).await?;
        Ok(RecoveryAction::Done)
    }
}

pub(in crate::harness) fn record_completed_result(
    call: &HarnessToolCallRow,
    text: &str,
    is_error: bool,
    ts: &str,
    settlement: &mut OpenCallSettlement,
) {
    let draft = tool_result_event(call, text, is_error, ts);
    let id = draft.id.clone();
    settlement.evs.push(new_event(draft));
    settlement.call_writes.push(completed_call(
        &call.tool_use_id,
        &call.family,
        &call.name,
        id,
    ));
}

pub(super) fn dispatched_call(call: &HarnessToolCallRow) -> HarnessToolCallWrite {
    HarnessToolCallWrite {
        tool_use_id: call.tool_use_id.clone(),
        family: call.family.clone(),
        name: call.name.clone(),
        state: "dispatched".to_owned(),
        child_thread_id: call.child_thread_id.clone(),
        ..Default::default()
    }
}
