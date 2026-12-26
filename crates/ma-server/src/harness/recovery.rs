// SPDX-License-Identifier: Apache-2.0

use ma_harness::StoredEvent;
use ma_harness::driver::DriverAttemptRef;
use ma_harness::events;
use ma_harness::provider::ProviderFailure;
use ma_store::harness::{
    HarnessAttemptWrite, HarnessCommit, HarnessLease, HarnessRunUpdate, HarnessToolCallRow,
};
use serde_json::{Value, json};

use super::history::{HarnessHistory, stored_event};
use super::outcome::current_lost_outcome_evaluation;
use super::subagent::ThreadContext;
use super::support::{
    completed_call, find_canonical_result, find_user_result, has_unhandled_interrupt_for_thread,
    is_open_call, model_usage, new_event, tool_result_event, tool_result_event_from_content,
};
use super::transitions::{build_interrupt_cancel_commit, build_terminal_failure_commit};
use super::{HarnessError, HarnessRuntime, INTERRUPTED_RESULT, UNKNOWN_TOOL_RESULT};

pub(super) mod child_wake;
pub(super) mod confirmations;
pub(super) mod open_calls;

pub(super) enum RecoveryAction {
    Continue,
    Done,
    NoChanges,
    ReevaluateOutcome,
}

impl HarnessRuntime {
    pub(super) async fn step_recovery(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        open_calls: &[HarnessToolCallRow],
        history: &mut HarnessHistory,
    ) -> Result<RecoveryAction, HarnessError> {
        if self.close_stale_attempts(lease, history).await? {
            return Ok(RecoveryAction::Continue);
        }
        if !ctx.is_child
            && let Some(lost) =
                current_lost_outcome_evaluation(history.events(), &ctx.primary_thread_id)
        {
            let interrupt_pending = has_unhandled_interrupt_for_thread(
                history.events(),
                &lease.thread_id,
                &ctx.primary_thread_id,
                lease.turn_start_seq,
            );
            let active_matches =
                ma_harness::outcome::find_active_outcome(history.events(), &ctx.primary_thread_id)
                    .is_some_and(|active| {
                        active.outcome_id == lost.outcome_id && active.iteration == lost.iteration
                    });
            if interrupt_pending || active_matches {
                return Ok(RecoveryAction::ReevaluateOutcome);
            }
        }
        let idle_requires_action = ctx.idle_requires_action();
        let interrupt_applies =
            matches!(ctx.effective_status(), "running" | "rescheduling") || idle_requires_action;
        if has_unhandled_interrupt_for_thread(
            history.events(),
            &lease.thread_id,
            &ctx.primary_thread_id,
            lease.turn_start_seq,
        ) && interrupt_applies
        {
            self.cancel_for_interrupt(lease, ctx, open_calls, history.events())
                .await?;
            return Ok(RecoveryAction::Done);
        }
        Ok(RecoveryAction::NoChanges)
    }

    pub(super) async fn abort_interrupted_stream(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        open_calls: &[HarnessToolCallRow],
        attempt_ref: &DriverAttemptRef,
        usage: Option<&ma_harness::model::ModelUsage>,
    ) -> Result<(), HarnessError> {
        let ts_end = events::now_timestamp();
        let usage_value = model_usage(usage);
        let usage_delta = usage.map(|_| usage_value.clone());
        let end = events::model_request_end(&attempt_ref.start_id, true, &usage_value, &ts_end);
        let mut end_events = vec![new_event(end)];
        let attempt = HarnessAttemptWrite {
            id: attempt_ref.attempt_id.clone(),
            start_event_id: attempt_ref.start_id.clone(),
            provider_id: attempt_ref.provider_id.clone(),
            wire_model: attempt_ref.wire_model.clone(),
            request_manifest: attempt_ref.manifest.clone(),
            state: "aborted".to_owned(),
            provider_state: json!({}),
            usage: usage_value,
            error: Some(json!({
                "type": "model_request_failed_error",
                "message": "interrupted while streaming",
            })),
        };
        let mut call_writes = Vec::new();
        let mut cancel_child_ids = Vec::new();
        for call in open_calls {
            if let Some(child_id) = &call.child_thread_id {
                cancel_child_ids.push(child_id.clone());
            }
            let draft = tool_result_event(call, INTERRUPTED_RESULT, true, &ts_end);
            let id = draft.id.clone();
            end_events.push(new_event(draft));
            call_writes.push(completed_call(
                &call.tool_use_id,
                &call.family,
                &call.name,
                id,
            ));
        }
        let commit = build_interrupt_cancel_commit(
            ctx,
            end_events,
            call_writes,
            cancel_child_ids,
            vec![attempt],
            usage_delta,
            &ts_end,
        );
        self.commit(lease, commit).await?;
        Ok(())
    }

    pub(super) async fn cancel_after_interrupt(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
    ) -> Result<(), HarnessError> {
        let event_rows: Vec<StoredEvent> = self
            .store
            .load_all_session_events(&lease.workspace_id, &lease.session_id)
            .await?
            .into_iter()
            .map(stored_event)
            .collect();
        let open_calls: Vec<HarnessToolCallRow> = self
            .store
            .list_session_tool_calls(&lease.workspace_id, &lease.session_id)
            .await?
            .into_iter()
            .filter(|call| call.thread_id == lease.thread_id && is_open_call(&call.state))
            .collect();
        self.cancel_for_interrupt(lease, ctx, &open_calls, &event_rows)
            .await
    }

    pub(super) async fn cancel_after_interrupt_from_history(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        history: &mut HarnessHistory,
    ) -> Result<(), HarnessError> {
        history.refresh_events(&self.store, lease).await?;
        let open_calls: Vec<HarnessToolCallRow> = self
            .store
            .list_session_tool_calls(&lease.workspace_id, &lease.session_id)
            .await?
            .into_iter()
            .filter(|call| call.thread_id == lease.thread_id && is_open_call(&call.state))
            .collect();
        self.cancel_for_interrupt(lease, ctx, &open_calls, history.events())
            .await
    }

    pub(super) async fn cancel_for_interrupt(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        open_calls: &[HarnessToolCallRow],
        event_rows: &[StoredEvent],
    ) -> Result<(), HarnessError> {
        let ts = events::now_timestamp();
        let mut evs = Vec::new();
        let mut call_writes = Vec::new();
        let mut cancel_child_ids = Vec::new();
        let mut work_to_stop: Option<String> = None;
        for call in open_calls {
            if let Some(result_id) = find_canonical_result(event_rows, &call.tool_use_id) {
                call_writes.push(completed_call(
                    &call.tool_use_id,
                    &call.family,
                    &call.name,
                    result_id.to_owned(),
                ));
                continue;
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
                    tool_result_event_from_content(call, result.data.get("content"), is_error, &ts);
                let id = draft.id.clone();
                evs.push(new_event(draft));
                call_writes.push(completed_call(
                    &call.tool_use_id,
                    &call.family,
                    &call.name,
                    id,
                ));
                continue;
            }
            if let Some(child_id) = &call.child_thread_id {
                cancel_child_ids.push(child_id.clone());
            }
            if let Some(work_id) = &call.work_id {
                work_to_stop = Some(work_id.clone());
            }
            let result_text = if call.family == "mcp" && call.state == "dispatched" {
                UNKNOWN_TOOL_RESULT
            } else {
                INTERRUPTED_RESULT
            };
            let draft = tool_result_event(call, result_text, true, &ts);
            let id = draft.id.clone();
            evs.push(new_event(draft));
            call_writes.push(completed_call(
                &call.tool_use_id,
                &call.family,
                &call.name,
                id,
            ));
        }
        if let Some(work_id) = work_to_stop {
            let needed_elsewhere = self
                .store
                .other_threads_need_work(&lease.workspace_id, &lease.session_id, &lease.thread_id)
                .await?;
            if !needed_elsewhere {
                let _ = self
                    .store
                    .stop_environment_work(
                        &lease.workspace_id,
                        &ctx.session.environment_id,
                        &work_id,
                        true,
                        None,
                    )
                    .await;
            }
        }
        let commit = build_interrupt_cancel_commit(
            ctx,
            evs,
            call_writes,
            cancel_child_ids,
            Vec::new(),
            None,
            &ts,
        );
        self.commit(lease, commit).await?;
        Ok(())
    }

    pub(super) async fn park(&self, lease: &HarnessLease, state: &str) -> Result<(), HarnessError> {
        self.commit(
            lease,
            HarnessCommit {
                run: HarnessRunUpdate {
                    state: Some(state.to_owned()),
                    release_lease: true,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await?;
        Ok(())
    }

    pub(super) async fn fail_terminal(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        failure: &ProviderFailure,
    ) -> Result<(), HarnessError> {
        let ts = events::now_timestamp();
        let error = events::session_error(&failure.error_type, &failure.message, "terminal", &ts);
        let commit = build_terminal_failure_commit(ctx, error, None, None, false, &ts);
        self.commit(lease, commit).await?;
        Ok(())
    }
}
