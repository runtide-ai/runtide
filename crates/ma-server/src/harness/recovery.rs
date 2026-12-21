// SPDX-License-Identifier: Apache-2.0

use ma_harness::events;
use ma_harness::provider::ProviderFailure;
use ma_store::harness::{
    CancelChildrenMode, HarnessAttemptWrite, HarnessCommit, HarnessLease, HarnessRunUpdate,
    HarnessSessionUpdate, HarnessToolCallRow,
};
use serde_json::{Value, json};

use super::history::HarnessHistory;
use super::subagent::ThreadContext;
use super::support::{
    completed_call, has_unhandled_interrupt_for_thread, model_usage, new_event, tool_result_event,
};
use super::{HarnessError, HarnessRuntime, INTERRUPTED_RESULT};

pub(super) mod confirmations;
pub(super) mod open_calls;

pub(super) enum RecoveryAction {
    Continue,
    Done,
    NoChanges,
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
            && self
                .recover_orphan_outcome_span(lease, ctx, history.events())
                .await?
        {
            return Ok(RecoveryAction::Done);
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

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn abort_interrupted_stream(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        open_calls: &[HarnessToolCallRow],
        start_id: &str,
        attempt_id: &str,
        provider_id: &str,
        wire_model: &str,
        manifest: &Value,
    ) -> Result<(), HarnessError> {
        let ts_end = events::now_timestamp();
        let end = events::model_request_end(start_id, true, &model_usage(None), &ts_end);
        let mut end_events = vec![new_event(end)];
        let attempt = HarnessAttemptWrite {
            id: attempt_id.to_owned(),
            start_event_id: start_id.to_owned(),
            provider_id: provider_id.to_owned(),
            wire_model: wire_model.to_owned(),
            request_manifest: manifest.clone(),
            state: "aborted".to_owned(),
            provider_state: json!({}),
            usage: model_usage(None),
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
        let (next_status, stop_reason) = if ctx.is_child {
            ("terminated", Some(Value::Null))
        } else {
            ("idle", Some(events::stop_reason("end_turn")))
        };
        end_events.push(ctx.status_event(next_status, stop_reason.clone(), &ts_end));
        let mut commit = HarnessCommit {
            events: end_events,
            run: HarnessRunUpdate {
                state: Some("cancelled".to_owned()),
                release_lease: true,
                ..Default::default()
            },
            attempts: vec![attempt],
            tool_calls: call_writes,
            wake_parent_run: ctx.is_child,
            cancel_children: if !ctx.is_child && !cancel_child_ids.is_empty() {
                CancelChildrenMode::UnsettledFromTurn
            } else {
                CancelChildrenMode::None
            },
            cancel_child_thread_ids: cancel_child_ids,
            ..Default::default()
        };
        ctx.apply_status_to_commit(&mut commit, next_status, stop_reason, next_status == "idle");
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
        let (next_status, stop_reason) = if ctx.is_child {
            ("idle", Some(events::stop_reason("retries_exhausted")))
        } else {
            ("terminated", Some(Value::Null))
        };
        let evs = vec![
            new_event(events::session_error(
                &failure.error_type,
                &failure.message,
                "terminal",
                &ts,
            )),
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
}
