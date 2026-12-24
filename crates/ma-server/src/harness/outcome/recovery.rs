// SPDX-License-Identifier: Apache-2.0

//! Recovery of an interrupted outcome evaluation after execution loss (ADR 0063).

use ma_harness::StoredEvent;
use ma_harness::events;
use ma_harness::outcome::{
    OUTCOME_EVALUATION_END, OUTCOME_EVALUATION_START, is_outcome_feedback_message,
    outcome_evaluation_end,
};
use ma_store::harness::{HarnessCommit, HarnessLease, HarnessRunUpdate};
use serde_json::Value;

use super::super::subagent::ThreadContext;
use super::super::support::new_event;
use super::super::{HarnessError, HarnessRuntime, StepRuntimeSettings};
use super::judge::{INTERRUPTED_EXPLANATION, JudgeUsage};

/// A trailing primary-thread evaluation start that never reached an end span.
pub(in crate::harness) struct LostOutcomeEvaluation {
    /// Canonical start span id the next cycle replaces.
    pub(in crate::harness) start_id: String,
    /// Outcome being evaluated when execution was lost.
    pub(in crate::harness) outcome_id: String,
    /// 0-indexed iteration being evaluated when execution was lost.
    pub(in crate::harness) iteration: i64,
}

/// Finds the newest primary-thread evaluation start that has no later settled cycle.
///
/// A later `user.define_outcome`, non-feedback `user.message`, or `span.outcome_evaluation_end`
/// for the same outcome closes the window; `user.interrupt` keeps it open so recovery can record
/// the explicit interrupt as the terminal verdict.
pub(in crate::harness) fn current_lost_outcome_evaluation(
    events: &[StoredEvent],
    primary_thread_id: &str,
) -> Option<LostOutcomeEvaluation> {
    let mut current: Option<LostOutcomeEvaluation> = None;
    for event in events {
        if event
            .thread_id
            .as_deref()
            .is_some_and(|thread| thread != primary_thread_id)
        {
            continue;
        }
        match event.event_type.as_str() {
            "user.define_outcome" => current = None,
            "user.message" if !is_outcome_feedback_message(&event.data) => current = None,
            OUTCOME_EVALUATION_START => {
                let Some(outcome_id) = event.data.get("outcome_id").and_then(Value::as_str) else {
                    continue;
                };
                let iteration = event
                    .data
                    .get("iteration")
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                current = Some(LostOutcomeEvaluation {
                    start_id: event.id.clone(),
                    outcome_id: outcome_id.to_owned(),
                    iteration,
                });
            }
            OUTCOME_EVALUATION_END => {
                let start_id = event
                    .data
                    .get("outcome_evaluation_start_id")
                    .and_then(Value::as_str);
                let outcome_id = event.data.get("outcome_id").and_then(Value::as_str);
                let settled = current.as_ref().is_some_and(|lost| {
                    start_id == Some(lost.start_id.as_str())
                        || outcome_id == Some(lost.outcome_id.as_str())
                });
                if settled {
                    current = None;
                }
            }
            _ => {}
        }
    }
    current
}

impl HarnessRuntime {
    /// Re-enters outcome evaluation for a primary run recovered after execution loss.
    ///
    /// Returns `true` when a `needs_revision` cycle committed feedback and the run should
    /// continue with the revision turn; otherwise the turn was settled.
    pub(in crate::harness) async fn reevaluate_lost_outcome_evaluation(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        runtime_settings: StepRuntimeSettings,
    ) -> Result<bool, HarnessError> {
        let state_events = self.load_outcome_state_events(lease).await?;
        let Some(lost) = current_lost_outcome_evaluation(&state_events, &ctx.primary_thread_id)
        else {
            // A concurrent user input superseded or settled the lost cycle; keep the claim and
            // process the new state instead of releasing it unsettled.
            return Ok(true);
        };
        if self.outcome_interrupt_pending(lease).await? {
            self.close_lost_outcome_interrupted(lease, ctx, &lost)
                .await?;
            return Ok(false);
        }
        let ts = events::now_timestamp();
        self.drive_primary_outcome_turn(lease, ctx, HarnessCommit::default(), &ts, runtime_settings)
            .await
    }

    async fn close_lost_outcome_interrupted(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        lost: &LostOutcomeEvaluation,
    ) -> Result<(), HarnessError> {
        let ts = events::now_timestamp();
        let usage = JudgeUsage::default().to_value();
        let end = outcome_evaluation_end(
            &lost.outcome_id,
            &lost.start_id,
            lost.iteration,
            "interrupted",
            INTERRUPTED_EXPLANATION,
            &usage,
            &ts,
        );
        let stop_reason = events::stop_reason("end_turn");
        let mut commit = HarnessCommit {
            events: vec![
                new_event(end),
                ctx.status_event("idle", Some(stop_reason.clone()), &ts),
            ],
            run: HarnessRunUpdate {
                state: Some("cancelled".to_owned()),
                release_lease: true,
                ..Default::default()
            },
            ..Default::default()
        };
        ctx.apply_status_to_commit(&mut commit, "idle", Some(stop_reason), true);
        self.commit(lease, commit).await?;
        Ok(())
    }
}
