// SPDX-License-Identifier: Apache-2.0

//! Outcome end-span, idle, revision-feedback, and synthetic usage-ledger commits.

use ma_harness::outcome::{outcome_evaluation_end, outcome_feedback_message};
use ma_store::harness::{
    CancelChildrenMode, HarnessCommit, HarnessLease, HarnessRunUpdate, HarnessUsageWrite,
};
use ma_store::sessions::NewSessionEvent;
use serde_json::Value;

use super::super::subagent::ThreadContext;
use super::super::support::new_event;
use super::super::transitions::push_budget_idle_events;
use super::super::{HarnessError, HarnessRuntime};
use super::judge::JudgeReport;

fn is_budget_stop(stop_reason: &Value) -> bool {
    stop_reason.get("type").and_then(Value::as_str) == Some("budget_reached")
}

pub(super) struct OutcomeEnd {
    pub(super) outcome_id: String,
    pub(super) start_id: String,
    pub(super) iteration: i64,
    pub(super) result: &'static str,
    pub(super) explanation: String,
    pub(super) usage: Value,
    pub(super) ledger: Vec<HarnessUsageWrite>,
}

impl HarnessRuntime {
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn finish_primary_idle(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        mut commit: HarnessCommit,
        stop_reason: Value,
        run_state: &'static str,
        cancel_children: bool,
        ts: &str,
    ) -> Result<(), HarnessError> {
        if is_budget_stop(&stop_reason) {
            push_budget_idle_events(ctx, &mut commit.events, stop_reason.clone(), ts);
        } else {
            commit
                .events
                .push(ctx.status_event("idle", Some(stop_reason.clone()), ts));
        }
        ctx.apply_status_to_commit(&mut commit, "idle", Some(stop_reason), true);
        commit.run = HarnessRunUpdate {
            state: Some(run_state.to_owned()),
            release_lease: true,
            ..Default::default()
        };
        if cancel_children && ctx.is_multiagent {
            commit.cancel_children = CancelChildrenMode::AllActive;
        }
        self.commit(lease, commit).await?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn commit_outcome_end_terminal(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        end: OutcomeEnd,
        stop_reason: Value,
        run_state: &'static str,
        cancel_children: bool,
        ts: &str,
    ) -> Result<(), HarnessError> {
        let mut events = vec![outcome_end_event(&end, ts)];
        if is_budget_stop(&stop_reason) {
            push_budget_idle_events(ctx, &mut events, stop_reason.clone(), ts);
        } else {
            events.push(ctx.status_event("idle", Some(stop_reason.clone()), ts));
        }
        let mut commit = HarnessCommit {
            events,
            usage_ledger: end.ledger,
            run: HarnessRunUpdate {
                state: Some(run_state.to_owned()),
                release_lease: true,
                ..Default::default()
            },
            ..Default::default()
        };
        ctx.apply_status_to_commit(&mut commit, "idle", Some(stop_reason), true);
        if cancel_children && ctx.is_multiagent {
            commit.cancel_children = CancelChildrenMode::AllActive;
        }
        self.commit(lease, commit).await?;
        Ok(())
    }

    pub(super) async fn commit_outcome_revision(
        &self,
        lease: &HarnessLease,
        end: OutcomeEnd,
        feedback: &str,
        ts: &str,
    ) -> Result<(), HarnessError> {
        let commit = HarnessCommit {
            events: vec![
                outcome_end_event(&end, ts),
                new_event(outcome_feedback_message(feedback, ts)),
            ],
            usage_ledger: end.ledger,
            run: HarnessRunUpdate {
                state: Some("running".to_owned()),
                release_lease: false,
                ..Default::default()
            },
            ..Default::default()
        };
        self.commit(lease, commit).await?;
        Ok(())
    }
}

fn outcome_end_event(end: &OutcomeEnd, ts: &str) -> NewSessionEvent {
    new_event(outcome_evaluation_end(
        &end.outcome_id,
        &end.start_id,
        end.iteration,
        end.result,
        &end.explanation,
        &end.usage,
        ts,
    ))
}

pub(super) fn outcome_usage_ledger(start_id: &str, report: &JudgeReport) -> Vec<HarnessUsageWrite> {
    if report.attempts == 0 {
        return Vec::new();
    }
    let (Some(provider), Some(model)) = (report.provider_id.as_deref(), report.model.as_deref())
    else {
        return Vec::new();
    };
    let suffix = start_id.strip_prefix("sevt_").unwrap_or(start_id);
    vec![HarnessUsageWrite {
        attempt_id: format!("matt_outcome_{suffix}"),
        provider_id: provider.to_owned(),
        model: model.to_owned(),
        usage: report.usage.to_value(),
    }]
}
