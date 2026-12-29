// SPDX-License-Identifier: Apache-2.0

//! Outcome evaluation loop orchestration (ADR 0047).

use ma_harness::StoredEvent;
use ma_harness::events;
use ma_harness::outcome::{
    ActiveOutcome, build_canonical_evidence, clamp_max_iterations, find_active_outcome,
    normalize_outcome_explanation, outcome_evaluation_ongoing, outcome_evaluation_start,
    outcome_feedback_text,
};
use ma_store::harness::{HarnessCommit, HarnessLease, HarnessRunUpdate};
use ma_store::sessions::SessionEventRow;
use ma_store::sessions::projection::{is_primary_visible, project_event_payload};

use super::history::stored_event;
use super::subagent::ThreadContext;
use super::support::new_event;
use super::{HarnessError, HarnessRuntime, StepRuntimeSettings};

mod commit;
mod judge;
mod recovery;
mod rubric;
use self::commit::{OutcomeEnd, outcome_usage_ledger};
use self::judge::{JudgeReport, JudgeResult, JudgeUsage, evaluate_judge};
pub(super) use self::recovery::current_lost_outcome_evaluation;

impl HarnessRuntime {
    /// Reports whether the session currently has a non-terminal, non-superseded outcome.
    pub(super) async fn primary_outcome_pending(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
    ) -> Result<bool, HarnessError> {
        let state_events = self.load_outcome_state_events(lease).await?;
        Ok(find_active_outcome(&state_events, &ctx.primary_thread_id).is_some())
    }

    /// Handles a primary-thread end-of-turn: evaluates the active outcome or commits idle.
    pub(super) async fn drive_primary_outcome_turn(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        mut commit: HarnessCommit,
        ts: &str,
        runtime_settings: StepRuntimeSettings,
    ) -> Result<bool, HarnessError> {
        let state_events = self.load_outcome_state_events(lease).await?;
        let Some(active) = find_active_outcome(&state_events, &ctx.primary_thread_id) else {
            self.finish_primary_idle(
                lease,
                ctx,
                commit,
                events::stop_reason("end_turn"),
                "completed",
                false,
                ts,
            )
            .await?;
            return Ok(false);
        };
        let iteration = active.iteration;
        let max_iterations = clamp_max_iterations(active.max_iterations);
        if iteration >= max_iterations {
            self.finish_primary_idle(
                lease,
                ctx,
                commit,
                events::stop_reason("end_turn"),
                "completed",
                false,
                ts,
            )
            .await?;
            return Ok(false);
        }
        if self.outcome_interrupt_pending(lease).await? {
            self.finish_primary_idle(
                lease,
                ctx,
                commit,
                events::stop_reason("end_turn"),
                "cancelled",
                false,
                ts,
            )
            .await?;
            return Ok(false);
        }
        let pending_tokens = commit
            .usage_delta
            .as_ref()
            .map(|delta| ma_store::usage::TokenUsage::from_json(delta).total())
            .unwrap_or(0);
        if self.outcome_budget_reached(lease, pending_tokens).await? {
            self.finish_primary_idle(
                lease,
                ctx,
                commit,
                events::stop_reason("budget_reached"),
                "completed",
                ctx.is_multiagent,
                ts,
            )
            .await?;
            return Ok(false);
        }
        let session_open_calls = self
            .store
            .list_session_tool_calls(&lease.workspace_id, &lease.session_id)
            .await?;
        if !session_open_calls.is_empty() {
            self.finish_primary_idle(
                lease,
                ctx,
                commit,
                events::stop_reason("end_turn"),
                "completed",
                false,
                ts,
            )
            .await?;
            return Ok(false);
        }
        let start_ts = events::now_timestamp();
        let start = outcome_evaluation_start(&active.outcome_id, iteration, &start_ts);
        let start_id = start.id.clone();
        let ongoing = outcome_evaluation_ongoing(&active.outcome_id, iteration, &start_ts);
        commit.events.push(new_event(start));
        commit.events.push(new_event(ongoing));
        commit.run = HarnessRunUpdate {
            state: Some("running".to_owned()),
            release_lease: false,
            ..Default::default()
        };
        self.commit(lease, commit).await?;
        self.run_outcome_judge(
            lease,
            ctx,
            &active,
            &start_id,
            iteration,
            max_iterations,
            runtime_settings,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_outcome_judge(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        active: &ActiveOutcome,
        start_id: &str,
        iteration: i64,
        max_iterations: i64,
        runtime_settings: StepRuntimeSettings,
    ) -> Result<bool, HarnessError> {
        let rows = self
            .store
            .load_all_session_events(&lease.workspace_id, &lease.session_id)
            .await?;
        let visible = primary_visible_events(rows, &ctx.primary_thread_id);
        let evidence = build_canonical_evidence(&visible, &ctx.primary_thread_id);
        let rubric = match self.resolve_outcome_rubric(lease, &active.rubric).await? {
            Ok(content) => content,
            Err(explanation) => {
                let ts = events::now_timestamp();
                let end = OutcomeEnd {
                    outcome_id: active.outcome_id.clone(),
                    start_id: start_id.to_owned(),
                    iteration,
                    result: "failed",
                    explanation: normalize_outcome_explanation(&explanation),
                    usage: JudgeUsage::default().to_value(),
                    ledger: Vec::new(),
                };
                self.commit_outcome_end_terminal(
                    lease,
                    ctx,
                    end,
                    events::stop_reason("end_turn"),
                    "completed",
                    false,
                    &ts,
                )
                .await?;
                return Ok(false);
            }
        };
        let report = evaluate_judge(
            self,
            lease,
            ctx,
            &active.description,
            &rubric,
            &evidence,
            runtime_settings,
        )
        .await?;
        self.finish_judged_outcome(
            active,
            start_id,
            iteration,
            max_iterations,
            lease,
            ctx,
            report,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn finish_judged_outcome(
        &self,
        active: &ActiveOutcome,
        start_id: &str,
        iteration: i64,
        max_iterations: i64,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        report: JudgeReport,
    ) -> Result<bool, HarnessError> {
        let ts = events::now_timestamp();
        let usage = report.usage.to_value();
        let judge_tokens = report.usage.total();
        let ledger = outcome_usage_ledger(start_id, &report);
        let mut result = match report.result {
            JudgeResult::Satisfied => "satisfied",
            JudgeResult::NeedsRevision => "needs_revision",
            JudgeResult::Failed => "failed",
            JudgeResult::Interrupted => "interrupted",
        };
        let mut explanation = normalize_outcome_explanation(&report.explanation);
        if result != "interrupted" && self.outcome_interrupt_pending(lease).await? {
            result = "interrupted";
            explanation = judge::INTERRUPTED_EXPLANATION.to_owned();
        }
        if result == "needs_revision" && iteration >= max_iterations.saturating_sub(1) {
            result = "max_iterations_reached";
        }
        let end = OutcomeEnd {
            outcome_id: active.outcome_id.clone(),
            start_id: start_id.to_owned(),
            iteration,
            result,
            explanation,
            usage,
            ledger,
        };
        if result == "needs_revision" {
            if self.outcome_budget_reached(lease, judge_tokens).await? {
                self.commit_outcome_end_terminal(
                    lease,
                    ctx,
                    end,
                    events::stop_reason("budget_reached"),
                    "completed",
                    ctx.is_multiagent,
                    &ts,
                )
                .await?;
                return Ok(false);
            }
            if !self
                .outcome_still_active(lease, ctx, active, iteration)
                .await?
            {
                self.commit_outcome_end_terminal(
                    lease,
                    ctx,
                    end,
                    events::stop_reason("end_turn"),
                    "completed",
                    false,
                    &ts,
                )
                .await?;
                return Ok(false);
            }
            let feedback = outcome_feedback_text(iteration, &end.explanation);
            self.commit_outcome_revision(lease, end, &feedback, &ts)
                .await?;
            return Ok(true);
        }
        let run_state = if result == "interrupted" {
            "cancelled"
        } else {
            "completed"
        };
        self.commit_outcome_end_terminal(
            lease,
            ctx,
            end,
            events::stop_reason("end_turn"),
            run_state,
            false,
            &ts,
        )
        .await?;
        Ok(false)
    }

    async fn outcome_still_active(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        active: &ActiveOutcome,
        iteration: i64,
    ) -> Result<bool, HarnessError> {
        let state_events = self.load_outcome_state_events(lease).await?;
        Ok(
            find_active_outcome(&state_events, &ctx.primary_thread_id).is_some_and(|current| {
                current.outcome_id == active.outcome_id && current.iteration == iteration
            }),
        )
    }

    async fn load_outcome_state_events(
        &self,
        lease: &HarnessLease,
    ) -> Result<Vec<StoredEvent>, HarnessError> {
        let rows = self
            .store
            .list_outcome_state_events(&lease.workspace_id, &lease.session_id)
            .await?;
        Ok(rows.into_iter().map(stored_event).collect())
    }

    async fn outcome_budget_reached(
        &self,
        lease: &HarnessLease,
        pending_tokens: i64,
    ) -> Result<bool, HarnessError> {
        let status = self.store.token_budget_status(&lease.workspace_id).await?;
        Ok(status.exceeded()
            || status
                .monthly_token_budget
                .is_some_and(|budget| status.tokens_used.saturating_add(pending_tokens) >= budget))
    }

    async fn outcome_interrupt_pending(&self, lease: &HarnessLease) -> Result<bool, HarnessError> {
        Ok(self
            .store
            .has_unhandled_interrupt_for_thread(
                &lease.workspace_id,
                &lease.session_id,
                &lease.thread_id,
                lease.turn_start_seq,
            )
            .await?)
    }
}

fn primary_visible_events(rows: Vec<SessionEventRow>, primary_thread_id: &str) -> Vec<StoredEvent> {
    let mut events = Vec::new();
    for mut row in rows {
        let is_primary = row
            .thread_id
            .as_deref()
            .is_none_or(|thread| thread == primary_thread_id);
        if !is_primary_visible(is_primary, &row.event_type, &row.data) {
            continue;
        }
        row.data = project_event_payload(&row, true, Some(primary_thread_id));
        events.push(stored_event(row));
    }
    events
}
