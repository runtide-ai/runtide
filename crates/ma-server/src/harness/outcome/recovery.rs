// SPDX-License-Identifier: Apache-2.0

//! Idempotent recovery of orphaned outcome evaluation start spans.

use std::collections::HashSet;

use ma_harness::StoredEvent;
use ma_harness::events;
use ma_harness::outcome::{
    OUTCOME_EVALUATION_END, OUTCOME_EVALUATION_START, outcome_evaluation_end,
};
use ma_store::harness::{HarnessCommit, HarnessLease, HarnessRunUpdate};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::super::subagent::ThreadContext;
use super::super::support::new_event;
use super::super::{HarnessError, HarnessRuntime};
use super::judge::JudgeUsage;

const RECOVERY_INTERRUPTED_EXPLANATION: &str = "outcome evaluation interrupted by execution loss";

impl HarnessRuntime {
    /// Closes orphan evaluation start spans with deterministic, idempotent `interrupted` ends.
    pub(in crate::harness) async fn recover_orphan_outcome_span(
        &self,
        lease: &HarnessLease,
        ctx: &ThreadContext,
        history: &[StoredEvent],
    ) -> Result<bool, HarnessError> {
        if ctx.is_child {
            return Ok(false);
        }
        let ended: HashSet<&str> = history
            .iter()
            .filter(|event| event.event_type == OUTCOME_EVALUATION_END)
            .filter_map(|event| {
                event
                    .data
                    .get("outcome_evaluation_start_id")
                    .and_then(Value::as_str)
            })
            .collect();
        let orphans: Vec<&StoredEvent> = history
            .iter()
            .filter(|event| {
                event.event_type == OUTCOME_EVALUATION_START
                    && event
                        .thread_id
                        .as_deref()
                        .is_none_or(|thread| thread == ctx.primary_thread_id)
                    && !ended.contains(event.id.as_str())
            })
            .collect();
        if orphans.is_empty() {
            return Ok(false);
        }
        let ts = events::now_timestamp();
        let usage = JudgeUsage::default().to_value();
        let mut events_to_commit = Vec::with_capacity(orphans.len() + 1);
        for start in orphans {
            let Some(outcome_id) = start.data.get("outcome_id").and_then(Value::as_str) else {
                continue;
            };
            let iteration = start
                .data
                .get("iteration")
                .and_then(Value::as_i64)
                .unwrap_or(0);
            let mut draft = outcome_evaluation_end(
                outcome_id,
                &start.id,
                iteration,
                "interrupted",
                RECOVERY_INTERRUPTED_EXPLANATION,
                &usage,
                &ts,
            );
            let id = deterministic_interrupted_end_id(&start.id);
            draft.id = id.clone();
            if let Some(payload) = draft.payload.as_object_mut() {
                payload.insert("id".to_owned(), Value::String(id));
            }
            events_to_commit.push(new_event(draft));
        }
        if events_to_commit.is_empty() {
            return Ok(false);
        }
        let stop_reason = events::stop_reason("end_turn");
        let mut commit = HarnessCommit {
            events: events_to_commit,
            run: HarnessRunUpdate {
                state: Some("completed".to_owned()),
                release_lease: true,
                ..Default::default()
            },
            ..Default::default()
        };
        commit
            .events
            .push(ctx.status_event("idle", Some(stop_reason.clone()), &ts));
        ctx.apply_status_to_commit(&mut commit, "idle", Some(stop_reason), true);
        self.commit(lease, commit).await?;
        Ok(true)
    }
}

fn deterministic_interrupted_end_id(start_id: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"outcome-evaluation-interrupted:");
    hasher.update(start_id.as_bytes());
    let digest = hex::encode(hasher.finalize());
    let suffix: String = digest.chars().take(32).collect();
    format!("sevt_{suffix}")
}
