// SPDX-License-Identifier: Apache-2.0

//! Outcome evaluation aggregate projection derived from canonical events (ADR 0047).

use ma_domain::outcome::is_outcome_feedback_message;
use serde_json::{Value, json};
use sqlx::{Postgres, Transaction};

use super::{NewSessionEvent, SessionEventRow};
use crate::{Store, StoreError};

const OUTCOME_STATE_EVENTS_SQL: &str = "SELECT workspace_id, session_id, seq, id, thread_id, \
    type AS event_type, data, primary_visible, created_at \
    FROM session_events \
    WHERE workspace_id = $1 AND session_id = $2 \
      AND type IN ('user.define_outcome', 'user.message', 'user.interrupt', \
                   'span.outcome_evaluation_start', 'span.outcome_evaluation_ongoing', \
                   'span.outcome_evaluation_end') \
    ORDER BY seq ASC";

impl Store {
    /// Loads only the event types needed to derive active outcome state and iteration.
    pub async fn list_outcome_state_events(
        &self,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<Vec<SessionEventRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let rows = sqlx::query_as::<_, SessionEventRow>(OUTCOME_STATE_EVENTS_SQL)
            .bind(workspace_id)
            .bind(session_id)
            .fetch_all(&mut *conn)
            .await?;
        conn.finish().await?;
        Ok(rows)
    }
}

const TERMINAL_RESULTS: [&str; 4] = [
    "satisfied",
    "max_iterations_reached",
    "failed",
    "interrupted",
];

/// Explanation recorded when newer user input supersedes an unfinished outcome.
const SUPERSEDED_EXPLANATION: &str = "outcome evaluation superseded by newer user input";

/// Explanation recorded when a primary interrupt stops an unfinished outcome.
const INTERRUPTED_EXPLANATION: &str = "outcome evaluation interrupted by user";

fn is_terminal_outcome(entry: &Value) -> bool {
    entry
        .get("result")
        .and_then(Value::as_str)
        .is_some_and(|result| TERMINAL_RESULTS.contains(&result))
}

/// Returns whether any aggregate row is still non-terminal.
pub(super) fn has_open_outcome(outcomes: &[Value]) -> bool {
    outcomes.iter().any(|entry| !is_terminal_outcome(entry))
}

/// Converges every non-terminal outcome row except `keep` to the terminal `interrupted` result.
///
/// Superseded and interrupted outcomes emit no synthetic end span; the aggregate row settles at
/// the stopping event timestamp so `has_open_outcome` and later model-request projection stop
/// treating it as active.
fn converge_outcomes(outcomes: &mut [Value], keep: Option<&str>, at: Value, explanation: &str) {
    for entry in outcomes.iter_mut() {
        if entry.get("type").and_then(Value::as_str) != Some("outcome_evaluation")
            || is_terminal_outcome(entry)
        {
            continue;
        }
        if keep.is_some_and(|keep| entry.get("outcome_id").and_then(Value::as_str) == Some(keep)) {
            continue;
        }
        entry["result"] = json!("interrupted");
        entry["explanation"] = json!(explanation);
        entry["completed_at"] = at.clone();
    }
}

fn converge_superseded(outcomes: &mut [Value], keep: Option<&str>, at: Value) {
    converge_outcomes(outcomes, keep, at, SUPERSEDED_EXPLANATION);
}

fn converge_interrupted(outcomes: &mut [Value], at: Value) {
    converge_outcomes(outcomes, None, at, INTERRUPTED_EXPLANATION);
}

/// Loads the active outcome id from committed state events inside the caller's transaction.
pub(super) async fn active_outcome_id_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
    primary_thread: &str,
) -> Result<Option<String>, StoreError> {
    let rows = sqlx::query_as::<_, SessionEventRow>(OUTCOME_STATE_EVENTS_SQL)
        .bind(workspace_id)
        .bind(session_id)
        .fetch_all(&mut **tx)
        .await?;
    let mut active = None;
    for row in rows {
        if row
            .thread_id
            .as_deref()
            .is_some_and(|thread| thread != primary_thread)
        {
            continue;
        }
        advance_active_outcome_fields(&mut active, &row.event_type, &row.data);
    }
    Ok(active)
}

/// Advances the tracked active outcome id with one newly appended primary-thread event.
pub(super) fn advance_active_outcome(active: &mut Option<String>, event: &NewSessionEvent) {
    advance_active_outcome_fields(active, &event.event_type, &event.payload);
}

fn advance_active_outcome_fields(active: &mut Option<String>, event_type: &str, data: &Value) {
    match event_type {
        "user.define_outcome" => {
            if let Some(outcome_id) = data.get("outcome_id").and_then(Value::as_str) {
                *active = Some(outcome_id.to_owned());
            }
        }
        "user.message" => {
            if !is_outcome_feedback_message(data) {
                *active = None;
            }
        }
        "user.interrupt" => *active = None,
        "span.outcome_evaluation_end" => {
            let Some(outcome_id) = data.get("outcome_id").and_then(Value::as_str) else {
                return;
            };
            let terminal = data
                .get("result")
                .and_then(Value::as_str)
                .is_some_and(|result| TERMINAL_RESULTS.contains(&result));
            if terminal && active.as_deref() == Some(outcome_id) {
                *active = None;
            }
        }
        _ => {}
    }
}

fn find_outcome<'a>(outcomes: &'a mut [Value], outcome_id: &str) -> Option<&'a mut Value> {
    outcomes.iter_mut().find(|entry| {
        entry.get("outcome_id").and_then(Value::as_str) == Some(outcome_id)
            && entry.get("type").and_then(Value::as_str) == Some("outcome_evaluation")
    })
}

/// Projects one newly appended event onto the session's `outcome_evaluations` aggregate.
///
/// `user.define_outcome` rows are created by the caller. A primary model request for the active
/// outcome marks `running` while the agent produces or revises work; evaluation start/ongoing
/// mark `evaluating`; end stores the verdict and sets `completed_at` only for terminal results
/// (`needs_revision` stays non-terminal). Superseding `user.message`/`user.define_outcome` and
/// stopping `user.interrupt` events converge older non-terminal rows only when
/// `belongs_to_primary` (the same primary-thread predicate used for active-outcome derivation);
/// child-thread events never close a primary row.
pub(super) fn apply_projection(
    outcomes: &mut [Value],
    event: &NewSessionEvent,
    active_outcome_id: Option<&str>,
    belongs_to_primary: bool,
) {
    let payload = &event.payload;
    match event.event_type.as_str() {
        "span.model_request_start" => {
            let Some(outcome_id) = active_outcome_id else {
                return;
            };
            let Some(entry) = find_outcome(outcomes, outcome_id) else {
                return;
            };
            let result = entry
                .get("result")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if matches!(result, "pending" | "needs_revision") {
                entry["result"] = json!("running");
                entry["completed_at"] = Value::Null;
            }
        }
        "span.outcome_evaluation_start" | "span.outcome_evaluation_ongoing" => {
            let Some(outcome_id) = payload.get("outcome_id").and_then(Value::as_str) else {
                return;
            };
            let Some(entry) = find_outcome(outcomes, outcome_id) else {
                return;
            };
            entry["result"] = json!("evaluating");
            entry["explanation"] = Value::Null;
            entry["completed_at"] = Value::Null;
            if let Some(iteration) = payload.get("iteration").and_then(Value::as_i64) {
                entry["iteration"] = json!(iteration);
            }
        }
        "span.outcome_evaluation_end" => {
            let Some(outcome_id) = payload.get("outcome_id").and_then(Value::as_str) else {
                return;
            };
            let Some(entry) = find_outcome(outcomes, outcome_id) else {
                return;
            };
            let result = payload
                .get("result")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if is_terminal_outcome(entry) && !TERMINAL_RESULTS.contains(&result) {
                return;
            }
            entry["result"] = json!(result);
            entry["explanation"] = payload.get("explanation").cloned().unwrap_or(Value::Null);
            if let Some(iteration) = payload.get("iteration").and_then(Value::as_i64) {
                entry["iteration"] = json!(iteration);
            }
            entry["completed_at"] = if TERMINAL_RESULTS.contains(&result) {
                payload.get("processed_at").cloned().unwrap_or(Value::Null)
            } else {
                Value::Null
            };
        }
        "user.message" if belongs_to_primary && !is_outcome_feedback_message(payload) => {
            let at = payload.get("processed_at").cloned().unwrap_or(Value::Null);
            converge_superseded(outcomes, None, at);
        }
        "user.define_outcome" if belongs_to_primary => {
            let keep = payload.get("outcome_id").and_then(Value::as_str);
            let at = payload.get("processed_at").cloned().unwrap_or(Value::Null);
            converge_superseded(outcomes, keep, at);
        }
        "user.interrupt" if belongs_to_primary => {
            let at = payload.get("processed_at").cloned().unwrap_or(Value::Null);
            converge_interrupted(outcomes, at);
        }
        _ => {}
    }
}
