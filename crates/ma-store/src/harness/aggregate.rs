// SPDX-License-Identifier: Apache-2.0

//! Multiagent child cancellation and session aggregate status recomputation (ADR 0045).

use std::collections::{HashMap, HashSet};

use serde_json::{Map, Value, json};
use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;

use crate::sessions::{
    NewSessionEvent, SessionEventRow, SessionStatusWrite, format_rfc3339,
    transition_session_status_tx,
};
use crate::{Store, StoreError};

use super::multiagent::{
    CancelChildrenMode, HarnessThreadUpdate, add_usage_json, apply_thread_update_tx,
    build_thread_stats, wake_parent_run_tx,
};
use super::{HarnessLease, HarnessSessionUpdate};

fn new_event_id() -> String {
    format!("sevt_{}", uuid::Uuid::now_v7().simple())
}

/// Marks every non-terminal tool call on the given threads as cancelled.
pub(crate) async fn cancel_thread_tool_calls_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
    thread_ids: &[&str],
) -> Result<(), StoreError> {
    if thread_ids.is_empty() {
        return Ok(());
    }
    sqlx::query(
        "UPDATE harness_tool_calls \
         SET state = 'cancelled', updated_at = now() \
         WHERE workspace_id = $1 AND session_id = $2 AND thread_id = ANY($3) \
           AND state IN ('pending_confirmation', 'dispatched', 'waiting_custom_result', 'waiting_thread')",
    )
    .bind(workspace_id)
    .bind(session_id)
    .bind(thread_ids)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

#[derive(sqlx::FromRow)]
struct ThreadAggregateRow {
    id: String,
    parent_thread_id: Option<String>,
    status: String,
    stop_reason: Option<Value>,
}

#[derive(sqlx::FromRow)]
struct ChildCancelRow {
    id: String,
    agent_snapshot: Value,
    active_since: Option<OffsetDateTime>,
    active_seconds: f64,
    created_at: OffsetDateTime,
}

fn thread_agent_name(snapshot: &Value) -> String {
    snapshot
        .get("name")
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty())
        .unwrap_or("agent")
        .to_owned()
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn cancel_active_children_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
    primary_thread: &str,
    mode: CancelChildrenMode,
    target_child_ids: &[String],
    next_seq: &mut i64,
    outcomes: &mut Vec<Value>,
    now: OffsetDateTime,
) -> Result<Vec<SessionEventRow>, StoreError> {
    if mode == CancelChildrenMode::None {
        return Ok(Vec::new());
    }
    let children: Vec<ChildCancelRow> = match mode {
        CancelChildrenMode::None => Vec::new(),
        CancelChildrenMode::UnsettledFromTurn => {
            if target_child_ids.is_empty() {
                Vec::new()
            } else {
                sqlx::query_as::<_, ChildCancelRow>(
                    "SELECT id, agent_snapshot, active_since, active_seconds, created_at \
                     FROM session_threads \
                     WHERE workspace_id = $1 AND session_id = $2 \
                       AND parent_thread_id IS NOT NULL \
                       AND archived_at IS NULL \
                       AND status IN ('running', 'rescheduling') \
                       AND id = ANY($3) \
                     ORDER BY spawn_seq ASC, id ASC FOR UPDATE",
                )
                .bind(workspace_id)
                .bind(session_id)
                .bind(target_child_ids)
                .fetch_all(&mut **tx)
                .await?
            }
        }
        CancelChildrenMode::AllActive => {
            sqlx::query_as::<_, ChildCancelRow>(
                "SELECT id, agent_snapshot, active_since, active_seconds, created_at \
                 FROM session_threads \
                 WHERE workspace_id = $1 AND session_id = $2 \
                   AND parent_thread_id IS NOT NULL \
                   AND archived_at IS NULL \
                   AND status IN ('running', 'rescheduling') \
                 ORDER BY spawn_seq ASC, id ASC FOR UPDATE",
            )
            .bind(workspace_id)
            .bind(session_id)
            .fetch_all(&mut **tx)
            .await?
        }
    };
    if children.is_empty() {
        return Ok(Vec::new());
    }
    let ts = format_rfc3339(now);
    let thread_ids: Vec<&str> = children.iter().map(|child| child.id.as_str()).collect();
    sqlx::query(
        "UPDATE harness_runs \
         SET state = 'cancelled', runnable = false, lease_owner = NULL, \
             lease_expires_at = NULL, completed_at = now(), updated_at = now() \
         WHERE workspace_id = $1 AND session_id = $2 AND thread_id = ANY($3) \
           AND state NOT IN ('completed', 'cancelled', 'failed')",
    )
    .bind(workspace_id)
    .bind(session_id)
    .bind(&thread_ids)
    .execute(&mut **tx)
    .await?;
    cancel_thread_tool_calls_tx(tx, workspace_id, session_id, &thread_ids).await?;
    let mut active_seconds = Vec::with_capacity(children.len());
    let mut stats = Vec::with_capacity(children.len());
    let mut events = Vec::with_capacity(children.len());
    for child in &children {
        let child_active_seconds = child.active_seconds
            + child
                .active_since
                .map(|started| (now - started).as_seconds_f64().max(0.0))
                .unwrap_or(0.0);
        active_seconds.push(child_active_seconds);
        stats.push(build_thread_stats(
            child.created_at,
            now,
            child_active_seconds,
            0.0,
        ));
        let id = new_event_id();
        let agent_name = thread_agent_name(&child.agent_snapshot);
        events.push(NewSessionEvent {
            id: id.clone(),
            event_type: "session.thread_status_terminated".to_owned(),
            payload: json!({
                "type": "session.thread_status_terminated",
                "id": id,
                "processed_at": ts,
                "session_thread_id": child.id,
                "agent_name": agent_name,
            }),
            thread_id: Some(child.id.clone()),
            outcome: None,
        });
    }
    crate::sessions::terminate_thread_tx(
        tx,
        workspace_id,
        session_id,
        &thread_ids,
        &active_seconds,
        &stats,
    )
    .await?;
    let existing = HashMap::new();
    let (rows, _, _) = Store::append_event_rows(
        tx,
        workspace_id,
        session_id,
        primary_thread,
        primary_thread,
        &events,
        &existing,
        next_seq,
        outcomes,
    )
    .await?;
    Ok(rows)
}

/// Recomputes aggregate session `(status, stop_reason)` across all non-archived threads and
/// emits `session.status_*` on the primary thread when the aggregate changes.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn recompute_session_aggregate_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
    primary_thread: &str,
    current_status: &str,
    current_stop_reason: Option<&Value>,
    force_status: Option<&str>,
    force_stop_reason: Option<&Value>,
    next_seq: &mut i64,
    outcomes: &mut Vec<Value>,
    now: OffsetDateTime,
) -> Result<(String, Option<Value>, Vec<SessionEventRow>), StoreError> {
    if current_status == "terminated" {
        return Ok((
            current_status.to_owned(),
            current_stop_reason.cloned(),
            Vec::new(),
        ));
    }
    let threads = sqlx::query_as::<_, ThreadAggregateRow>(
        "SELECT id, parent_thread_id, status, stop_reason FROM session_threads \
         WHERE workspace_id = $1 AND session_id = $2 AND archived_at IS NULL \
         ORDER BY CASE WHEN parent_thread_id IS NULL THEN 0 ELSE 1 END, spawn_seq ASC NULLS FIRST, id ASC",
    )
    .bind(workspace_id)
    .bind(session_id)
    .fetch_all(&mut **tx)
    .await?;

    let (agg_status, agg_stop) =
        compute_aggregate_status(&threads, primary_thread, force_status, force_stop_reason);

    if agg_status == current_status && agg_stop.as_ref() == current_stop_reason {
        return Ok((agg_status, agg_stop, Vec::new()));
    }

    let ts = format_rfc3339(now);
    let id = new_event_id();
    let (event_type, payload) = aggregate_status_event(&agg_status, agg_stop.as_ref(), &id, &ts);
    let event = NewSessionEvent {
        id,
        event_type: event_type.to_owned(),
        payload,
        thread_id: Some(primary_thread.to_owned()),
        outcome: None,
    };
    let existing = HashMap::new();
    let (rows, _, _) = Store::append_event_rows(
        tx,
        workspace_id,
        session_id,
        primary_thread,
        primary_thread,
        &[event],
        &existing,
        next_seq,
        outcomes,
    )
    .await?;
    Ok((agg_status, agg_stop, rows))
}

fn compute_aggregate_status(
    threads: &[ThreadAggregateRow],
    primary_thread: &str,
    force_status: Option<&str>,
    force_stop_reason: Option<&Value>,
) -> (String, Option<Value>) {
    let primary = threads
        .iter()
        .find(|row| row.id == primary_thread || row.parent_thread_id.is_none());
    if force_status == Some("terminated") || primary.is_some_and(|row| row.status == "terminated") {
        return ("terminated".to_owned(), None);
    }
    if let Some(forced) = force_status {
        return (
            forced.to_owned(),
            force_stop_reason.filter(|v| !v.is_null()).cloned(),
        );
    }
    if threads.iter().any(|row| row.status == "running") {
        return ("running".to_owned(), None);
    }
    if threads.iter().any(|row| row.status == "rescheduling") {
        return ("rescheduling".to_owned(), None);
    }
    let mut req_ids: Vec<String> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    for row in threads {
        if row.status == "idle"
            && let Some(stop) = &row.stop_reason
            && stop.get("type").and_then(Value::as_str) == Some("requires_action")
            && let Some(ids) = stop.get("event_ids").and_then(Value::as_array)
        {
            for id in ids.iter().filter_map(Value::as_str) {
                if seen.insert(id.to_owned()) {
                    req_ids.push(id.to_owned());
                }
            }
        }
    }
    let stop = if !req_ids.is_empty() {
        Some(json!({"type": "requires_action", "event_ids": req_ids}))
    } else {
        primary
            .and_then(|row| row.stop_reason.clone())
            .or_else(|| Some(json!({"type": "end_turn"})))
    };
    ("idle".to_owned(), stop)
}

fn aggregate_status_event(
    status: &str,
    stop_reason: Option<&Value>,
    id: &str,
    ts: &str,
) -> (&'static str, Value) {
    match status {
        "running" => (
            "session.status_running",
            json!({"type": "session.status_running", "id": id, "processed_at": ts}),
        ),
        "rescheduling" => (
            "session.status_rescheduled",
            json!({"type": "session.status_rescheduled", "id": id, "processed_at": ts}),
        ),
        "terminated" => (
            "session.status_terminated",
            json!({"type": "session.status_terminated", "id": id, "processed_at": ts}),
        ),
        _ => {
            let mut map = Map::new();
            map.insert(
                "type".to_owned(),
                Value::String("session.status_idle".to_owned()),
            );
            map.insert("id".to_owned(), Value::String(id.to_owned()));
            map.insert("processed_at".to_owned(), Value::String(ts.to_owned()));
            if let Some(stop) = stop_reason {
                map.insert("stop_reason".to_owned(), stop.clone());
            }
            ("session.status_idle", Value::Object(map))
        }
    }
}

/// Inputs for finalizing thread, child-cancellation, and session aggregate
/// state at the end of a `commit_harness` transaction.
pub(crate) struct SessionCommitFinalize<'a> {
    pub(crate) lease: &'a HarnessLease,
    pub(crate) primary_thread: &'a str,
    pub(crate) session_status: &'a str,
    pub(crate) session_stop_reason: Option<&'a Value>,
    pub(crate) session_usage: &'a Value,
    pub(crate) thread_update: Option<&'a HarnessThreadUpdate>,
    pub(crate) session_update: HarnessSessionUpdate,
    pub(crate) usage_delta: Option<&'a Value>,
    pub(crate) cancel_children: CancelChildrenMode,
    pub(crate) cancel_child_thread_ids: &'a [String],
    pub(crate) wake_parent_run: bool,
    pub(crate) recompute_session_aggregate: bool,
    pub(crate) new_count: usize,
    pub(crate) now: OffsetDateTime,
}

pub(crate) async fn finalize_commit_session_tx(
    tx: &mut Transaction<'_, Postgres>,
    finalize: SessionCommitFinalize<'_>,
    next_seq: &mut i64,
    outcomes: &mut Vec<Value>,
    rows: &mut Vec<SessionEventRow>,
) -> Result<(String, usize), StoreError> {
    let SessionCommitFinalize {
        lease,
        primary_thread,
        session_status,
        session_stop_reason,
        session_usage,
        thread_update,
        session_update,
        usage_delta,
        cancel_children,
        cancel_child_thread_ids,
        wake_parent_run,
        recompute_session_aggregate,
        new_count,
        now,
    } = finalize;
    if let Some(update) = thread_update {
        apply_thread_update_tx(
            tx,
            &lease.workspace_id,
            &lease.session_id,
            &lease.thread_id,
            update,
            now,
        )
        .await?;
    }
    let cancelled_rows = cancel_active_children_tx(
        tx,
        &lease.workspace_id,
        &lease.session_id,
        primary_thread,
        cancel_children,
        cancel_child_thread_ids,
        next_seq,
        outcomes,
        now,
    )
    .await?;
    let mut extra_events = cancelled_rows.len();
    rows.extend(cancelled_rows);
    if wake_parent_run && lease.thread_id != primary_thread {
        wake_parent_run_tx(tx, &lease.workspace_id, &lease.session_id, primary_thread).await?;
    }
    let (status_owned, stop_reason, agg_rows) = if recompute_session_aggregate {
        recompute_session_aggregate_tx(
            tx,
            &lease.workspace_id,
            &lease.session_id,
            primary_thread,
            session_status,
            session_stop_reason,
            session_update.status.as_deref(),
            session_update.stop_reason.as_ref(),
            next_seq,
            outcomes,
            now,
        )
        .await?
    } else {
        let st = session_update
            .status
            .clone()
            .unwrap_or_else(|| session_status.to_owned());
        let sr = session_update
            .stop_reason
            .clone()
            .or_else(|| session_stop_reason.cloned());
        (st, sr, Vec::new())
    };
    extra_events += agg_rows.len();
    rows.extend(agg_rows);
    let usage = if let Some(delta) = usage_delta {
        add_usage_json(session_usage, delta)
    } else {
        session_update
            .usage
            .clone()
            .unwrap_or_else(|| session_usage.clone())
    };
    let session_changed = status_owned != session_status
        || stop_reason.as_ref() != session_stop_reason
        || usage_delta.is_some()
        || session_update.usage.is_some();
    if new_count > 0 || extra_events > 0 || session_changed {
        let outcome_evaluations = Value::Array(outcomes.clone());
        let _ = transition_session_status_tx(
            tx,
            &lease.workspace_id,
            &lease.session_id,
            &SessionStatusWrite {
                status: &status_owned,
                stop_reason: stop_reason.as_ref(),
                usage: Some(&usage),
                outcome_evaluations: Some(&outcome_evaluations),
                at: now,
            },
        )
        .await?;
    }
    if status_owned == "terminated" {
        Store::stop_session_work_and_revoke_tokens(tx, &lease.workspace_id, &lease.session_id, now)
            .await?;
    }
    Ok((status_owned, extra_events))
}
