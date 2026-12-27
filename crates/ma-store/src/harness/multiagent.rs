// SPDX-License-Identifier: Apache-2.0

//! Multiagent per-thread state, child spawn/resume dispatches, and usage accounting inside
//! `commit_harness` (ADR 0045 / ADR 0072).

use serde_json::{Value, json};
use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;

use crate::StoreError;

#[path = "multiagent_dispatch.rs"]
mod dispatch;

pub(crate) use self::dispatch::{apply_child_dispatches_tx, insert_child_runs_tx};

/// Specification for dispatching one child thread turn atomically with a parent commit.
#[derive(Debug, Clone)]
pub enum ChildThreadDispatch {
    /// Spawns a new predefined or inline child thread and its initial runnable `harness_runs` row.
    Spawn {
        /// Pre-allocated child thread id (`thr_...`).
        child_thread_id: String,
        /// Parent `send_to_agent` / `spawn_inline_agent` `agent.tool_use` event id.
        spawn_tool_use_id: String,
        /// Resolved child `ThreadAgent` snapshot (`agent` or `inline`, without `multiagent`).
        agent_snapshot: Value,
        /// Event id of the child's `agent.thread_message_received` event in the same commit.
        input_event_id: String,
    },
    /// Resumes an existing non-archived, idle, non-`requires_action` child thread with a follow-up.
    Resume {
        /// Existing child thread id (`thr_...`).
        child_thread_id: String,
        /// Parent `send_to_agent` `agent.tool_use` event id.
        dispatch_tool_use_id: String,
        /// Event id of the child's `agent.thread_message_received` event in the same commit.
        input_event_id: String,
    },
}

impl ChildThreadDispatch {
    /// Returns the targeted child thread id.
    #[must_use]
    pub fn child_thread_id(&self) -> &str {
        match self {
            Self::Spawn {
                child_thread_id, ..
            }
            | Self::Resume {
                child_thread_id, ..
            } => child_thread_id,
        }
    }

    /// Returns the child's `agent.thread_message_received` event id.
    #[must_use]
    pub fn input_event_id(&self) -> &str {
        match self {
            Self::Spawn { input_event_id, .. } | Self::Resume { input_event_id, .. } => {
                input_event_id
            }
        }
    }

    /// Returns the parent `agent.tool_use` event id that initiated this dispatch.
    #[must_use]
    pub fn tool_use_id(&self) -> &str {
        match self {
            Self::Spawn {
                spawn_tool_use_id, ..
            } => spawn_tool_use_id,
            Self::Resume {
                dispatch_tool_use_id,
                ..
            } => dispatch_tool_use_id,
        }
    }
}

/// Per-thread status/stats/usage update applied inside `commit_harness`.
#[derive(Debug, Clone, Default)]
pub struct HarnessThreadUpdate {
    /// New thread status (`running`, `idle`, `rescheduling`, `terminated`).
    pub status: Option<String>,
    /// New internal thread stop reason (`Some(Value::Null)` clears).
    pub stop_reason: Option<Value>,
    /// Snapshot cumulative thread usage from completed attempts on idle transition.
    pub snapshot_usage: bool,
}

/// Session-scoped multiagent concurrency and total-thread quotas enforced under the session lock.
#[derive(Debug, Clone, Copy)]
pub struct MultiagentQuota {
    /// Maximum unsettled active child delegations per session.
    pub max_concurrent_threads: i64,
    /// Maximum total child threads created over a session's lifetime (archived still count).
    pub max_threads_per_session: i64,
}

/// Mode for cancelling active child threads during a primary commit.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CancelChildrenMode {
    /// Do not cancel child threads.
    #[default]
    None,
    /// Cancel only child threads linked to the specific `subagent` tool call ids.
    UnsettledFromTurn,
    /// Cancel all non-archived active (`running` / `rescheduling`) child threads in the session.
    AllActive,
}

#[derive(sqlx::FromRow)]
struct ThreadTimingRow {
    status: String,
    stop_reason: Option<Value>,
    usage: Option<Value>,
    stats: Option<Value>,
    active_since: Option<OffsetDateTime>,
    active_seconds: f64,
    created_at: OffsetDateTime,
    is_primary: bool,
}

/// Builds the official `SessionThread.stats` snapshot.
pub(crate) fn build_thread_stats(
    created_at: OffsetDateTime,
    now: OffsetDateTime,
    active_seconds: f64,
    startup_seconds: f64,
) -> Value {
    let duration = (now - created_at).as_seconds_f64().max(0.0);
    json!({
        "duration_seconds": duration,
        "startup_seconds": startup_seconds.max(0.0),
        "active_seconds": active_seconds.max(0.0),
    })
}

/// Adds token counts from a model attempt usage JSON object onto an existing cumulative usage JSON.
pub(crate) fn add_usage_json(existing: &Value, delta: &Value) -> Value {
    let mut map = existing.as_object().cloned().unwrap_or_default();
    let input = delta
        .get("input_tokens")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let output = delta
        .get("output_tokens")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let cache_read = delta
        .get("cache_read_input_tokens")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let cache_creation = delta
        .get("cache_creation_input_tokens")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let cur_input = map.get("input_tokens").and_then(Value::as_i64).unwrap_or(0);
    let cur_output = map
        .get("output_tokens")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let cur_cache_read = map
        .get("cache_read_input_tokens")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    map.insert("input_tokens".to_owned(), json!(cur_input + input));
    map.insert("output_tokens".to_owned(), json!(cur_output + output));
    map.insert(
        "cache_read_input_tokens".to_owned(),
        json!(cur_cache_read + cache_read),
    );
    if cache_creation > 0 || map.contains_key("cache_creation") {
        let creation = map
            .get("cache_creation")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        let cur_5m = creation
            .get("ephemeral_5m_input_tokens")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        let cur_1h = creation
            .get("ephemeral_1h_input_tokens")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        map.insert(
            "cache_creation".to_owned(),
            json!({
                "ephemeral_5m_input_tokens": cur_5m + cache_creation,
                "ephemeral_1h_input_tokens": cur_1h,
            }),
        );
    }
    Value::Object(map)
}

pub(crate) async fn apply_thread_update_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
    thread_id: &str,
    update: &HarnessThreadUpdate,
    now: OffsetDateTime,
) -> Result<(), StoreError> {
    let row = sqlx::query_as::<_, ThreadTimingRow>(
        "SELECT status, stop_reason, usage, stats, active_since, active_seconds, created_at, \
                parent_thread_id IS NULL AS is_primary \
         FROM session_threads \
         WHERE workspace_id = $1 AND session_id = $2 AND id = $3 FOR UPDATE",
    )
    .bind(workspace_id)
    .bind(session_id)
    .bind(thread_id)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound)?;

    let next_status = update.status.as_deref().unwrap_or(&row.status);
    let status_changed = next_status != row.status;
    let next_stop = match &update.stop_reason {
        Some(Value::Null) => None,
        Some(value) => Some(value.clone()),
        None => row.stop_reason.clone(),
    };
    let mut active_seconds = row.active_seconds;
    let mut active_since = row.active_since;
    if row.status == "running" && next_status != "running" {
        if let Some(started) = active_since {
            active_seconds += (now - started).as_seconds_f64().max(0.0);
        }
        active_since = None;
    } else if row.status != "running" && next_status == "running" {
        active_since = Some(now);
    }
    let next_stats = if status_changed || row.stats.is_some() {
        let live_active = active_seconds
            + active_since
                .map(|started| (now - started).as_seconds_f64().max(0.0))
                .unwrap_or(0.0);
        let startup_seconds = row
            .stats
            .as_ref()
            .and_then(|stats| stats.get("startup_seconds"))
            .and_then(Value::as_f64)
            .unwrap_or_else(|| {
                if row.is_primary && next_status == "running" {
                    (now - row.created_at).as_seconds_f64().max(0.0)
                } else {
                    0.0
                }
            });
        Some(build_thread_stats(
            row.created_at,
            now,
            live_active,
            startup_seconds,
        ))
    } else {
        None
    };
    let next_usage = if update.snapshot_usage || next_status == "idle" {
        let attempts: Vec<Value> = sqlx::query_scalar(
            "SELECT usage FROM harness_model_attempts \
             WHERE workspace_id = $1 AND session_id = $2 AND thread_id = $3 \
               AND state = 'completed'",
        )
        .bind(workspace_id)
        .bind(session_id)
        .bind(thread_id)
        .fetch_all(&mut **tx)
        .await?;
        let mut total = json!({
            "input_tokens": 0,
            "output_tokens": 0,
            "cache_read_input_tokens": 0,
        });
        for attempt_usage in &attempts {
            total = add_usage_json(&total, attempt_usage);
        }
        Some(total)
    } else {
        row.usage
    };

    sqlx::query(
        "UPDATE session_threads \
         SET status = $4, stop_reason = $5, usage = $6, stats = $7, \
             active_since = $8, active_seconds = $9, updated_at = now() \
         WHERE workspace_id = $1 AND session_id = $2 AND id = $3",
    )
    .bind(workspace_id)
    .bind(session_id)
    .bind(thread_id)
    .bind(next_status)
    .bind(&next_stop)
    .bind(&next_usage)
    .bind(&next_stats)
    .bind(active_since)
    .bind(active_seconds)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub(crate) async fn wake_parent_run_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
    primary_thread: &str,
) -> Result<(), StoreError> {
    sqlx::query(
        "UPDATE harness_runs \
         SET runnable = true, wake_reason = 'child_thread_updated', updated_at = now() \
         WHERE workspace_id = $1 AND session_id = $2 AND thread_id = $3 \
           AND state NOT IN ('completed', 'cancelled', 'failed')",
    )
    .bind(workspace_id)
    .bind(session_id)
    .bind(primary_thread)
    .execute(&mut **tx)
    .await?;
    Ok(())
}
