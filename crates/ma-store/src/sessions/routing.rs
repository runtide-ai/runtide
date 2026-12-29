// SPDX-License-Identifier: Apache-2.0

//! Cross-thread user event routing, settle validation, and per-thread harness waking (ADR 0045).

use std::collections::{HashMap, HashSet};

use serde_json::Value;
use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;

use super::projection::is_routed_settle_event;
use super::{NewSessionEvent, SessionEventRow, StoreError};
use crate::work::SessionFence;

#[derive(sqlx::FromRow)]
struct ThreadGateRow {
    status: String,
    stop_reason: Option<Value>,
    archived_at: Option<OffsetDateTime>,
}

#[derive(sqlx::FromRow)]
struct ToolCallRouteRow {
    thread_id: String,
    family: String,
    state: String,
    work_id: Option<String>,
    claim_generation: Option<i64>,
}

fn settle_call_id<'a>(event_type: &str, payload: &'a Value) -> Option<&'a str> {
    let field = if event_type == "user.custom_tool_result" {
        "custom_tool_use_id"
    } else {
        "tool_use_id"
    };
    payload.get(field).and_then(Value::as_str)
}

fn is_settle_or_interrupt(event_type: &str) -> bool {
    matches!(
        event_type,
        "user.tool_confirmation"
            | "user.tool_result"
            | "user.custom_tool_result"
            | "user.interrupt"
    )
}

fn requested_thread_id(event: &NewSessionEvent) -> Option<&str> {
    event
        .payload
        .get("session_thread_id")
        .and_then(Value::as_str)
        .or(event.thread_id.as_deref())
}

async fn cached_thread_gate<'a>(
    tx: &mut Transaction<'_, Postgres>,
    cache: &'a mut HashMap<String, ThreadGateRow>,
    workspace_id: &str,
    session_id: &str,
    thread_id: &str,
) -> Result<&'a ThreadGateRow, StoreError> {
    if !cache.contains_key(thread_id) {
        let loaded = sqlx::query_as::<_, ThreadGateRow>(
            "SELECT status, stop_reason, archived_at FROM session_threads \
             WHERE workspace_id = $1 AND session_id = $2 AND id = $3",
        )
        .bind(workspace_id)
        .bind(session_id)
        .bind(thread_id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        cache.insert(thread_id.to_owned(), loaded);
    }
    cache.get(thread_id).ok_or(StoreError::NotFound)
}

async fn ensure_thread_unarchived(
    tx: &mut Transaction<'_, Postgres>,
    cache: &mut HashMap<String, ThreadGateRow>,
    workspace_id: &str,
    session_id: &str,
    thread_id: &str,
) -> Result<(), StoreError> {
    let thread = cached_thread_gate(tx, cache, workspace_id, session_id, thread_id).await?;
    if thread.archived_at.is_some() {
        return Err(StoreError::Conflict(
            "session thread is archived".to_owned(),
        ));
    }
    Ok(())
}

async fn has_allow_confirmation(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
    tool_use_id: &str,
) -> Result<bool, StoreError> {
    sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS( \
            SELECT 1 FROM session_events \
            WHERE workspace_id = $1 AND session_id = $2 \
              AND type = 'user.tool_confirmation' \
              AND data->>'tool_use_id' = $3 \
              AND data->>'result' = 'allow')",
    )
    .bind(workspace_id)
    .bind(session_id)
    .bind(tool_use_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(Into::into)
}

fn enforce_fence(call: &ToolCallRouteRow, fence: &SessionFence) -> Result<(), StoreError> {
    if let Some(row_work) = call.work_id.as_deref() {
        if row_work != fence.work_id {
            return Err(StoreError::SessionTokenStale);
        }
        let generation_ok = call.claim_generation.is_none_or(|generation| {
            generation == fence.claim_generation || (generation == 0 && fence.claim_generation == 1)
        });
        if !generation_ok {
            return Err(StoreError::SessionTokenStale);
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn validate_call_match(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
    event_type: &str,
    tool_use_id: &str,
    call: &ToolCallRouteRow,
    fence: Option<&SessionFence>,
    strict_child: bool,
) -> Result<(), StoreError> {
    if !strict_child && fence.is_none() {
        return Ok(());
    }
    match event_type {
        "user.tool_result" => {
            let confirmed = call.state == "pending_confirmation"
                && has_allow_confirmation(tx, workspace_id, session_id, tool_use_id).await?;
            if call.family != "builtin" || (call.state != "dispatched" && !confirmed) {
                return Err(StoreError::Invalid(
                    "tool result does not match an open tool call".to_owned(),
                ));
            }
            if let Some(fence) = fence {
                enforce_fence(call, fence)?;
            }
        }
        "user.custom_tool_result" => {
            if call.family != "custom" || call.state != "waiting_custom_result" {
                return Err(StoreError::Invalid(
                    "tool result does not match an open tool call".to_owned(),
                ));
            }
            if let Some(fence) = fence {
                enforce_fence(call, fence)?;
            }
        }
        "user.tool_confirmation"
            if call.state != "pending_confirmation"
                || !matches!(call.family.as_str(), "builtin" | "mcp" | "web") =>
        {
            return Err(StoreError::Conflict(
                "tool confirmation does not match an open pending confirmation".to_owned(),
            ));
        }
        _ => {}
    }
    Ok(())
}

fn set_child_thread_id(payload: &mut Value, child_thread_id: &str) {
    if let Some(object) = payload.as_object_mut() {
        object.insert(
            "session_thread_id".to_owned(),
            Value::String(child_thread_id.to_owned()),
        );
    }
}

#[allow(clippy::too_many_arguments)]
async fn resolve_settle_event_tx(
    tx: &mut Transaction<'_, Postgres>,
    cache: &mut HashMap<String, ThreadGateRow>,
    workspace_id: &str,
    session_id: &str,
    primary_thread: &str,
    event: &NewSessionEvent,
    explicit_tid: Option<&str>,
    fence: Option<&SessionFence>,
) -> Result<NewSessionEvent, StoreError> {
    if let Some(tid) = explicit_tid {
        ensure_thread_unarchived(tx, cache, workspace_id, session_id, tid).await?;
    }
    let call_id = settle_call_id(&event.event_type, &event.payload);
    let call = match call_id {
        Some(tool_use_id) => {
            sqlx::query_as::<_, ToolCallRouteRow>(
                "SELECT thread_id, family, state, work_id, claim_generation \
                 FROM harness_tool_calls \
                 WHERE tool_use_id = $1 AND workspace_id = $2 AND session_id = $3 FOR UPDATE",
            )
            .bind(tool_use_id)
            .bind(workspace_id)
            .bind(session_id)
            .fetch_optional(&mut **tx)
            .await?
        }
        None => None,
    };
    let target_tid = match (explicit_tid, call) {
        (Some(tid), Some(call)) => {
            if call.thread_id != tid {
                return Err(StoreError::Conflict(
                    "session_thread_id does not match the tool call's owning thread".to_owned(),
                ));
            }
            if let Some(tool_use_id) = call_id {
                validate_call_match(
                    tx,
                    workspace_id,
                    session_id,
                    &event.event_type,
                    tool_use_id,
                    &call,
                    fence,
                    tid != primary_thread,
                )
                .await?;
            }
            tid.to_owned()
        }
        (None, Some(call)) => {
            ensure_thread_unarchived(tx, cache, workspace_id, session_id, &call.thread_id).await?;
            if let Some(tool_use_id) = call_id {
                validate_call_match(
                    tx,
                    workspace_id,
                    session_id,
                    &event.event_type,
                    tool_use_id,
                    &call,
                    fence,
                    call.thread_id != primary_thread,
                )
                .await?;
            }
            call.thread_id
        }
        (Some(tid), None) => {
            if fence.is_some() {
                return Err(StoreError::Invalid(
                    "tool result does not match an open tool call".to_owned(),
                ));
            }
            if tid != primary_thread {
                return Err(StoreError::Conflict(
                    "tool call does not match an open call on the target thread".to_owned(),
                ));
            }
            tid.to_owned()
        }
        (None, None) => {
            if fence.is_some() {
                return Err(StoreError::Invalid(
                    "tool result does not match an open tool call".to_owned(),
                ));
            }
            primary_thread.to_owned()
        }
    };
    let mut next = event.clone();
    next.thread_id = Some(target_tid.clone());
    if target_tid != primary_thread {
        set_child_thread_id(&mut next.payload, &target_tid);
    }
    Ok(next)
}

/// Resolves target threads, validates cross-thread settle ownership/fences, and populates
/// `session_thread_id` on child-routed settle events before persistence.
pub(crate) async fn resolve_user_events_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
    primary_thread: &str,
    events: &[NewSessionEvent],
    existing_events: &HashMap<String, SessionEventRow>,
    fence: Option<&SessionFence>,
) -> Result<Vec<NewSessionEvent>, StoreError> {
    let mut resolved = Vec::with_capacity(events.len());
    let mut cache: HashMap<String, ThreadGateRow> = HashMap::new();

    for event in events {
        if let Some(existing) = existing_events.get(&event.id) {
            let mut replay = event.clone();
            if is_routed_settle_event(&replay.event_type)
                && requested_thread_id(&replay).is_none()
                && let Some(existing_tid) = existing.thread_id.as_deref()
                && existing_tid != primary_thread
            {
                replay.thread_id = Some(existing_tid.to_owned());
                set_child_thread_id(&mut replay.payload, existing_tid);
            }
            resolved.push(replay);
            continue;
        }

        let explicit_tid = requested_thread_id(event).map(str::to_owned);
        if is_routed_settle_event(&event.event_type) {
            let next = resolve_settle_event_tx(
                tx,
                &mut cache,
                workspace_id,
                session_id,
                primary_thread,
                event,
                explicit_tid.as_deref(),
                fence,
            )
            .await?;
            resolved.push(next);
            continue;
        }

        if event.event_type == "user.interrupt" {
            let mut next = event.clone();
            if let Some(tid) = explicit_tid.as_deref() {
                ensure_thread_unarchived(tx, &mut cache, workspace_id, session_id, tid).await?;
                next.thread_id = Some(tid.to_owned());
            } else {
                next.thread_id = Some(primary_thread.to_owned());
            }
            resolved.push(next);
            continue;
        }

        let target_tid = explicit_tid.unwrap_or_else(|| primary_thread.to_owned());
        let thread =
            cached_thread_gate(tx, &mut cache, workspace_id, session_id, &target_tid).await?;
        if thread.archived_at.is_some() {
            return Err(StoreError::Conflict(
                "session thread is archived".to_owned(),
            ));
        }
        let requires_action = thread.status == ma_domain::SessionStatus::Idle.as_str()
            && thread
                .stop_reason
                .as_ref()
                .and_then(|value| value.get("type"))
                .and_then(Value::as_str)
                == Some("requires_action");
        if requires_action && !is_settle_or_interrupt(&event.event_type) {
            return Err(StoreError::Invalid(format!(
                "session thread is waiting for user input (requires_action); {} is rejected until settled",
                event.event_type
            )));
        }
        let mut next = event.clone();
        next.thread_id = Some(target_tid);
        resolved.push(next);
    }

    Ok(resolved)
}

/// Wakes active harness runs across every thread affected by newly appended events.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn wake_threads_on_events_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
    primary_thread: &str,
    rows: &[SessionEventRow],
    session_status: &str,
    stop_reason: Option<&Value>,
    workspace_archived: bool,
) -> Result<(), StoreError> {
    if workspace_archived {
        return Ok(());
    }
    let mut woken_threads: HashSet<&str> = HashSet::new();
    let mut broadcast_interrupt = false;
    let mut thread_rows: HashMap<&str, Vec<usize>> = HashMap::new();
    for (index, row) in rows.iter().enumerate() {
        let tid = row.thread_id.as_deref().unwrap_or(primary_thread);
        thread_rows.entry(tid).or_default().push(index);
    }

    for row in rows {
        let tid = row.thread_id.as_deref().unwrap_or(primary_thread);
        if row.event_type == "user.interrupt"
            && tid == primary_thread
            && row.data.get("session_thread_id").is_none()
        {
            broadcast_interrupt = true;
            continue;
        }
        if matches!(
            row.event_type.as_str(),
            "user.message"
                | "user.define_outcome"
                | "user.tool_result"
                | "user.custom_tool_result"
                | "user.tool_confirmation"
                | "user.interrupt"
        ) && woken_threads.insert(tid)
        {
            let indices = thread_rows.get(tid).map(Vec::as_slice).unwrap_or(&[]);
            if tid == primary_thread {
                let slice: Vec<SessionEventRow> =
                    indices.iter().map(|&index| rows[index].clone()).collect();
                crate::Store::wake_harness_on_events_tx(
                    tx,
                    workspace_id,
                    session_id,
                    tid,
                    &slice,
                    session_status,
                    stop_reason,
                )
                .await?;
            } else {
                let reason = indices
                    .first()
                    .map_or("user.tool_result", |&index| rows[index].event_type.as_str());
                let only_interrupt = indices
                    .iter()
                    .all(|&index| rows[index].event_type == "user.interrupt");
                if only_interrupt {
                    sqlx::query(
                        "UPDATE harness_runs hr \
                         SET runnable = true, wake_reason = $4, updated_at = now() \
                         FROM session_threads st \
                         WHERE hr.workspace_id = $1 AND hr.session_id = $2 AND hr.thread_id = $3 \
                           AND hr.state NOT IN ('completed', 'cancelled', 'failed') \
                           AND st.workspace_id = hr.workspace_id \
                           AND st.session_id = hr.session_id \
                           AND st.id = hr.thread_id \
                           AND st.archived_at IS NULL \
                           AND (st.status IN ('running', 'rescheduling') \
                                OR (st.status = 'idle' \
                                    AND st.stop_reason->>'type' = 'requires_action'))",
                    )
                    .bind(workspace_id)
                    .bind(session_id)
                    .bind(tid)
                    .bind(reason)
                    .execute(&mut **tx)
                    .await?;
                } else {
                    sqlx::query(
                        "UPDATE harness_runs SET runnable = true, wake_reason = $4, updated_at = now() \
                         WHERE workspace_id = $1 AND session_id = $2 AND thread_id = $3 \
                           AND state NOT IN ('completed', 'cancelled', 'failed')",
                    )
                    .bind(workspace_id)
                    .bind(session_id)
                    .bind(tid)
                    .bind(reason)
                    .execute(&mut **tx)
                    .await?;
                }
            }
        }
    }

    if broadcast_interrupt {
        sqlx::query(
            "UPDATE harness_runs hr SET runnable = true, wake_reason = 'user.interrupt', updated_at = now() \
             FROM session_threads st \
             WHERE hr.workspace_id = $1 AND hr.session_id = $2 \
               AND hr.state NOT IN ('completed', 'cancelled', 'failed') \
               AND st.workspace_id = hr.workspace_id AND st.session_id = hr.session_id \
               AND st.id = hr.thread_id AND st.archived_at IS NULL \
               AND (st.status IN ('running', 'rescheduling') \
                    OR (st.status = 'idle' AND st.stop_reason->>'type' = 'requires_action') \
                    OR (st.parent_thread_id IS NULL AND $3 IN ('running', 'rescheduling')))",
        )
        .bind(workspace_id)
        .bind(session_id)
        .bind(session_status)
        .execute(&mut **tx)
        .await?;
    }

    Ok(())
}
