// SPDX-License-Identifier: Apache-2.0

//! Atomic child thread spawn/resume dispatch helpers inside `commit_harness` (ADR 0072).

use std::collections::HashMap;

use ma_domain::multiagent::ThreadAgent;
use serde_json::Value;
use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;

use super::{ChildThreadDispatch, MultiagentQuota};
use crate::StoreError;
use crate::harness::{HarnessCommit, HarnessLease, HarnessToolCallWrite};
use crate::sessions::SessionEventRow;

pub(crate) async fn apply_child_dispatches_tx(
    tx: &mut Transaction<'_, Postgres>,
    lease: &HarnessLease,
    primary_thread: &str,
    commit: &HarnessCommit,
    now: OffsetDateTime,
) -> Result<(), StoreError> {
    let dispatches = &commit.spawns;
    if dispatches.is_empty() {
        return Ok(());
    }
    let workspace_id = lease.workspace_id.as_str();
    let session_id = lease.session_id.as_str();
    if lease.thread_id != primary_thread {
        return Err(StoreError::Invalid(
            "only the primary thread may dispatch subagent child threads".to_owned(),
        ));
    }
    let quota = commit.spawn_quota.ok_or_else(|| {
        StoreError::Invalid("multiagent child dispatches require spawn_quota".to_owned())
    })?;
    validate_dispatch_tool_calls(dispatches, &commit.tool_calls)?;
    let spawn_count = dispatches
        .iter()
        .filter(|item| matches!(item, ChildThreadDispatch::Spawn { .. }))
        .count();
    enforce_dispatch_quota_tx(
        tx,
        workspace_id,
        session_id,
        dispatches.len(),
        spawn_count,
        quota,
    )
    .await?;

    let mut next_spawn_seq: i64 = if spawn_count > 0 {
        sqlx::query_scalar(
            "SELECT COALESCE(MAX(spawn_seq), 0) FROM session_threads \
             WHERE workspace_id = $1 AND session_id = $2",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_one(&mut **tx)
        .await?
    } else {
        0
    };
    let (harness_id, harness_version): (String, i32) = if spawn_count > 0 {
        sqlx::query_as(
            "SELECT harness_id, harness_version FROM sessions \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_one(&mut **tx)
        .await?
    } else {
        (String::new(), 0)
    };

    if spawn_count > 0 {
        let mut spawn_ids: Vec<&str> = Vec::with_capacity(spawn_count);
        let mut spawn_tool_use_ids: Vec<&str> = Vec::with_capacity(spawn_count);
        let mut spawn_seqs: Vec<i64> = Vec::with_capacity(spawn_count);
        let mut agent_snapshots: Vec<&Value> = Vec::with_capacity(spawn_count);
        for dispatch in dispatches {
            if let ChildThreadDispatch::Spawn {
                child_thread_id,
                spawn_tool_use_id,
                agent_snapshot,
                ..
            } = dispatch
            {
                ThreadAgent::from_snapshot(agent_snapshot)
                    .map_err(|error| StoreError::Invalid(error.to_string()))?;
                next_spawn_seq += 1;
                spawn_ids.push(child_thread_id.as_str());
                spawn_tool_use_ids.push(spawn_tool_use_id.as_str());
                spawn_seqs.push(next_spawn_seq);
                agent_snapshots.push(agent_snapshot);
            }
        }
        sqlx::query(
            "INSERT INTO session_threads \
             (id, workspace_id, session_id, parent_thread_id, workflow_run_id, \
              spawn_tool_use_id, spawn_seq, status, agent_snapshot, active_since, \
              active_seconds, harness_id, harness_version) \
             SELECT u.id, $1, $2, $3, NULL, u.spawn_tool_use_id, u.spawn_seq, 'running', \
                    u.agent_snapshot, $4, 0, $5, $6 \
             FROM UNNEST($7::text[], $8::text[], $9::bigint[], $10::jsonb[]) \
               AS u(id, spawn_tool_use_id, spawn_seq, agent_snapshot)",
        )
        .bind(workspace_id)
        .bind(session_id)
        .bind(primary_thread)
        .bind(now)
        .bind(&harness_id)
        .bind(harness_version)
        .bind(&spawn_ids)
        .bind(&spawn_tool_use_ids)
        .bind(&spawn_seqs)
        .bind(&agent_snapshots)
        .execute(&mut **tx)
        .await?;
    }
    for dispatch in dispatches {
        if let ChildThreadDispatch::Resume {
            child_thread_id, ..
        } = dispatch
        {
            resume_child_thread_tx(tx, workspace_id, session_id, child_thread_id, now).await?;
        }
    }
    Ok(())
}

async fn enforce_dispatch_quota_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
    add_active: usize,
    add_total: usize,
    quota: MultiagentQuota,
) -> Result<(), StoreError> {
    let active_delegations: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM harness_tool_calls \
         WHERE workspace_id = $1 AND session_id = $2 \
           AND family = 'subagent' AND state = 'waiting_thread'",
    )
    .bind(workspace_id)
    .bind(session_id)
    .fetch_one(&mut **tx)
    .await?;
    let add_active_i64 = i64::try_from(add_active).unwrap_or(i64::MAX);
    if active_delegations.saturating_add(add_active_i64) > quota.max_concurrent_threads {
        return Err(StoreError::Conflict(
            "multiagent concurrent child thread limit exceeded".to_owned(),
        ));
    }
    if add_total > 0 {
        let total_children: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM session_threads \
             WHERE workspace_id = $1 AND session_id = $2 AND parent_thread_id IS NOT NULL",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_one(&mut **tx)
        .await?;
        let add_total_i64 = i64::try_from(add_total).unwrap_or(i64::MAX);
        if total_children.saturating_add(add_total_i64) > quota.max_threads_per_session {
            return Err(StoreError::Conflict(
                "multiagent per-session child thread limit exceeded".to_owned(),
            ));
        }
    }
    Ok(())
}

async fn resume_child_thread_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
    child_thread_id: &str,
    now: OffsetDateTime,
) -> Result<(), StoreError> {
    let row: Option<(String, Option<Value>, Option<OffsetDateTime>)> = sqlx::query_as(
        "SELECT status, stop_reason, archived_at FROM session_threads \
         WHERE workspace_id = $1 AND session_id = $2 AND id = $3 \
           AND parent_thread_id IS NOT NULL FOR UPDATE",
    )
    .bind(workspace_id)
    .bind(session_id)
    .bind(child_thread_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some((status, stop_reason, archived_at)) = row else {
        return Err(StoreError::Conflict(format!(
            "child thread {child_thread_id:?} does not exist in this session"
        )));
    };
    let blocked_stop_reason = matches!(
        stop_reason
            .as_ref()
            .and_then(|value| value.get("type"))
            .and_then(Value::as_str),
        Some("requires_action" | "budget_reached")
    );
    if archived_at.is_some() || status != "idle" || blocked_stop_reason {
        return Err(StoreError::Conflict(format!(
            "child thread {child_thread_id:?} is not idle and resumable"
        )));
    }
    let has_active_run: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM harness_runs \
         WHERE workspace_id = $1 AND session_id = $2 AND thread_id = $3 \
           AND state NOT IN ('completed', 'cancelled', 'failed'))",
    )
    .bind(workspace_id)
    .bind(session_id)
    .bind(child_thread_id)
    .fetch_one(&mut **tx)
    .await?;
    if has_active_run {
        return Err(StoreError::Conflict(format!(
            "child thread {child_thread_id:?} already has an active run"
        )));
    }
    sqlx::query(
        "UPDATE session_threads \
         SET status = 'running', stop_reason = NULL, active_since = $4, updated_at = now() \
         WHERE workspace_id = $1 AND session_id = $2 AND id = $3",
    )
    .bind(workspace_id)
    .bind(session_id)
    .bind(child_thread_id)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub(crate) async fn insert_child_runs_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
    dispatches: &[ChildThreadDispatch],
    appended_rows: &[SessionEventRow],
) -> Result<(), StoreError> {
    if dispatches.is_empty() {
        return Ok(());
    }
    let seq_by_id: HashMap<&str, i64> = appended_rows
        .iter()
        .map(|row| (row.id.as_str(), row.seq))
        .collect();
    let mut run_ids: Vec<String> = Vec::with_capacity(dispatches.len());
    let mut thread_ids: Vec<&str> = Vec::with_capacity(dispatches.len());
    let mut turn_start_seqs: Vec<i64> = Vec::with_capacity(dispatches.len());
    for dispatch in dispatches {
        let turn_start_seq = *seq_by_id.get(dispatch.input_event_id()).ok_or_else(|| {
            StoreError::Invalid(format!(
                "child dispatch input event {:?} is missing from commit events",
                dispatch.input_event_id()
            ))
        })?;
        run_ids.push(format!("hrun_{}", uuid::Uuid::now_v7().simple()));
        thread_ids.push(dispatch.child_thread_id());
        turn_start_seqs.push(turn_start_seq);
    }
    sqlx::query(
        "INSERT INTO harness_runs \
         (id, workspace_id, session_id, thread_id, turn_start_seq, state, runnable, \
          wake_reason, cursor_seq) \
         SELECT u.id, $1, $2, u.thread_id, u.turn_start_seq, 'queued', true, \
                'agent.thread_message_received', 0 \
         FROM UNNEST($3::text[], $4::text[], $5::bigint[]) \
           AS u(id, thread_id, turn_start_seq)",
    )
    .bind(workspace_id)
    .bind(session_id)
    .bind(&run_ids)
    .bind(&thread_ids)
    .bind(&turn_start_seqs)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

fn validate_dispatch_tool_calls(
    dispatches: &[ChildThreadDispatch],
    tool_calls: &[HarnessToolCallWrite],
) -> Result<(), StoreError> {
    for dispatch in dispatches {
        let matched = tool_calls.iter().any(|call| {
            call.tool_use_id == dispatch.tool_use_id()
                && call.family == "subagent"
                && call.state == "waiting_thread"
                && call.child_thread_id.as_deref() == Some(dispatch.child_thread_id())
        });
        if !matched {
            return Err(StoreError::Invalid(format!(
                "child dispatch {:?} requires a matching waiting_thread subagent tool call for {:?}",
                dispatch.child_thread_id(),
                dispatch.tool_use_id()
            )));
        }
    }
    Ok(())
}
