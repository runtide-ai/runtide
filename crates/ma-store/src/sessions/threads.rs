// SPDX-License-Identifier: Apache-2.0

//! Session thread queries, ordering, archival, and raw stream helpers (ADR 0045).

use std::collections::HashMap;

use serde_json::{Value, json};
use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;

use super::{
    EVENT_COLUMNS, NewSessionEvent, SessionEventRow, SessionThreadRow, StoreError, THREAD_COLUMNS,
    now_rfc3339,
};
use crate::Store;

/// Builds the opaque position key used for `GET /v1/sessions/{id}/threads` pagination.
#[must_use]
pub fn thread_cursor_key(row: &SessionThreadRow) -> String {
    let rank = if row.parent_thread_id.is_none() { 0 } else { 1 };
    let seq = row.spawn_seq.unwrap_or(0);
    format!("{rank}:{seq}:{}", row.id)
}

fn parse_thread_cursor(raw: &str) -> Result<(i32, i64, &str), StoreError> {
    let mut parts = raw.splitn(3, ':');
    let Some(rank_str) = parts.next() else {
        return Err(StoreError::Invalid("invalid page cursor".to_owned()));
    };
    let Some(seq_str) = parts.next() else {
        return Err(StoreError::Invalid("invalid page cursor".to_owned()));
    };
    let Some(id) = parts.next() else {
        return Err(StoreError::Invalid("invalid page cursor".to_owned()));
    };
    let rank = rank_str
        .parse::<i32>()
        .map_err(|_| StoreError::Invalid("invalid page cursor".to_owned()))?;
    let seq = seq_str
        .parse::<i64>()
        .map_err(|_| StoreError::Invalid("invalid page cursor".to_owned()))?;
    if !matches!(rank, 0 | 1) || seq < 0 || id.is_empty() {
        return Err(StoreError::Invalid("invalid page cursor".to_owned()));
    }
    Ok((rank, seq, id))
}

pub(crate) fn thread_agent_name(snapshot: &Value) -> String {
    snapshot
        .get("name")
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty())
        .unwrap_or("agent")
        .to_owned()
}

pub(crate) fn compute_frozen_thread_stats(
    thread: &SessionThreadRow,
    now: OffsetDateTime,
) -> (f64, Value) {
    let extra_active = thread
        .active_since
        .map(|since| (now - since).as_seconds_f64().max(0.0))
        .unwrap_or(0.0);
    let active_seconds = thread.active_seconds + extra_active;
    let duration_seconds = (now - thread.created_at).as_seconds_f64().max(0.0);
    let startup_seconds = if thread.parent_thread_id.is_some() {
        0.0
    } else {
        thread
            .stats
            .as_ref()
            .and_then(|stats| stats.get("startup_seconds"))
            .and_then(Value::as_f64)
            .unwrap_or(0.0)
    };
    let stats = json!({
        "duration_seconds": duration_seconds,
        "startup_seconds": startup_seconds,
        "active_seconds": active_seconds,
    });
    (active_seconds, stats)
}

fn thread_terminated_event(thread_id: &str, agent_name: &str, timestamp: &str) -> NewSessionEvent {
    let id = format!("sevt_{}", uuid::Uuid::now_v7().simple());
    NewSessionEvent {
        id: id.clone(),
        event_type: "session.thread_status_terminated".to_owned(),
        payload: json!({
            "type": "session.thread_status_terminated",
            "id": id,
            "processed_at": timestamp,
            "session_thread_id": thread_id,
            "agent_name": agent_name,
        }),
        thread_id: Some(thread_id.to_owned()),
        outcome: None,
    }
}

/// Terminates every non-terminated child thread of a session inside an active transaction,
/// emitting one `session.thread_status_terminated` per child and freezing duration/active stats.
///
/// This is the session archive/termination cascade: unlike turn-scoped cancellation it also
/// terminates idle and `requires_action` children, because the session itself is ending.
pub(crate) async fn terminate_child_threads_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
) -> Result<usize, StoreError> {
    let active_children = sqlx::query_as::<_, SessionThreadRow>(&format!(
        "SELECT {THREAD_COLUMNS} FROM session_threads \
         WHERE workspace_id = $1 AND session_id = $2 \
           AND parent_thread_id IS NOT NULL \
           AND status <> 'terminated' \
         ORDER BY spawn_seq ASC, id ASC FOR UPDATE"
    ))
    .bind(workspace_id)
    .bind(session_id)
    .fetch_all(&mut **tx)
    .await?;
    if active_children.is_empty() {
        return Ok(0);
    }
    let primary = Store::primary_thread_id(tx, session_id).await?;
    let mut next_seq: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(seq), 0) FROM session_events WHERE session_id = $1",
    )
    .bind(session_id)
    .fetch_one(&mut **tx)
    .await?;
    let now = OffsetDateTime::now_utc();
    let ts = now_rfc3339();
    let mut events = Vec::with_capacity(active_children.len());
    for child in &active_children {
        let (active_seconds, stats) = compute_frozen_thread_stats(child, now);
        sqlx::query(
            "UPDATE session_threads \
             SET status = 'terminated', stop_reason = NULL, active_since = NULL, active_seconds = $4, \
                 stats = $5, updated_at = now() \
             WHERE workspace_id = $1 AND session_id = $2 AND id = $3",
        )
        .bind(workspace_id)
        .bind(session_id)
        .bind(&child.id)
        .bind(active_seconds)
        .bind(&stats)
        .execute(&mut **tx)
        .await?;
        sqlx::query(
            "UPDATE harness_tool_calls \
             SET state = 'cancelled', updated_at = now() \
             WHERE workspace_id = $1 AND session_id = $2 AND thread_id = $3 \
               AND state IN ('pending_confirmation', 'dispatched', 'waiting_custom_result', 'waiting_thread')",
        )
        .bind(workspace_id)
        .bind(session_id)
        .bind(&child.id)
        .execute(&mut **tx)
        .await?;
        let name = thread_agent_name(&child.agent_snapshot);
        events.push(thread_terminated_event(&child.id, &name, &ts));
    }
    let mut outcomes = Vec::new();
    let (_, count, _) = Store::append_event_rows(
        tx,
        workspace_id,
        session_id,
        &primary,
        &primary,
        &events,
        &HashMap::new(),
        &mut next_seq,
        &mut outcomes,
    )
    .await?;
    Ok(count)
}

async fn cancel_thread_execution_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
    thread_id: &str,
) -> Result<(), StoreError> {
    sqlx::query(
        "UPDATE harness_runs \
         SET state = 'cancelled', runnable = false, wake_reason = NULL, \
             lease_owner = NULL, lease_expires_at = NULL, \
             completed_at = COALESCE(completed_at, now()), updated_at = now() \
         WHERE workspace_id = $1 AND session_id = $2 AND thread_id = $3 \
           AND state NOT IN ('completed', 'cancelled', 'failed')",
    )
    .bind(workspace_id)
    .bind(session_id)
    .bind(thread_id)
    .execute(&mut **tx)
    .await?;
    sqlx::query(
        "UPDATE harness_tool_calls \
         SET state = 'cancelled', updated_at = now() \
         WHERE workspace_id = $1 AND session_id = $2 AND thread_id = $3 \
           AND state IN ('pending_confirmation', 'dispatched', 'waiting_custom_result', 'waiting_thread')",
    )
    .bind(workspace_id)
    .bind(session_id)
    .bind(thread_id)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

impl Store {
    /// Lists threads for a session: primary first, then children in ascending `spawn_seq`, then id.
    pub async fn list_session_threads(
        &self,
        workspace_id: &str,
        session_id: &str,
        after_cursor: Option<&str>,
        limit: i64,
    ) -> Result<Vec<SessionThreadRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let exists: Option<String> =
            sqlx::query_scalar("SELECT id FROM sessions WHERE workspace_id = $1 AND id = $2")
                .bind(workspace_id)
                .bind(session_id)
                .fetch_optional(&mut *conn)
                .await?;
        if exists.is_none() {
            return Err(StoreError::NotFound);
        }
        let parsed = match after_cursor {
            Some(cursor) => Some(parse_thread_cursor(cursor)?),
            None => None,
        };
        let (rank, seq, id) = match parsed {
            Some((rank, seq, id)) => (Some(rank), Some(seq), Some(id)),
            None => (None, None, None),
        };
        sqlx::query_as::<_, SessionThreadRow>(&format!(
            "SELECT {THREAD_COLUMNS} FROM session_threads \
             WHERE workspace_id = $1 AND session_id = $2 \
               AND ($3::int IS NULL OR \
                    (CASE WHEN parent_thread_id IS NULL THEN 0 ELSE 1 END, \
                     COALESCE(spawn_seq, 0), id) > ($3, $4, $5)) \
             ORDER BY (CASE WHEN parent_thread_id IS NULL THEN 0 ELSE 1 END) ASC, \
                      COALESCE(spawn_seq, 0) ASC, \
                      id ASC \
             LIMIT $6"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .bind(rank)
        .bind(seq)
        .bind(id)
        .bind(limit)
        .fetch_all(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Fetches one session thread.
    pub async fn get_session_thread(
        &self,
        workspace_id: &str,
        session_id: &str,
        thread_id: &str,
    ) -> Result<SessionThreadRow, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, SessionThreadRow>(&format!(
            "SELECT {THREAD_COLUMNS} FROM session_threads \
             WHERE workspace_id = $1 AND session_id = $2 AND id = $3"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .bind(thread_id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(StoreError::NotFound)
    }

    /// Fetches the primary thread id of a session.
    pub async fn session_primary_thread_id(
        &self,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<String, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_scalar(
            "SELECT id FROM session_threads \
             WHERE workspace_id = $1 AND session_id = $2 AND parent_thread_id IS NULL \
             ORDER BY created_at ASC, id ASC LIMIT 1",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(StoreError::NotFound)
    }

    /// Returns the raw maximum sequence across all threads in a session (for fan-out pumps).
    pub async fn max_session_event_seq_raw(
        &self,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<i64, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let exists: Option<String> =
            sqlx::query_scalar("SELECT id FROM sessions WHERE workspace_id = $1 AND id = $2")
                .bind(workspace_id)
                .bind(session_id)
                .fetch_optional(&mut *conn)
                .await?;
        if exists.is_none() {
            return Err(StoreError::NotFound);
        }
        sqlx::query_scalar(
            "SELECT COALESCE(MAX(seq), 0) FROM session_events \
             WHERE workspace_id = $1 AND session_id = $2",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_one(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Returns raw unprojected events across all threads with `seq > after_seq` (for fan-out pumps).
    pub async fn list_session_events_after_raw(
        &self,
        workspace_id: &str,
        session_id: &str,
        after_seq: i64,
        limit: i64,
    ) -> Result<Vec<SessionEventRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, SessionEventRow>(&format!(
            "SELECT {EVENT_COLUMNS} FROM session_events \
             WHERE workspace_id = $1 AND session_id = $2 AND seq > $3 \
             ORDER BY seq ASC LIMIT $4"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .bind(after_seq)
        .bind(limit)
        .fetch_all(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Archives a child session thread, cancelling active execution and waking any waiting parent.
    pub async fn archive_session_thread(
        &self,
        workspace_id: &str,
        session_id: &str,
        thread_id: &str,
        actor: &str,
    ) -> Result<SessionThreadRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let session: Option<(Option<OffsetDateTime>, String, Option<Value>)> = sqlx::query_as(
            "SELECT archived_at, status, stop_reason FROM sessions \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut *tx)
        .await?;
        let (session_status, session_stop_reason) = match session {
            None => return Err(StoreError::NotFound),
            Some((Some(_), _, _)) => {
                return Err(StoreError::Conflict("session is archived".to_owned()));
            }
            Some((None, status, stop_reason)) => (status, stop_reason),
        };
        let thread = sqlx::query_as::<_, SessionThreadRow>(&format!(
            "SELECT {THREAD_COLUMNS} FROM session_threads \
             WHERE workspace_id = $1 AND session_id = $2 AND id = $3 FOR UPDATE"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .bind(thread_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        if thread.parent_thread_id.is_none() {
            return Err(StoreError::Conflict(
                "cannot archive primary thread; archive the session instead".to_owned(),
            ));
        }
        if thread.archived_at.is_some() {
            tx.commit().await?;
            return Ok(thread);
        }

        cancel_thread_execution_tx(&mut tx, workspace_id, session_id, thread_id).await?;

        let now = OffsetDateTime::now_utc();
        let (active_seconds, stats) = compute_frozen_thread_stats(&thread, now);
        let row = sqlx::query_as::<_, SessionThreadRow>(&format!(
            "UPDATE session_threads \
             SET status = 'terminated', archived_at = now(), stop_reason = NULL, active_since = NULL, \
                 active_seconds = $4, stats = $5, updated_at = now() \
             WHERE workspace_id = $1 AND session_id = $2 AND id = $3 \
             RETURNING {THREAD_COLUMNS}"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .bind(thread_id)
        .bind(active_seconds)
        .bind(&stats)
        .fetch_one(&mut *tx)
        .await?;

        let primary = Self::primary_thread_id(&mut tx, session_id).await?;
        let mut next_seq: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(seq), 0) FROM session_events WHERE session_id = $1",
        )
        .bind(session_id)
        .fetch_one(&mut *tx)
        .await?;
        let ts = now_rfc3339();
        let agent_name = thread_agent_name(&thread.agent_snapshot);
        let terminated_ev = thread_terminated_event(thread_id, &agent_name, &ts);
        let mut outcomes = Vec::new();
        Self::append_event_rows(
            &mut tx,
            workspace_id,
            session_id,
            &primary,
            thread_id,
            &[terminated_ev],
            &HashMap::new(),
            &mut next_seq,
            &mut outcomes,
        )
        .await?;

        // Wake the parent run if it has an open delegation waiting on this archived child.
        sqlx::query(
            "UPDATE harness_runs hr \
             SET runnable = true, wake_reason = 'child_thread_archived', updated_at = now() \
             WHERE hr.workspace_id = $1 AND hr.session_id = $2 \
               AND hr.state NOT IN ('completed', 'cancelled', 'failed') \
               AND EXISTS ( \
                   SELECT 1 FROM harness_tool_calls c \
                   WHERE c.workspace_id = hr.workspace_id \
                     AND c.session_id = hr.session_id \
                     AND c.run_id = hr.id \
                     AND c.family = 'subagent' \
                     AND c.state = 'waiting_thread' \
                     AND c.child_thread_id = $3 \
               )",
        )
        .bind(workspace_id)
        .bind(session_id)
        .bind(thread_id)
        .execute(&mut *tx)
        .await?;

        let (agg_status, agg_stop, _) = crate::harness::recompute_session_aggregate_tx(
            &mut tx,
            workspace_id,
            session_id,
            &primary,
            &session_status,
            session_stop_reason.as_ref(),
            None,
            None,
            &mut next_seq,
            &mut outcomes,
        )
        .await?;
        sqlx::query(
            "UPDATE sessions SET status = $3, stop_reason = $4, revision = revision + 1, updated_at = now() \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(session_id)
        .bind(&agg_status)
        .bind(&agg_stop)
        .execute(&mut *tx)
        .await?;
        Self::notify_session(&mut tx, workspace_id, session_id).await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "session_thread.archive",
            Some("session_thread"),
            Some(thread_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }
}
