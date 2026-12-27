// SPDX-License-Identifier: Apache-2.0

//! Session thread queries, ordering, archival, and raw stream helpers (ADR 0045).

use std::collections::HashMap;

use ma_domain::authorization::{AccessScope, ResourceType};
use serde_json::{Value, json};
use sqlx::{PgConnection, Postgres, Transaction};
use time::OffsetDateTime;

use super::{
    NewSessionEvent, SessionThreadRow, StoreError, THREAD_COLUMNS, format_rfc3339,
    load_max_event_seq_unscoped,
};
use crate::Store;

/// Loads the primary thread id for a workspace-scoped session.
pub(super) async fn load_primary_thread_id(
    conn: &mut PgConnection,
    workspace_id: &str,
    session_id: &str,
) -> Result<Option<String>, StoreError> {
    sqlx::query_scalar(
        "SELECT id FROM session_threads \
         WHERE workspace_id = $1 AND session_id = $2 AND parent_thread_id IS NULL \
         ORDER BY created_at ASC, id ASC LIMIT 1",
    )
    .bind(workspace_id)
    .bind(session_id)
    .fetch_optional(conn)
    .await
    .map_err(Into::into)
}

/// Builds the opaque position key used for `GET /v1/sessions/{id}/threads` pagination.
#[must_use]
pub fn thread_cursor_key(row: &SessionThreadRow) -> String {
    let rank = if row.parent_thread_id.is_none() { 0 } else { 1 };
    let seq = row.spawn_seq.unwrap_or(0);
    format!("{rank}:{seq}:{}", row.id)
}

/// Single-query session snapshot used to initialize SSE fan-out subscriptions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionStreamState {
    /// Primary thread id of the session.
    pub primary_thread_id: String,
    /// Whether the session status is `terminated`.
    pub terminated: bool,
    /// Raw maximum event sequence across all threads in the session.
    pub max_seq: i64,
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

pub(super) fn thread_terminated_event(
    thread_id: &str,
    agent_name: &str,
    timestamp: &str,
) -> NewSessionEvent {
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

/// Applies one batched termination update to threads, freezing each thread's
/// duration/active stats from positionally aligned input arrays.
///
/// `thread_ids`, `active_seconds`, and `stats` must have equal lengths; each
/// matching row receives its own frozen values in a single `UNNEST` update.
pub(crate) async fn terminate_thread_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
    thread_ids: &[&str],
    active_seconds: &[f64],
    stats: &[Value],
) -> Result<(), StoreError> {
    if thread_ids.is_empty() {
        return Ok(());
    }
    sqlx::query(
        "UPDATE session_threads AS st \
         SET status = 'terminated', stop_reason = NULL, active_since = NULL, \
             active_seconds = u.active_seconds, stats = u.stats, updated_at = now() \
         FROM UNNEST($3::text[], $4::double precision[], $5::jsonb[]) \
           AS u(id, active_seconds, stats) \
         WHERE st.workspace_id = $1 AND st.session_id = $2 AND st.id = u.id",
    )
    .bind(workspace_id)
    .bind(session_id)
    .bind(thread_ids)
    .bind(active_seconds)
    .bind(stats)
    .execute(&mut **tx)
    .await?;
    Ok(())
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
    now: OffsetDateTime,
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
    let mut next_seq = load_max_event_seq_unscoped(tx, session_id).await?;
    let ts = format_rfc3339(now);
    let thread_ids: Vec<&str> = active_children
        .iter()
        .map(|child| child.id.as_str())
        .collect();
    let mut active_seconds = Vec::with_capacity(active_children.len());
    let mut stats = Vec::with_capacity(active_children.len());
    let mut events = Vec::with_capacity(active_children.len());
    for child in &active_children {
        let (child_active_seconds, child_stats) = compute_frozen_thread_stats(child, now);
        active_seconds.push(child_active_seconds);
        stats.push(child_stats);
        let name = thread_agent_name(&child.agent_snapshot);
        events.push(thread_terminated_event(&child.id, &name, &ts));
    }
    terminate_thread_tx(
        tx,
        workspace_id,
        session_id,
        &thread_ids,
        &active_seconds,
        &stats,
    )
    .await?;
    crate::harness::cancel_thread_tool_calls_tx(tx, workspace_id, session_id, &thread_ids).await?;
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

impl Store {
    /// Lists threads for a session: primary first, then children in ascending `spawn_seq`, then id.
    pub async fn list_session_threads(
        &self,
        workspace_id: &str,
        session_id: &str,
        statuses: &[String],
        after_cursor: Option<&str>,
        limit: i64,
    ) -> Result<Vec<SessionThreadRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        list_session_threads_conn(
            &mut conn,
            &AccessScope::All,
            workspace_id,
            session_id,
            statuses,
            after_cursor,
            limit,
        )
        .await
    }

    /// Fetches one session thread.
    pub async fn get_session_thread(
        &self,
        workspace_id: &str,
        session_id: &str,
        thread_id: &str,
    ) -> Result<SessionThreadRow, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        get_session_thread_conn(
            &mut conn,
            &AccessScope::All,
            workspace_id,
            session_id,
            thread_id,
        )
        .await
    }

    /// Fetches the primary thread id of a session.
    pub async fn session_primary_thread_id(
        &self,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<String, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        load_primary_thread_id(&mut conn, workspace_id, session_id)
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

    /// Fetches the primary thread id, termination flag, and raw maximum event
    /// sequence for one session in a single query (for SSE fan-out setup).
    pub async fn session_stream_state(
        &self,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<SessionStreamState, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let (primary_thread_id, terminated, max_seq) =
            sqlx::query_as::<_, (Option<String>, bool, i64)>(
                "SELECT \
                     (SELECT t.id FROM session_threads t \
                       WHERE t.workspace_id = s.workspace_id AND t.session_id = s.id \
                         AND t.parent_thread_id IS NULL \
                       ORDER BY t.created_at ASC, t.id ASC LIMIT 1), \
                     s.status = 'terminated', \
                     (SELECT COALESCE(MAX(e.seq), 0) FROM session_events e \
                       WHERE e.workspace_id = s.workspace_id AND e.session_id = s.id) \
                 FROM sessions s \
                 WHERE s.workspace_id = $1 AND s.id = $2",
            )
            .bind(workspace_id)
            .bind(session_id)
            .fetch_optional(&mut *conn)
            .await?
            .ok_or(StoreError::NotFound)?;
        let primary_thread_id = primary_thread_id.ok_or(StoreError::NotFound)?;
        Ok(SessionStreamState {
            primary_thread_id,
            terminated,
            max_seq,
        })
    }
}

pub(super) async fn list_session_threads_conn(
    conn: &mut PgConnection,
    scope: &AccessScope,
    workspace_id: &str,
    session_id: &str,
    statuses: &[String],
    after_cursor: Option<&str>,
    limit: i64,
) -> Result<Vec<SessionThreadRow>, StoreError> {
    if !crate::resource_gate::resource_access_exists(
        conn,
        scope,
        workspace_id,
        ResourceType::Session,
        session_id,
    )
    .await?
    {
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
           AND (cardinality($6::text[]) = 0 OR status = ANY($6)) \
           AND ($3::int IS NULL OR \
                (CASE WHEN parent_thread_id IS NULL THEN 0 ELSE 1 END, \
                 COALESCE(spawn_seq, 0), id) > ($3, $4, $5)) \
         ORDER BY (CASE WHEN parent_thread_id IS NULL THEN 0 ELSE 1 END) ASC, \
                  COALESCE(spawn_seq, 0) ASC, \
                  id ASC \
         LIMIT $7"
    ))
    .bind(workspace_id)
    .bind(session_id)
    .bind(rank)
    .bind(seq)
    .bind(id)
    .bind(statuses)
    .bind(limit)
    .fetch_all(conn)
    .await
    .map_err(Into::into)
}

pub(super) async fn get_session_thread_conn(
    conn: &mut PgConnection,
    scope: &AccessScope,
    workspace_id: &str,
    session_id: &str,
    thread_id: &str,
) -> Result<SessionThreadRow, StoreError> {
    if !crate::resource_gate::resource_access_exists(
        conn,
        scope,
        workspace_id,
        ResourceType::Session,
        session_id,
    )
    .await?
    {
        return Err(StoreError::NotFound);
    }
    sqlx::query_as::<_, SessionThreadRow>(&format!(
        "SELECT {THREAD_COLUMNS} FROM session_threads \
         WHERE workspace_id = $1 AND session_id = $2 AND id = $3"
    ))
    .bind(workspace_id)
    .bind(session_id)
    .bind(thread_id)
    .fetch_optional(conn)
    .await?
    .ok_or(StoreError::NotFound)
}
