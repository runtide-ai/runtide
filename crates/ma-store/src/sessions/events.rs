// SPDX-License-Identifier: Apache-2.0

//! Session event append, dedupe, pagination, notifications, and fences.

use std::collections::{HashMap, HashSet};

use serde_json::Value;
use sqlx::{Postgres, QueryBuilder, Row, Transaction};
use time::OffsetDateTime;

use super::projection::{is_primary_visible, project_event_payload};
use super::routing::{resolve_user_events_tx, wake_threads_on_events_tx};
use super::{EVENT_COLUMNS, NewSessionEvent, SessionEventRow, StoreError};
use crate::Store;
use crate::work::SessionFence;

impl Store {
    pub(crate) async fn load_existing_events(
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        session_id: &str,
        events: &[NewSessionEvent],
    ) -> Result<HashMap<String, SessionEventRow>, StoreError> {
        let event_ids: Vec<&str> = events.iter().map(|event| event.id.as_str()).collect();
        if event_ids.is_empty() {
            return Ok(HashMap::new());
        }
        let rows = sqlx::query_as::<_, SessionEventRow>(&format!(
            "SELECT {EVENT_COLUMNS} FROM session_events \
             WHERE workspace_id = $1 AND session_id = $2 AND id = ANY($3)"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .bind(&event_ids)
        .fetch_all(&mut **tx)
        .await?;
        Ok(rows.into_iter().map(|row| (row.id.clone(), row)).collect())
    }

    pub(super) fn normalized_payloads_equal(left: &Value, right: &Value) -> bool {
        match (left.as_object(), right.as_object()) {
            (Some(left), Some(right)) => {
                let is_ignored = |key: &str| matches!(key, "processed_at" | "outcome_id");
                let left_len = left.keys().filter(|key| !is_ignored(key)).count();
                let right_len = right.keys().filter(|key| !is_ignored(key)).count();
                left_len == right_len
                    && left
                        .iter()
                        .filter(|(key, _)| !is_ignored(key))
                        .all(|(key, value)| right.get(key.as_str()) == Some(value))
            }
            _ => left == right,
        }
    }

    fn same_event_payload(existing: &SessionEventRow, event: &NewSessionEvent) -> bool {
        existing.event_type == event.event_type
            && Self::normalized_payloads_equal(&existing.data, &event.payload)
    }

    fn same_new_event_payload(left: &NewSessionEvent, right: &NewSessionEvent) -> bool {
        left.event_type == right.event_type
            && Self::normalized_payloads_equal(&left.payload, &right.payload)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn append_event_rows(
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        session_id: &str,
        primary_thread: &str,
        default_thread: &str,
        events: &[NewSessionEvent],
        existing: &HashMap<String, SessionEventRow>,
        next_seq: &mut i64,
        outcomes: &mut Vec<Value>,
    ) -> Result<(Vec<SessionEventRow>, usize, bool), StoreError> {
        let mut new_count = 0usize;
        let mut new_actionable = false;
        let requested_threads: Vec<&str> = events
            .iter()
            .filter_map(|event| event.thread_id.as_deref())
            .filter(|thread_id| *thread_id != primary_thread && *thread_id != default_thread)
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        let existing_threads: HashSet<String> = if requested_threads.is_empty() {
            HashSet::new()
        } else {
            sqlx::query_scalar::<_, String>(
                "SELECT id FROM session_threads \
                 WHERE workspace_id = $1 AND session_id = $2 AND id = ANY($3)",
            )
            .bind(workspace_id)
            .bind(session_id)
            .bind(&requested_threads)
            .fetch_all(&mut **tx)
            .await?
            .into_iter()
            .collect()
        };
        let mut pending: Vec<(i64, &NewSessionEvent, &str, bool)> =
            Vec::with_capacity(events.len());
        let mut pending_by_id: HashMap<&str, &NewSessionEvent> =
            HashMap::with_capacity(events.len());
        for event in events {
            if let Some(row) = existing.get(&event.id) {
                if !Self::same_event_payload(row, event) {
                    return Err(StoreError::Conflict(format!(
                        "event id {} already exists with different type or payload",
                        event.id
                    )));
                }
                continue;
            }
            if let Some(first) = pending_by_id.get(event.id.as_str()) {
                if !Self::same_new_event_payload(first, event) {
                    return Err(StoreError::Conflict(format!(
                        "event id {} already exists with different type or payload",
                        event.id
                    )));
                }
                continue;
            }
            if let Some(thread_id) = event.thread_id.as_deref()
                && thread_id != primary_thread
                && thread_id != default_thread
                && !existing_threads.contains(thread_id)
            {
                return Err(StoreError::Invalid(format!(
                    "session thread {thread_id} was not found"
                )));
            }
            *next_seq += 1;
            let thread_id = event.thread_id.as_deref().unwrap_or(default_thread);
            let primary_visible = is_primary_visible(
                thread_id == primary_thread,
                &event.event_type,
                &event.payload,
            );
            pending.push((*next_seq, event, thread_id, primary_visible));
            pending_by_id.insert(event.id.as_str(), event);
            new_count += 1;
            if matches!(
                event.event_type.as_str(),
                "user.message"
                    | "user.tool_result"
                    | "user.custom_tool_result"
                    | "user.tool_confirmation"
            ) {
                new_actionable = true;
            }
            if let Some(outcome) = &event.outcome {
                outcomes.push(outcome.clone());
            }
        }
        let mut results: Vec<SessionEventRow> = Vec::new();
        if !pending.is_empty() {
            let mut builder = QueryBuilder::<Postgres>::new(
                "INSERT INTO session_events \
                 (workspace_id, session_id, seq, id, thread_id, type, data, primary_visible) ",
            );
            builder.push_values(
                pending.iter(),
                |mut row, (seq, event, thread_id, primary_visible)| {
                    row.push_bind(workspace_id)
                        .push_bind(session_id)
                        .push_bind(*seq)
                        .push_bind(&event.id)
                        .push_bind(*thread_id)
                        .push_bind(&event.event_type)
                        .push_bind(&event.payload)
                        .push_bind(*primary_visible);
                },
            );
            builder.push(format!(" RETURNING {EVENT_COLUMNS}"));
            results = builder
                .build_query_as::<SessionEventRow>()
                .fetch_all(&mut **tx)
                .await?;
            if results.len() != pending.len() {
                return Err(StoreError::Database(sqlx::Error::Protocol(
                    "session event batch returned an unexpected row count".to_owned(),
                )));
            }
            // Sequences are assigned consecutively in pending order, so sorting
            // restores request order without a lookup map.
            results.sort_by_key(|row| row.seq);
            crate::outbox::enqueue_event_outbox_batch_tx(tx, workspace_id, session_id, &results)
                .await?;
        }
        Ok((results, new_count, new_actionable))
    }

    /// Rebuilds response rows in request order, preserving duplicate and
    /// idempotent replay semantics from existing and newly inserted rows.
    pub(crate) fn ordered_event_rows(
        events: &[NewSessionEvent],
        existing: &HashMap<String, SessionEventRow>,
        new_rows: &[SessionEventRow],
    ) -> Vec<SessionEventRow> {
        let new_by_id: HashMap<&str, &SessionEventRow> =
            new_rows.iter().map(|row| (row.id.as_str(), row)).collect();
        let mut ordered = Vec::with_capacity(events.len());
        for event in events {
            if let Some(row) = existing.get(&event.id) {
                ordered.push(row.clone());
            } else if let Some(row) = new_by_id.get(event.id.as_str()) {
                ordered.push((*row).clone());
            }
        }
        ordered
    }

    /// Rebuilds response rows by moving stored rows instead of cloning their
    /// payloads; only repeated event IDs within the request clone a row.
    pub(super) fn ordered_event_rows_owned(
        events: &[NewSessionEvent],
        mut existing: HashMap<String, SessionEventRow>,
        new_rows: Vec<SessionEventRow>,
    ) -> Vec<SessionEventRow> {
        let mut new_iter = new_rows.into_iter().peekable();
        let mut ordered = Vec::with_capacity(events.len());
        for event in events {
            if let Some(row) = existing.remove(&event.id) {
                ordered.push(row);
            } else if new_iter.peek().is_some_and(|row| row.id == event.id) {
                if let Some(row) = new_iter.next() {
                    ordered.push(row);
                }
            } else if let Some(index) = ordered.iter().position(|row| row.id == event.id) {
                let row = ordered[index].clone();
                ordered.push(row);
            }
        }
        ordered
    }

    fn session_notification_payload(workspace_id: &str, session_id: &str) -> String {
        serde_json::json!({
            "workspace_id": workspace_id,
            "session_id": session_id,
        })
        .to_string()
    }

    pub(crate) async fn notify_session(
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<(), StoreError> {
        let payload = Self::session_notification_payload(workspace_id, session_id);
        sqlx::query("SELECT pg_notify('session_events', $1)")
            .bind(payload)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    /// Appends a batch of events atomically with the settle-only gate and event-ID dedupe.
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    pub async fn append_events(
        &self,
        workspace_id: &str,
        session_id: &str,
        events: &[NewSessionEvent],
        expected_revision: Option<i64>,
        fence: Option<&SessionFence>,
        actor: &str,
    ) -> Result<Vec<SessionEventRow>, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        // Locked projection: only the columns append_events reads are fetched,
        // keeping agent_snapshot and other large fields off the wire.
        let row = sqlx::query(
            "SELECT environment_id, status, stop_reason, outcome_evaluations, revision, archived_at \
             FROM sessions WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        let environment_id: String = row.try_get("environment_id")?;
        let status: String = row.try_get("status")?;
        let stop_reason: Option<Value> = row.try_get("stop_reason")?;
        let outcome_evaluations: Value = row.try_get("outcome_evaluations")?;
        let revision: i64 = row.try_get("revision")?;
        let archived_at: Option<OffsetDateTime> = row.try_get("archived_at")?;
        crate::work::check_session_fence_tx(&mut tx, workspace_id, fence).await?;
        if archived_at.is_some() {
            return Err(StoreError::Invalid("session is archived".to_owned()));
        }
        if status == "terminated" {
            return Err(StoreError::Conflict("session is terminated".to_owned()));
        }
        if let Some(expected) = expected_revision
            && expected != revision
        {
            return Err(StoreError::Conflict("session revision conflict".to_owned()));
        }
        let existing_events =
            Self::load_existing_events(&mut tx, workspace_id, session_id, events).await?;
        if status == "idle"
            && let Some(stop) = &stop_reason
        {
            let kind = stop.get("type").and_then(Value::as_str).unwrap_or("");
            if matches!(kind, "requires_action" | "budget_reached") {
                let is_settle = |event_type: &str| {
                    matches!(
                        event_type,
                        "user.tool_confirmation"
                            | "user.tool_result"
                            | "user.custom_tool_result"
                            | "user.interrupt"
                    )
                };
                if let Some(rejected) = events.iter().find(|event| {
                    !existing_events.contains_key(&event.id) && !is_settle(&event.event_type)
                }) {
                    return Err(StoreError::Invalid(format!(
                        "session is waiting for user input ({kind}); {} is rejected until settled",
                        rejected.event_type
                    )));
                }
            }
        }
        let (primary, mut next_seq) = sqlx::query_as::<_, (Option<String>, i64)>(
            "SELECT \
               (SELECT id FROM session_threads \
                WHERE session_id = $1 AND parent_thread_id IS NULL \
                ORDER BY created_at ASC, id ASC LIMIT 1), \
               COALESCE((SELECT MAX(seq) FROM session_events WHERE session_id = $1), 0)",
        )
        .bind(session_id)
        .fetch_one(&mut *tx)
        .await?;
        let primary = primary.ok_or(StoreError::NotFound)?;
        let mut outcomes: Vec<Value> = match outcome_evaluations {
            Value::Array(items) => items,
            _ => Vec::new(),
        };
        let resolved_events = resolve_user_events_tx(
            &mut tx,
            workspace_id,
            session_id,
            &primary,
            events,
            &existing_events,
            fence,
        )
        .await?;
        let (new_rows, new_count, new_actionable) = Self::append_event_rows(
            &mut tx,
            workspace_id,
            session_id,
            &primary,
            &primary,
            &resolved_events,
            &existing_events,
            &mut next_seq,
            &mut outcomes,
        )
        .await?;
        if new_count > 0 {
            wake_threads_on_events_tx(
                &mut tx,
                workspace_id,
                session_id,
                &primary,
                &new_rows,
                &status,
                stop_reason.as_ref(),
            )
            .await?;
            if new_actionable {
                Self::ensure_session_work_in_tx(&mut tx, workspace_id, session_id, &environment_id)
                    .await?;
            }
            let notification = Self::session_notification_payload(workspace_id, session_id);
            sqlx::query(
                "WITH updated AS ( \
                   UPDATE sessions SET outcome_evaluations = $3, \
                     revision = revision + 1, updated_at = now() \
                   WHERE workspace_id = $1 AND id = $2 \
                   RETURNING id \
                 ) \
                 SELECT pg_notify('session_events', $4) FROM updated",
            )
            .bind(workspace_id)
            .bind(session_id)
            .bind(Value::Array(outcomes))
            .bind(&notification)
            .execute(&mut *tx)
            .await?;
            self.append_audit(
                &mut tx,
                workspace_id,
                actor,
                "session.events.send",
                Some("session"),
                Some(session_id),
                "success",
                None,
            )
            .await?;
        }
        tx.commit().await?;
        Ok(Self::ordered_event_rows_owned(
            events,
            existing_events,
            new_rows,
        ))
    }

    /// Lists session events with cursor pagination and optional filters.
    #[allow(clippy::too_many_arguments)]
    pub async fn list_session_events(
        &self,
        workspace_id: &str,
        session_id: &str,
        thread_id: Option<&str>,
        after_seq: Option<i64>,
        order: &str,
        types: &[String],
        created_gte: Option<OffsetDateTime>,
        created_gt: Option<OffsetDateTime>,
        created_lte: Option<OffsetDateTime>,
        created_lt: Option<OffsetDateTime>,
        limit: i64,
    ) -> Result<Vec<SessionEventRow>, StoreError> {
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
        if let Some(thread_id) = thread_id {
            let thread_exists: Option<String> = sqlx::query_scalar(
                "SELECT id FROM session_threads WHERE workspace_id = $1 AND session_id = $2 AND id = $3",
            )
            .bind(workspace_id)
            .bind(session_id)
            .bind(thread_id)
            .fetch_optional(&mut *conn)
            .await?;
            if thread_exists.is_none() {
                return Err(StoreError::NotFound);
            }
        }
        let primary_thread: Option<String> = sqlx::query_scalar(
            "SELECT id FROM session_threads \
             WHERE workspace_id = $1 AND session_id = $2 AND parent_thread_id IS NULL \
             ORDER BY created_at ASC, id ASC LIMIT 1",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut *conn)
        .await?;
        let primary_view = match (thread_id, primary_thread.as_deref()) {
            (None, _) => true,
            (Some(tid), Some(primary)) => tid == primary,
            (Some(_), None) => false,
        };
        let descending = order == "desc";
        let mut builder = QueryBuilder::<Postgres>::new(format!(
            "SELECT {EVENT_COLUMNS} FROM session_events WHERE workspace_id = "
        ));
        builder.push_bind(workspace_id);
        builder.push(" AND session_id = ");
        builder.push_bind(session_id);
        if primary_view {
            builder.push(" AND primary_visible = true");
        } else if let Some(thread_id) = thread_id {
            builder.push(" AND thread_id = ");
            builder.push_bind(thread_id);
        }
        if let Some(cursor) = after_seq {
            if descending {
                builder.push(" AND seq < ");
            } else {
                builder.push(" AND seq > ");
            }
            builder.push_bind(cursor);
        }
        if !types.is_empty() {
            builder.push(" AND type = ANY(");
            builder.push_bind(types.to_vec());
            builder.push(")");
        }
        if let Some(value) = created_gte {
            builder.push(" AND created_at >= ");
            builder.push_bind(value);
        }
        if let Some(value) = created_gt {
            builder.push(" AND created_at > ");
            builder.push_bind(value);
        }
        if let Some(value) = created_lte {
            builder.push(" AND created_at <= ");
            builder.push_bind(value);
        }
        if let Some(value) = created_lt {
            builder.push(" AND created_at < ");
            builder.push_bind(value);
        }
        if descending {
            builder.push(" ORDER BY seq DESC");
        } else {
            builder.push(" ORDER BY seq ASC");
        }
        builder.push(" LIMIT ");
        builder.push_bind(limit);
        let mut rows = builder
            .build_query_as::<SessionEventRow>()
            .fetch_all(&mut *conn)
            .await?;
        for row in &mut rows {
            row.data = project_event_payload(row, primary_view, primary_thread.as_deref());
        }
        Ok(rows)
    }

    /// Returns the current maximum sequence for a session or thread.
    pub async fn max_session_event_seq(
        &self,
        workspace_id: &str,
        session_id: &str,
        thread_id: Option<&str>,
    ) -> Result<i64, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let primary: Option<String> = sqlx::query_scalar(
            "SELECT (SELECT id FROM session_threads \
                     WHERE workspace_id = $1 AND session_id = $2 AND parent_thread_id IS NULL \
                     ORDER BY created_at ASC, id ASC LIMIT 1) \
             FROM sessions WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(StoreError::NotFound)?;
        let primary_view = match (thread_id, primary.as_deref()) {
            (None, _) => true,
            (Some(tid), Some(primary_id)) => tid == primary_id,
            (Some(_), None) => false,
        };
        if let Some(tid) = thread_id {
            let exists: Option<String> = sqlx::query_scalar(
                "SELECT id FROM session_threads \
                 WHERE workspace_id = $1 AND session_id = $2 AND id = $3",
            )
            .bind(workspace_id)
            .bind(session_id)
            .bind(tid)
            .fetch_optional(&mut *conn)
            .await?;
            if exists.is_none() {
                return Err(StoreError::NotFound);
            }
        }
        let seq: i64 = if primary_view {
            sqlx::query_scalar(
                "SELECT COALESCE(MAX(seq), 0) FROM session_events \
                 WHERE workspace_id = $1 AND session_id = $2 AND primary_visible = true",
            )
            .bind(workspace_id)
            .bind(session_id)
            .fetch_one(&mut *conn)
            .await?
        } else {
            sqlx::query_scalar(
                "SELECT COALESCE(MAX(seq), 0) FROM session_events \
                 WHERE workspace_id = $1 AND session_id = $2 AND thread_id = $3",
            )
            .bind(workspace_id)
            .bind(session_id)
            .bind(thread_id)
            .fetch_one(&mut *conn)
            .await?
        };
        Ok(seq)
    }

    /// Returns events with `seq > after_seq` in ascending order, projected for the requested stream.
    pub async fn list_session_events_after(
        &self,
        workspace_id: &str,
        session_id: &str,
        thread_id: Option<&str>,
        after_seq: i64,
        limit: i64,
    ) -> Result<Vec<SessionEventRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let primary: Option<String> = sqlx::query_scalar(
            "SELECT id FROM session_threads \
             WHERE workspace_id = $1 AND session_id = $2 AND parent_thread_id IS NULL \
             ORDER BY created_at ASC, id ASC LIMIT 1",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut *conn)
        .await?;
        let primary_view = match (thread_id, primary.as_deref()) {
            (None, _) => true,
            (Some(tid), Some(primary_id)) => tid == primary_id,
            (Some(_), None) => false,
        };
        let mut builder = QueryBuilder::<Postgres>::new(format!(
            "SELECT {EVENT_COLUMNS} FROM session_events WHERE workspace_id = "
        ));
        builder.push_bind(workspace_id);
        builder.push(" AND session_id = ");
        builder.push_bind(session_id);
        builder.push(" AND seq > ");
        builder.push_bind(after_seq);
        if primary_view {
            builder.push(" AND primary_visible = true");
        } else if let Some(tid) = thread_id {
            builder.push(" AND thread_id = ");
            builder.push_bind(tid);
        }
        builder.push(" ORDER BY seq ASC LIMIT ");
        builder.push_bind(limit);
        let mut rows = builder
            .build_query_as::<SessionEventRow>()
            .fetch_all(&mut *conn)
            .await?;
        for row in &mut rows {
            row.data = project_event_payload(row, primary_view, primary.as_deref());
        }
        Ok(rows)
    }
}
