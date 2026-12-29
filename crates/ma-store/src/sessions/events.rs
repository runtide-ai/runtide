// SPDX-License-Identifier: Apache-2.0

//! Session event append, dedupe, pagination, notifications, and fences.

use std::collections::{HashMap, HashSet};

use ma_domain::authorization::{AccessScope, ResourceType};
use serde_json::Value;
use sqlx::{PgConnection, Postgres, QueryBuilder, Row, Transaction};
use time::OffsetDateTime;

use super::projection::{is_primary_visible, project_event_payload};
use super::routing::{resolve_user_events_tx, wake_threads_on_events_tx};
use super::threads::load_primary_thread_id;
use super::{EVENT_COLUMNS, NewSessionEvent, SessionEventRow, StoreError};
use crate::Store;
use crate::pagination::push_created_at_bounds;
use crate::work::SessionFence;

/// Row cap per event INSERT statement; keeps bind parameters well below
/// PostgreSQL's 65 535 extended-protocol parameter limit.
const EVENT_INSERT_CHUNK_ROWS: usize = 500;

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

    fn same_event(left_type: &str, left_data: &Value, right: &NewSessionEvent) -> bool {
        left_type == right.event_type && Self::normalized_payloads_equal(left_data, &right.payload)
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
        let tracks_active_outcome = events.iter().any(|event| {
            event.event_type == "span.model_request_start"
                && event.thread_id.as_deref().unwrap_or(default_thread) == primary_thread
        }) && (super::outcome::has_open_outcome(outcomes)
            || events
                .iter()
                .any(|event| event.event_type == "user.define_outcome"));
        let mut active_outcome = if tracks_active_outcome {
            super::outcome::active_outcome_id_tx(tx, workspace_id, session_id, primary_thread)
                .await?
        } else {
            None
        };
        for event in events {
            if let Some(row) = existing.get(&event.id) {
                if !Self::same_event(&row.event_type, &row.data, event) {
                    return Err(StoreError::Conflict(format!(
                        "event id {} already exists with different type or payload",
                        event.id
                    )));
                }
                continue;
            }
            if let Some(first) = pending_by_id.get(event.id.as_str()) {
                if !Self::same_event(&first.event_type, &first.payload, event) {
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
                    | "user.define_outcome"
            ) {
                new_actionable = true;
            }
            if let Some(outcome) = &event.outcome {
                outcomes.push(outcome.clone());
            }
            let belongs_to_primary = thread_id == primary_thread;
            if tracks_active_outcome && belongs_to_primary {
                super::outcome::advance_active_outcome(&mut active_outcome, event);
            }
            let projection_target = if belongs_to_primary {
                active_outcome.as_deref()
            } else {
                None
            };
            super::outcome::apply_projection(
                outcomes,
                event,
                projection_target,
                belongs_to_primary,
            );
        }
        let mut results: Vec<SessionEventRow> = Vec::with_capacity(pending.len());
        for chunk in pending.chunks(EVENT_INSERT_CHUNK_ROWS) {
            let mut builder = QueryBuilder::<Postgres>::new(
                "WITH inserted AS (INSERT INTO session_events \
                 (workspace_id, session_id, seq, id, thread_id, type, data, primary_visible) ",
            );
            builder.push_values(
                chunk.iter(),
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
            builder.push(format!(
                " RETURNING {EVENT_COLUMNS}), \
                 enqueued AS (INSERT INTO event_outbox \
                 (workspace_id, session_id, event_id, event_seq, event_type) \
                 SELECT workspace_id, session_id, id, seq, event_type FROM inserted ORDER BY seq ASC) \
                 SELECT workspace_id, session_id, seq, id, thread_id, event_type, \
                 data, primary_visible, created_at FROM inserted ORDER BY seq ASC"
            ));
            results.extend(
                builder
                    .build_query_as::<SessionEventRow>()
                    .fetch_all(&mut **tx)
                    .await?,
            );
        }
        if results.len() != pending.len() {
            return Err(StoreError::Database(sqlx::Error::Protocol(
                "session event batch returned an unexpected row count".to_owned(),
            )));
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
        let mut row_indices: HashMap<&str, usize> = HashMap::with_capacity(events.len());
        for event in events {
            if let Some(row) = existing.remove(&event.id) {
                row_indices.insert(event.id.as_str(), ordered.len());
                ordered.push(row);
            } else if new_iter.peek().is_some_and(|row| row.id == event.id) {
                if let Some(row) = new_iter.next() {
                    row_indices.insert(event.id.as_str(), ordered.len());
                    ordered.push(row);
                }
            } else if let Some(&index) = row_indices.get(event.id.as_str()) {
                let row = ordered[index].clone();
                ordered.push(row);
            }
        }
        ordered
    }

    /// Appends a batch of events atomically with the settle-only gate and event-ID dedupe.
    #[allow(clippy::too_many_arguments)]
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
        let rows = self
            .append_events_tx(
                &mut tx,
                workspace_id,
                session_id,
                events,
                expected_revision,
                fence,
                actor,
            )
            .await?;
        tx.commit().await?;
        Ok(rows)
    }

    /// Appends events inside the caller's transaction after authorization.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn append_events_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        session_id: &str,
        events: &[NewSessionEvent],
        expected_revision: Option<i64>,
        fence: Option<&SessionFence>,
        actor: &str,
    ) -> Result<Vec<SessionEventRow>, StoreError> {
        let workspace_archived =
            crate::mutation_guard::lock_workspace_archived_share(tx, workspace_id)
                .await?
                .ok_or(StoreError::NotFound)?;
        self.append_events_locked_tx(
            tx,
            workspace_id,
            session_id,
            events,
            expected_revision,
            fence,
            actor,
            workspace_archived,
        )
        .await
    }

    /// Appends events after the caller already locked the Workspace `FOR SHARE`.
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    pub(crate) async fn append_events_locked_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        session_id: &str,
        events: &[NewSessionEvent],
        expected_revision: Option<i64>,
        fence: Option<&SessionFence>,
        actor: &str,
        workspace_archived: bool,
    ) -> Result<Vec<SessionEventRow>, StoreError> {
        let row = sqlx::query(
            "SELECT environment_id, status, stop_reason, outcome_evaluations, revision, archived_at \
             FROM sessions WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        let environment_id: String = row.try_get("environment_id")?;
        let status: String = row.try_get("status")?;
        let stop_reason: Option<Value> = row.try_get("stop_reason")?;
        let outcome_evaluations: Value = row.try_get("outcome_evaluations")?;
        let revision: i64 = row.try_get("revision")?;
        let archived_at: Option<OffsetDateTime> = row.try_get("archived_at")?;
        crate::work::check_session_fence_tx(tx, workspace_id, fence).await?;
        if archived_at.is_some() {
            return Err(StoreError::Invalid("session is archived".to_owned()));
        }
        if status == ma_domain::SessionStatus::Terminated.as_str() {
            return Err(StoreError::Conflict("session is terminated".to_owned()));
        }
        if let Some(expected) = expected_revision
            && expected != revision
        {
            return Err(StoreError::Conflict("session revision conflict".to_owned()));
        }
        // Post-lock snapshot: primary thread, max sequence, and duplicate probe in one roundtrip
        // (must run as a separate statement after FOR UPDATE so READ COMMITTED takes a fresh snapshot).
        let event_ids: Vec<&str> = events.iter().map(|event| event.id.as_str()).collect();
        let (primary, mut next_seq, has_existing) =
            sqlx::query_as::<_, (Option<String>, i64, bool)>(
                "SELECT \
               (SELECT t.id FROM session_threads t \
                WHERE t.workspace_id = $1 AND t.session_id = $2 AND t.parent_thread_id IS NULL \
                ORDER BY t.created_at ASC, t.id ASC LIMIT 1), \
               COALESCE((SELECT MAX(e.seq) FROM session_events e \
                         WHERE e.workspace_id = $1 AND e.session_id = $2), 0), \
               EXISTS(SELECT 1 FROM session_events e \
                      WHERE e.workspace_id = $1 AND e.session_id = $2 AND e.id = ANY($3))",
            )
            .bind(workspace_id)
            .bind(session_id)
            .bind(&event_ids)
            .fetch_one(&mut **tx)
            .await?;
        let existing_events = if has_existing {
            Self::load_existing_events(tx, workspace_id, session_id, events).await?
        } else {
            HashMap::new()
        };
        if workspace_archived
            && events.iter().any(|event| {
                !existing_events.contains_key(&event.id)
                    && !matches!(
                        event.event_type.as_str(),
                        "user.tool_result" | "user.custom_tool_result"
                    )
            })
        {
            return Err(StoreError::forbidden(
                ma_domain::ErrorCode::WorkspaceArchived,
                "workspace is archived",
            ));
        }
        if status == ma_domain::SessionStatus::Idle.as_str()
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
        let primary = primary.ok_or(StoreError::NotFound)?;
        let mut outcomes: Vec<Value> = match outcome_evaluations {
            Value::Array(items) => items,
            _ => Vec::new(),
        };
        let resolved_events = resolve_user_events_tx(
            tx,
            workspace_id,
            session_id,
            &primary,
            events,
            &existing_events,
            fence,
        )
        .await?;
        let (new_rows, new_count, new_actionable) = Self::append_event_rows(
            tx,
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
                tx,
                workspace_id,
                session_id,
                &primary,
                &new_rows,
                &status,
                stop_reason.as_ref(),
                workspace_archived,
            )
            .await?;
            if new_actionable {
                Self::ensure_session_work_in_tx(tx, workspace_id, session_id, &environment_id)
                    .await?;
            }
            let max_seq = new_rows.last().map(|row| row.seq);
            let notification = crate::notifications::session_notification_payload(
                workspace_id,
                session_id,
                max_seq,
            );
            let request_id = crate::audit::current_request_id();
            sqlx::query(
                "WITH updated AS (UPDATE sessions SET outcome_evaluations = $3, \
                 revision = revision + 1, updated_at = now() \
                 WHERE workspace_id = $1 AND id = $2 RETURNING id), \
                 audited AS (INSERT INTO audit_log (workspace_id, actor, action, resource_type, \
                 resource_id, outcome, request_id, details) \
                 SELECT $1, $5, 'session.events.send', 'session', $2, 'success', $6, NULL FROM updated) \
                 SELECT pg_notify('session_events', $4) FROM updated",
            )
            .bind(workspace_id)
            .bind(session_id)
            .bind(Value::Array(outcomes))
            .bind(&notification)
            .bind(actor)
            .bind(&request_id)
            .execute(&mut **tx)
            .await?;
        }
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
        self.list_session_events_conn(
            &mut conn,
            &AccessScope::All,
            workspace_id,
            session_id,
            thread_id,
            after_seq,
            order,
            types,
            created_gte,
            created_gt,
            created_lte,
            created_lt,
            limit,
        )
        .await
    }

    /// Lists session events on a caller-owned connection after scoped parent access.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn list_session_events_conn(
        &self,
        conn: &mut PgConnection,
        scope: &AccessScope,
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
        let primary_thread = load_primary_thread_id(conn, workspace_id, session_id).await?;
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
            builder.push(if descending {
                " AND seq < "
            } else {
                " AND seq > "
            });
            builder.push_bind(cursor);
        }
        if !types.is_empty() {
            builder.push(" AND type = ANY(");
            builder.push_bind(types.to_vec());
            builder.push(")");
        }
        push_created_at_bounds(
            &mut builder,
            "created_at",
            created_gte,
            created_gt,
            created_lte,
            created_lt,
        );
        builder.push(if descending {
            " ORDER BY seq DESC LIMIT "
        } else {
            " ORDER BY seq ASC LIMIT "
        });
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
}
