// SPDX-License-Identifier: Apache-2.0

//! `session.deleted` sentinel validation and event-read union (ADR 0048).

use serde_json::{Value, json};
use sqlx::{FromRow, PgConnection, Postgres, QueryBuilder};
use time::format_description::FormatItem;
use time::format_description::well_known::Rfc3339;
use time::macros::format_description;
use time::{OffsetDateTime, UtcOffset};

use super::projection::project_event_payload;
use super::{EVENT_COLUMNS, NewSessionEvent, SessionEventRow, StoreError};
use crate::Store;

/// Canonical event type emitted when a session is deleted.
pub const SESSION_DELETED_EVENT_TYPE: &str = "session.deleted";

const EVENT_TIMESTAMP_FORMAT: &[FormatItem<'static>] =
    format_description!("[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond digits:3]Z");

#[derive(Debug, FromRow)]
struct DeletedSessionEventRecord {
    workspace_id: String,
    session_id: String,
    seq: i64,
    id: String,
    processed_at: OffsetDateTime,
}

impl DeletedSessionEventRecord {
    fn into_event_row(self) -> Result<SessionEventRow, StoreError> {
        let processed_at = format_event_timestamp(self.processed_at)?;
        let data = json!({
            "type": SESSION_DELETED_EVENT_TYPE,
            "id": self.id,
            "processed_at": processed_at,
        });
        Ok(SessionEventRow {
            workspace_id: self.workspace_id,
            session_id: self.session_id,
            seq: self.seq,
            id: self.id,
            thread_id: None,
            event_type: SESSION_DELETED_EVENT_TYPE.to_owned(),
            data,
            primary_visible: true,
            created_at: self.processed_at,
        })
    }
}

/// Formats a deletion timestamp with the millisecond RFC 3339 precision used by
/// canonical event payloads.
pub(super) fn format_event_timestamp(timestamp: OffsetDateTime) -> Result<String, StoreError> {
    timestamp
        .to_offset(UtcOffset::UTC)
        .format(EVENT_TIMESTAMP_FORMAT)
        .map_err(|_| {
            StoreError::Database(sqlx::Error::Protocol(
                "failed to format session.deleted timestamp".to_owned(),
            ))
        })
}

/// Validates that a deletion event carries exactly the pinned
/// `BetaManagedAgentsSessionDeletedEvent` envelope (`type`, `id`,
/// `processed_at`) and returns the parsed timestamp for the sentinel row.
pub(super) fn validate_deleted_event(
    event: &NewSessionEvent,
) -> Result<OffsetDateTime, StoreError> {
    if event.event_type != SESSION_DELETED_EVENT_TYPE {
        return Err(StoreError::Invalid(format!(
            "expected {SESSION_DELETED_EVENT_TYPE} event, got {}",
            event.event_type
        )));
    }
    let Some(object) = event.payload.as_object() else {
        return Err(StoreError::Invalid(
            "session.deleted payload must be an object".to_owned(),
        ));
    };
    if object.len() != 3
        || !object.contains_key("type")
        || !object.contains_key("id")
        || !object.contains_key("processed_at")
    {
        return Err(StoreError::Invalid(
            "session.deleted payload must contain only type, id, and processed_at".to_owned(),
        ));
    }
    if object.get("type").and_then(Value::as_str) != Some(SESSION_DELETED_EVENT_TYPE) {
        return Err(StoreError::Invalid(
            "session.deleted payload type must be session.deleted".to_owned(),
        ));
    }
    if object.get("id").and_then(Value::as_str) != Some(event.id.as_str()) {
        return Err(StoreError::Invalid(
            "session.deleted payload id must match the event id".to_owned(),
        ));
    }
    let processed_at = object
        .get("processed_at")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            StoreError::Invalid("session.deleted processed_at must be a string".to_owned())
        })?;
    OffsetDateTime::parse(processed_at, &Rfc3339)
        .map_err(|_| StoreError::Invalid("session.deleted processed_at is not RFC 3339".to_owned()))
}

/// Builds the canonical `session.deleted` event from its identity and timestamp.
pub(super) fn deleted_event(event_id: String, processed_at: String) -> NewSessionEvent {
    let payload = json!({
        "type": SESSION_DELETED_EVENT_TYPE,
        "id": event_id,
        "processed_at": processed_at,
    });
    NewSessionEvent {
        id: event_id,
        event_type: SESSION_DELETED_EVENT_TYPE.to_owned(),
        payload,
        thread_id: None,
        outcome: None,
    }
}

async fn fetch_deleted_after(
    conn: &mut PgConnection,
    workspace_id: &str,
    session_id: &str,
    after_seq: i64,
    limit: i64,
) -> Result<Vec<SessionEventRow>, StoreError> {
    let rows = sqlx::query_as::<_, DeletedSessionEventRecord>(
        "SELECT workspace_id, session_id, seq, id, processed_at \
         FROM session_deleted_events \
         WHERE workspace_id = $1 AND session_id = $2 AND seq > $3 \
         ORDER BY seq ASC LIMIT $4",
    )
    .bind(workspace_id)
    .bind(session_id)
    .bind(after_seq)
    .bind(limit)
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(DeletedSessionEventRecord::into_event_row)
        .collect()
}

fn merge_after_seq(
    mut rows: Vec<SessionEventRow>,
    mut deleted: Vec<SessionEventRow>,
    limit: i64,
) -> Vec<SessionEventRow> {
    rows.append(&mut deleted);
    rows.sort_by_key(|row| row.seq);
    let limit = usize::try_from(limit.max(0)).unwrap_or(usize::MAX);
    if rows.len() > limit {
        rows.truncate(limit);
    }
    rows
}

impl Store {
    /// Returns raw unprojected events across all threads and the deletion
    /// sentinel with `seq > after_seq` (for fan-out pumps).
    pub async fn list_session_events_after_raw(
        &self,
        workspace_id: &str,
        session_id: &str,
        after_seq: i64,
        limit: i64,
    ) -> Result<Vec<SessionEventRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let rows = sqlx::query_as::<_, SessionEventRow>(&format!(
            "SELECT {EVENT_COLUMNS} FROM session_events \
             WHERE workspace_id = $1 AND session_id = $2 AND seq > $3 \
             ORDER BY seq ASC LIMIT $4"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .bind(after_seq)
        .bind(limit)
        .fetch_all(&mut *conn)
        .await?;
        let deleted =
            fetch_deleted_after(&mut conn, workspace_id, session_id, after_seq, limit).await?;
        Ok(merge_after_seq(rows, deleted, limit))
    }

    /// Returns events and the deletion sentinel with `seq > after_seq` in
    /// ascending order, projected for the requested session or thread view.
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
        let rows = builder
            .build_query_as::<SessionEventRow>()
            .fetch_all(&mut *conn)
            .await?;
        let deleted =
            fetch_deleted_after(&mut conn, workspace_id, session_id, after_seq, limit).await?;
        let mut rows = merge_after_seq(rows, deleted, limit);
        for row in &mut rows {
            row.data = project_event_payload(row, primary_view, primary.as_deref());
        }
        Ok(rows)
    }
}
