// SPDX-License-Identifier: Apache-2.0

//! Append the canonical session lifecycle event and outbox row in the caller's transaction.

use ma_domain::SessionStatus;
use serde_json::{Map, Value, json};
use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;

use super::{StoreError, format_rfc3339};
use crate::Store;

pub(crate) async fn append_status_event_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
    status: SessionStatus,
    stop_reason: Option<&Value>,
    now: OffsetDateTime,
) -> Result<(), StoreError> {
    let primary = Store::primary_thread_id(tx, session_id).await?;
    let next_seq: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(seq), 0) + 1 FROM session_events WHERE session_id = $1",
    )
    .bind(session_id)
    .fetch_one(&mut **tx)
    .await?;
    let event_id = format!("sevt_{}", uuid::Uuid::now_v7().simple());
    let event_type = match status {
        SessionStatus::Rescheduling => "session.status_rescheduled",
        SessionStatus::Running => "session.status_running",
        SessionStatus::Idle => "session.status_idle",
        SessionStatus::Terminated => "session.status_terminated",
    };
    let mut payload = Map::new();
    payload.insert("type".to_owned(), Value::String(event_type.to_owned()));
    payload.insert("id".to_owned(), Value::String(event_id.clone()));
    payload.insert(
        "processed_at".to_owned(),
        Value::String(format_rfc3339(now)),
    );
    if status == SessionStatus::Idle {
        payload.insert(
            "stop_reason".to_owned(),
            stop_reason
                .cloned()
                .unwrap_or_else(|| json!({"type": "end_turn"})),
        );
    }
    sqlx::query(
        "INSERT INTO session_events (workspace_id, session_id, seq, id, thread_id, type, data) \
         VALUES ($1, $2, $3, $4, $5, $6, $7)",
    )
    .bind(workspace_id)
    .bind(session_id)
    .bind(next_seq)
    .bind(&event_id)
    .bind(&primary)
    .bind(event_type)
    .bind(Value::Object(payload))
    .execute(&mut **tx)
    .await?;
    crate::outbox::enqueue_event_outbox_tx(
        tx,
        workspace_id,
        session_id,
        &event_id,
        next_seq,
        event_type,
    )
    .await?;
    Store::notify_session(tx, workspace_id, session_id).await?;
    Ok(())
}
