// SPDX-License-Identifier: Apache-2.0

//! Atomic session status transitions and active-interval settlement (ADR 0049).

use ma_domain::SessionStatus;
use serde_json::Value;
use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;

use super::{SESSION_COLUMNS, SessionRow};
use crate::StoreError;

/// Fields written by a session status transition.
pub(crate) struct SessionStatusWrite<'a> {
    /// Next session status.
    pub(crate) status: &'a str,
    /// Next stop reason; `None` clears it for non-idle transitions.
    pub(crate) stop_reason: Option<&'a Value>,
    /// Optional cumulative usage replacement.
    pub(crate) usage: Option<&'a Value>,
    /// Optional outcome-evaluation replacement.
    pub(crate) outcome_evaluations: Option<&'a Value>,
    /// Transition clock shared with thread settlement in the same transaction.
    pub(crate) at: OffsetDateTime,
}

/// Applies one atomic session status transition, settling `active_seconds` when leaving
/// `running` and starting `active_since` when entering it.
pub(crate) async fn transition_session_status_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
    write: &SessionStatusWrite<'_>,
) -> Result<Option<SessionRow>, StoreError> {
    let running = SessionStatus::Running.as_str();
    let sql = format!(
        "UPDATE sessions SET status = $3, stop_reason = $4, \
            usage = COALESCE($5, usage), \
            outcome_evaluations = COALESCE($6, outcome_evaluations), \
            active_seconds = CASE \
                WHEN status = '{running}' AND $3 <> '{running}' \
                THEN GREATEST(active_seconds, 0.0) + COALESCE(GREATEST( \
                    EXTRACT(EPOCH FROM ($7::timestamptz - active_since))::double precision, \
                    0.0), 0.0) \
                ELSE GREATEST(active_seconds, 0.0) END, \
            active_since = CASE \
                WHEN $3 = '{running}' AND status <> '{running}' THEN $7::timestamptz \
                WHEN $3 = '{running}' THEN active_since \
                ELSE NULL END, \
            revision = revision + 1, updated_at = now() \
         WHERE workspace_id = $1 AND id = $2 \
         RETURNING {SESSION_COLUMNS}"
    );
    sqlx::query_as::<_, SessionRow>(&sql)
        .bind(workspace_id)
        .bind(session_id)
        .bind(write.status)
        .bind(write.stop_reason)
        .bind(write.usage)
        .bind(write.outcome_evaluations)
        .bind(write.at)
        .fetch_optional(&mut **tx)
        .await
        .map_err(Into::into)
}

/// Marks a session archived, closing any live `running` interval at the archive timestamp
/// without changing `status`.
pub(crate) async fn archive_session_row_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
    at: OffsetDateTime,
) -> Result<Option<SessionRow>, StoreError> {
    let running = SessionStatus::Running.as_str();
    let sql = format!(
        "UPDATE sessions SET archived_at = COALESCE(archived_at, $3::timestamptz), \
            active_seconds = CASE \
                WHEN status = '{running}' AND active_since IS NOT NULL \
                THEN GREATEST(active_seconds, 0.0) + COALESCE(GREATEST( \
                    EXTRACT(EPOCH FROM (COALESCE(archived_at, $3::timestamptz) - active_since))::double precision, \
                    0.0), 0.0) \
                ELSE GREATEST(active_seconds, 0.0) END, \
            active_since = CASE WHEN status = '{running}' THEN NULL ELSE active_since END, \
            revision = revision + 1, updated_at = now() \
         WHERE workspace_id = $1 AND id = $2 \
         RETURNING {SESSION_COLUMNS}"
    );
    sqlx::query_as::<_, SessionRow>(&sql)
        .bind(workspace_id)
        .bind(session_id)
        .bind(at)
        .fetch_optional(&mut **tx)
        .await
        .map_err(Into::into)
}
