// SPDX-License-Identifier: Apache-2.0

//! Shared `event_outbox` row-lock ordering.
//!
//! Every transaction that locks more than one `event_outbox` row acquires the
//! row locks in ascending `id` order through [`lock_event_outbox_rows_tx`]:
//! batch marking, session deletion, retention/tombstone deletion, and restore
//! replay. PostgreSQL's `LockRows` node acquires row locks in the order rows
//! leave its child plan, so the explicit `ORDER BY id ASC` makes the total
//! lock order identical across paths; concurrent transactions touching
//! overlapping rows wait in the same direction instead of forming a deadlock
//! cycle.
//!
//! Single-row fences (`mark_event_outbox_processed`, `fail_event_outbox_row`)
//! need no ordering. The `FOR UPDATE SKIP LOCKED` paths
//! (`claim_event_outbox_batch`, `cleanup_processed_event_outbox`) never wait
//! on these locks, so they are not part of the ordering protocol and cannot
//! form a cycle with ordered lockers.

use sqlx::{Postgres, Transaction};

use crate::StoreError;

/// Set of `event_outbox` rows to lock in ascending `id` order.
pub(crate) enum OutboxRowsLock<'a> {
    /// Specific outbox rows by identifier; an empty set locks nothing.
    Ids(&'a [i64]),
    /// All outbox rows of one workspace session.
    Session {
        /// Workspace owning the session.
        workspace_id: &'a str,
        /// Session whose outbox rows are locked.
        session_id: &'a str,
    },
    /// Outbox rows matched by `session` or `session_events` deletion tombstones.
    TombstonedSessionRows {
        /// Workspace whose tombstones select the outbox rows.
        workspace_id: &'a str,
    },
}

/// Locks the selected `event_outbox` rows for update in ascending `id` order.
///
/// Callers perform their transaction's delete or fenced update after this
/// helper returns. Each query uses the primary key or the
/// `(workspace_id, session_id)` index; rows that are already gone are skipped
/// by the subsequent statement, and fenced updates still re-check
/// `claimed_by`, `attempts`, and `processed_at`.
pub(crate) async fn lock_event_outbox_rows_tx(
    tx: &mut Transaction<'_, Postgres>,
    lock: OutboxRowsLock<'_>,
) -> Result<(), StoreError> {
    match lock {
        OutboxRowsLock::Ids(ids) => {
            if ids.is_empty() {
                return Ok(());
            }
            sqlx::query_scalar::<_, i64>(
                "SELECT id FROM event_outbox WHERE id = ANY($1) ORDER BY id ASC FOR UPDATE",
            )
            .bind(ids)
            .fetch_all(&mut **tx)
            .await?;
        }
        OutboxRowsLock::Session {
            workspace_id,
            session_id,
        } => {
            sqlx::query_scalar::<_, i64>(
                "SELECT id FROM event_outbox \
                 WHERE workspace_id = $1 AND session_id = $2 \
                 ORDER BY id ASC FOR UPDATE",
            )
            .bind(workspace_id)
            .bind(session_id)
            .fetch_all(&mut **tx)
            .await?;
        }
        OutboxRowsLock::TombstonedSessionRows { workspace_id } => {
            sqlx::query_scalar::<_, i64>(
                "SELECT o.id FROM event_outbox AS o \
                 WHERE o.workspace_id = $1 \
                   AND EXISTS ( \
                     SELECT 1 FROM deletion_tombstones AS t \
                     WHERE t.workspace_id = o.workspace_id \
                       AND t.resource_type IN ('session', 'session_events') \
                       AND t.resource_id = o.session_id \
                   ) \
                 ORDER BY o.id ASC FOR UPDATE",
            )
            .bind(workspace_id)
            .fetch_all(&mut **tx)
            .await?;
        }
    }
    Ok(())
}
