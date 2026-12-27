// SPDX-License-Identifier: Apache-2.0

//! Bounded oldest-first deletes used by deletion-tombstone processing and
//! restore replay.
//!
//! Every statement deletes at most `batch_limit` rows. `event_outbox` rows are
//! locked in ascending `id` order (matching the shared outbox lock-ordering
//! protocol) because concurrent delivery paths may hold those row locks; the
//! other tables use `FOR UPDATE SKIP LOCKED` so tombstone work never waits on
//! unrelated row locks.

use sqlx::{Postgres, Transaction};

use crate::StoreError;

/// Deletes up to `batch_limit` oldest `event_outbox` rows for one session and
/// returns the number deleted.
///
/// The `FOR UPDATE` lock is intentionally blocking (not `SKIP LOCKED`): the
/// rows are locked in ascending `id` order so concurrent outbox lockers wait
/// in the same direction and the tombstone only makes progress once the rows
/// are actually removable.
pub(super) async fn delete_session_outbox_batch(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
    batch_limit: i64,
) -> Result<u64, StoreError> {
    let rows = sqlx::query(
        "WITH expired AS ( \
           SELECT id FROM event_outbox \
           WHERE workspace_id = $1 AND session_id = $2 \
           ORDER BY id ASC \
           LIMIT $3 \
           FOR UPDATE \
         ) \
         DELETE FROM event_outbox AS target \
         USING expired \
         WHERE target.workspace_id = $1 AND target.id = expired.id",
    )
    .bind(workspace_id)
    .bind(session_id)
    .bind(batch_limit)
    .execute(&mut **tx)
    .await?
    .rows_affected();
    Ok(rows)
}

/// Deletes up to `batch_limit` oldest `session_events` rows for one session
/// and returns the number deleted.
pub(super) async fn delete_session_events_batch(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
    batch_limit: i64,
) -> Result<u64, StoreError> {
    let rows = sqlx::query(
        "WITH expired AS ( \
           SELECT session_id, seq FROM session_events \
           WHERE workspace_id = $1 AND session_id = $2 \
           ORDER BY seq ASC \
           LIMIT $3 \
           FOR UPDATE SKIP LOCKED \
         ) \
         DELETE FROM session_events AS target \
         USING expired \
         WHERE target.workspace_id = $1 \
           AND target.session_id = expired.session_id \
           AND target.seq = expired.seq",
    )
    .bind(workspace_id)
    .bind(session_id)
    .bind(batch_limit)
    .execute(&mut **tx)
    .await?
    .rows_affected();
    Ok(rows)
}

/// Returns `true` when a session has no remaining events or outbox rows.
pub(super) async fn session_deletion_drained(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
) -> Result<bool, StoreError> {
    let drained: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS ( \
           SELECT 1 FROM session_events \
           WHERE workspace_id = $1 AND session_id = $2 \
         ) AND NOT EXISTS ( \
           SELECT 1 FROM event_outbox \
           WHERE workspace_id = $1 AND session_id = $2 \
         )",
    )
    .bind(workspace_id)
    .bind(session_id)
    .fetch_one(&mut **tx)
    .await?;
    Ok(drained)
}

/// Deletes up to `batch_limit` oldest `session_events` rows matched by
/// tombstones with `resource_type` and returns the number deleted.
pub(super) async fn replay_delete_events_batch(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    resource_type: &str,
    batch_limit: i64,
) -> Result<u64, StoreError> {
    let rows = sqlx::query(
        "WITH expired AS ( \
           SELECT e.session_id, e.seq FROM session_events AS e \
           WHERE e.workspace_id = $1 \
             AND EXISTS ( \
               SELECT 1 FROM deletion_tombstones AS t \
               WHERE t.workspace_id = e.workspace_id \
                 AND t.resource_type = $2 \
                 AND t.resource_id = e.session_id \
             ) \
           ORDER BY e.session_id ASC, e.seq ASC \
           LIMIT $3 \
           FOR UPDATE OF e \
         ) \
         DELETE FROM session_events AS target \
         USING expired \
         WHERE target.workspace_id = $1 \
           AND target.session_id = expired.session_id \
           AND target.seq = expired.seq",
    )
    .bind(workspace_id)
    .bind(resource_type)
    .bind(batch_limit)
    .execute(&mut **tx)
    .await?
    .rows_affected();
    Ok(rows)
}

/// Deletes up to `batch_limit` resurrected sessions matched by session
/// tombstones and returns the number deleted.
pub(super) async fn replay_delete_sessions_batch(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    batch_limit: i64,
) -> Result<u64, StoreError> {
    let rows = sqlx::query(
        "WITH expired AS ( \
           SELECT s.workspace_id, s.id FROM sessions AS s \
           WHERE s.workspace_id = $1 \
             AND EXISTS ( \
               SELECT 1 FROM deletion_tombstones AS t \
               WHERE t.workspace_id = s.workspace_id \
                 AND t.resource_type = 'session' \
                 AND t.resource_id = s.id \
             ) \
           ORDER BY s.id ASC \
           LIMIT $2 \
           FOR UPDATE OF s \
         ) \
         DELETE FROM sessions AS target \
         USING expired \
         WHERE target.workspace_id = $1 AND target.id = expired.id",
    )
    .bind(workspace_id)
    .bind(batch_limit)
    .execute(&mut **tx)
    .await?
    .rows_affected();
    Ok(rows)
}

/// Deletes up to `batch_limit` outbox rows matched by session/event
/// tombstones and returns the number deleted.
///
/// Rows are locked in ascending `id` order without `SKIP LOCKED` so the
/// tombstone replay follows the shared outbox lock-ordering protocol.
pub(super) async fn replay_delete_outbox_batch(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    batch_limit: i64,
) -> Result<u64, StoreError> {
    let rows = sqlx::query(
        "WITH expired AS ( \
           SELECT o.id FROM event_outbox AS o \
           WHERE o.workspace_id = $1 \
             AND EXISTS ( \
               SELECT 1 FROM deletion_tombstones AS t \
               WHERE t.workspace_id = o.workspace_id \
                 AND t.resource_type IN ('session', 'session_events') \
                 AND t.resource_id = o.session_id \
             ) \
           ORDER BY o.id ASC \
           LIMIT $2 \
           FOR UPDATE \
         ) \
         DELETE FROM event_outbox AS target \
         USING expired \
         WHERE target.workspace_id = $1 AND target.id = expired.id",
    )
    .bind(workspace_id)
    .bind(batch_limit)
    .execute(&mut **tx)
    .await?
    .rows_affected();
    Ok(rows)
}

/// Deletes up to `batch_limit` deleted-session sentinel rows matched by
/// session/event tombstones and returns the number deleted.
pub(super) async fn replay_delete_sentinels_batch(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    batch_limit: i64,
) -> Result<u64, StoreError> {
    let rows = sqlx::query(
        "WITH expired AS ( \
           SELECT d.session_id, d.seq FROM session_deleted_events AS d \
           WHERE d.workspace_id = $1 \
             AND EXISTS ( \
               SELECT 1 FROM deletion_tombstones AS t \
               WHERE t.workspace_id = d.workspace_id \
                 AND t.resource_type IN ('session', 'session_events') \
                 AND t.resource_id = d.session_id \
             ) \
           ORDER BY d.session_id ASC, d.seq ASC \
           LIMIT $2 \
           FOR UPDATE OF d \
         ) \
         DELETE FROM session_deleted_events AS target \
         USING expired \
         WHERE target.workspace_id = $1 \
           AND target.session_id = expired.session_id \
           AND target.seq = expired.seq",
    )
    .bind(workspace_id)
    .bind(batch_limit)
    .execute(&mut **tx)
    .await?
    .rows_affected();
    Ok(rows)
}
