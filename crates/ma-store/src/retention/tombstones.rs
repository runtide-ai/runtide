// SPDX-License-Identifier: Apache-2.0

//! Deletion tombstone processing and restore replay.

use sqlx::{FromRow, Postgres, Transaction};
use time::OffsetDateTime;

use super::bounded::{
    delete_session_events_batch, delete_session_outbox_batch, replay_delete_events_batch,
    replay_delete_outbox_batch, replay_delete_sentinels_batch, replay_delete_sessions_batch,
    session_deletion_drained,
};
use super::candidates::{workspaces_with_pending_tombstones, workspaces_with_replay_work};
use super::{DEFAULT_RETENTION_BATCH, TombstoneBatchResult, TombstoneReplayResult};
use crate::{Store, StoreError};

const MAX_ERROR_CHARS: usize = 1000;

#[derive(Debug, FromRow)]
struct TombstoneRow {
    id: i64,
    workspace_id: String,
    resource_type: String,
    resource_id: String,
}

/// Result of applying one tombstone inside its scoped transaction.
enum TombstoneApplyOutcome {
    /// The tombstone target is fully removed and the tombstone can complete.
    Completed,
    /// One bounded delete batch made progress; rows remain for a later call.
    Partial,
}

enum TombstoneAttemptResult {
    Completed,
    Partial,
    Failed,
}

fn truncate_error(error: &str) -> String {
    error.chars().take(MAX_ERROR_CHARS).collect()
}

fn tombstone_audit_action(resource_type: &str) -> &'static str {
    match resource_type {
        "session_events" => "session.events.retention_delete",
        "session" => "session.retention_delete",
        _ => "retention.tombstone",
    }
}

impl Store {
    /// Claims and processes up to `batch_limit` deletion tombstones.
    ///
    /// Pending/failed tombstones with `attempts < max_attempts` are claimed.
    /// Exhausted failed tombstones (`attempts >= max_attempts`) are revived
    /// with a fresh attempt budget at the start of each processing pass so a
    /// transient failure can never permanently cancel retention. Session and
    /// event tombstones require the target session to be archived or
    /// terminated so active data is never deleted by retention. Each tombstone
    /// deletes at most one `batch_limit` batch of outbox rows and one batch of
    /// session events per call, oldest first; a tombstone with remaining rows
    /// stays pending (without incrementing `attempts`) and is completed by a
    /// later call once its backlog is drained.
    pub async fn process_deletion_tombstones(
        &self,
        batch_limit: i64,
        max_attempts: i32,
    ) -> Result<TombstoneBatchResult, StoreError> {
        if batch_limit <= 0 {
            return Err(StoreError::Invalid(
                "tombstone batch limit must be greater than zero".to_owned(),
            ));
        }
        if max_attempts <= 0 {
            return Err(StoreError::Invalid(
                "tombstone max attempts must be greater than zero".to_owned(),
            ));
        }
        let workspaces: Vec<String> =
            sqlx::query_scalar("SELECT id FROM workspaces ORDER BY id ASC")
                .fetch_all(&mut *self.acquire_primary_conn().await?)
                .await?;
        let workspaces = workspaces_with_pending_tombstones(self, workspaces).await?;
        let mut result = TombstoneBatchResult::default();
        let mut remaining = batch_limit;
        let mut attempted: Vec<i64> = Vec::new();
        'workspaces: for workspace_id in workspaces {
            if remaining <= 0 {
                break;
            }
            self.revive_exhausted_tombstones(&workspace_id, max_attempts)
                .await?;
            while remaining > 0 {
                let Some(row) = self
                    .claim_tombstone_tx(&workspace_id, max_attempts, &attempted)
                    .await?
                else {
                    continue 'workspaces;
                };
                match self.apply_and_record_tombstone(&row, batch_limit).await? {
                    TombstoneAttemptResult::Completed => result.completed += 1,
                    TombstoneAttemptResult::Failed => result.failed += 1,
                    TombstoneAttemptResult::Partial => {}
                }
                result.claimed += 1;
                attempted.push(row.id);
                remaining -= 1;
            }
        }
        Ok(result)
    }

    async fn revive_exhausted_tombstones(
        &self,
        workspace_id: &str,
        max_attempts: i32,
    ) -> Result<(), StoreError> {
        let mut revive_tx = self.begin_scoped_tx(workspace_id).await?;
        sqlx::query(
            "UPDATE deletion_tombstones \
             SET status = 'pending', requested_at = now(), attempts = 0, last_error = NULL \
             WHERE workspace_id = $1 AND status = 'failed' AND attempts >= $2",
        )
        .bind(workspace_id)
        .bind(max_attempts)
        .execute(&mut *revive_tx)
        .await?;
        revive_tx.commit().await?;
        Ok(())
    }

    async fn claim_tombstone_tx(
        &self,
        workspace_id: &str,
        max_attempts: i32,
        attempted: &[i64],
    ) -> Result<Option<TombstoneRow>, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let row = sqlx::query_as::<_, TombstoneRow>(
            "SELECT id, workspace_id, resource_type, resource_id \
             FROM deletion_tombstones \
             WHERE workspace_id = $1 AND status IN ('pending', 'failed') \
               AND attempts < $2 AND id <> ALL($3) \
             ORDER BY requested_at ASC, id ASC \
             LIMIT 1 \
             FOR UPDATE SKIP LOCKED",
        )
        .bind(workspace_id)
        .bind(max_attempts)
        .bind(attempted)
        .fetch_optional(&mut *tx)
        .await?;
        if row.is_none() {
            tx.rollback().await?;
        }
        Ok(row)
    }

    async fn apply_and_record_tombstone(
        &self,
        row: &TombstoneRow,
        batch_limit: i64,
    ) -> Result<TombstoneAttemptResult, StoreError> {
        let mut tx = self.begin_scoped_tx(&row.workspace_id).await?;
        match Self::apply_tombstone_tx(&mut tx, row, batch_limit).await {
            Ok(TombstoneApplyOutcome::Completed) => {
                self.complete_tombstone_tx(&mut tx, row).await?;
                tx.commit().await?;
                Ok(TombstoneAttemptResult::Completed)
            }
            Ok(TombstoneApplyOutcome::Partial) => {
                tx.commit().await?;
                Ok(TombstoneAttemptResult::Partial)
            }
            Err(error) => {
                tx.rollback().await?;
                self.record_tombstone_failure(row, &error).await?;
                Ok(TombstoneAttemptResult::Failed)
            }
        }
    }

    async fn complete_tombstone_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        row: &TombstoneRow,
    ) -> Result<(), StoreError> {
        sqlx::query(
            "UPDATE deletion_tombstones \
             SET status = 'completed', attempts = attempts + 1, \
                 completed_at = now(), last_error = NULL \
             WHERE id = $1",
        )
        .bind(row.id)
        .execute(&mut **tx)
        .await?;
        self.append_audit(
            tx,
            &row.workspace_id,
            "system:retention",
            tombstone_audit_action(&row.resource_type),
            Some("session"),
            Some(&row.resource_id),
            "success",
            None,
        )
        .await
    }

    async fn record_tombstone_failure(
        &self,
        row: &TombstoneRow,
        error: &StoreError,
    ) -> Result<(), StoreError> {
        let message = truncate_error(&error.to_string());
        tracing::warn!(
            tombstone_id = row.id,
            workspace_id = %row.workspace_id,
            resource_type = %row.resource_type,
            resource_id = %row.resource_id,
            error = %message,
            "deletion tombstone attempt failed"
        );
        let mut fail_tx = self.begin_scoped_tx(&row.workspace_id).await?;
        sqlx::query(
            "UPDATE deletion_tombstones \
             SET status = 'failed', attempts = attempts + 1, last_error = $2 \
             WHERE id = $1 AND status <> 'completed'",
        )
        .bind(row.id)
        .bind(&message)
        .execute(&mut *fail_tx)
        .await?;
        self.append_audit(
            &mut fail_tx,
            &row.workspace_id,
            "system:retention",
            "retention.tombstone_failed",
            Some(&row.resource_type),
            Some(&row.resource_id),
            "failure",
            None,
        )
        .await?;
        fail_tx.commit().await?;
        Ok(())
    }

    async fn apply_tombstone_tx(
        tx: &mut Transaction<'_, Postgres>,
        row: &TombstoneRow,
        batch_limit: i64,
    ) -> Result<TombstoneApplyOutcome, StoreError> {
        match row.resource_type.as_str() {
            "session_events" => {
                Self::ensure_session_retention_eligible_tx(tx, &row.workspace_id, &row.resource_id)
                    .await?;
                delete_session_outbox_batch(tx, &row.workspace_id, &row.resource_id, batch_limit)
                    .await?;
                delete_session_events_batch(tx, &row.workspace_id, &row.resource_id, batch_limit)
                    .await?;
                if session_deletion_drained(tx, &row.workspace_id, &row.resource_id).await? {
                    Ok(TombstoneApplyOutcome::Completed)
                } else {
                    Ok(TombstoneApplyOutcome::Partial)
                }
            }
            "session" => {
                Self::ensure_session_retention_eligible_tx(tx, &row.workspace_id, &row.resource_id)
                    .await?;
                delete_session_outbox_batch(tx, &row.workspace_id, &row.resource_id, batch_limit)
                    .await?;
                delete_session_events_batch(tx, &row.workspace_id, &row.resource_id, batch_limit)
                    .await?;
                if !session_deletion_drained(tx, &row.workspace_id, &row.resource_id).await? {
                    return Ok(TombstoneApplyOutcome::Partial);
                }
                sqlx::query("DELETE FROM sessions WHERE workspace_id = $1 AND id = $2")
                    .bind(&row.workspace_id)
                    .bind(&row.resource_id)
                    .execute(&mut **tx)
                    .await?;
                Ok(TombstoneApplyOutcome::Completed)
            }
            other => Err(StoreError::Invalid(format!(
                "unsupported deletion tombstone resource type {other:?}"
            ))),
        }
    }

    async fn ensure_session_retention_eligible_tx(
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<(), StoreError> {
        let state: Option<(String, Option<OffsetDateTime>)> = sqlx::query_as(
            "SELECT status, archived_at FROM sessions \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut **tx)
        .await?;
        if let Some((status, archived_at)) = state
            && status != "terminated"
            && archived_at.is_none()
        {
            return Err(StoreError::Conflict(
                "session is active; retention deletion refused".to_owned(),
            ));
        }
        Ok(())
    }

    /// Reapplies deletion tombstones to already-restored data.
    ///
    /// Used after restoring a backup snapshot so sessions and events recorded
    /// as deleted are not resurrected. Runs per workspace under explicit RLS
    /// context so it works with privileged or non-bypass restore roles.
    /// Workspaces with no incomplete tombstone and no restored row matched by a
    /// session/event tombstone are skipped without opening a scoped
    /// transaction. Every delete statement runs in bounded oldest-first
    /// batches.
    pub async fn replay_deletion_tombstones(&self) -> Result<TombstoneReplayResult, StoreError> {
        let workspaces: Vec<String> =
            sqlx::query_scalar("SELECT id FROM workspaces ORDER BY id ASC")
                .fetch_all(&mut *self.acquire_primary_conn().await?)
                .await?;
        let workspace_count = u64::try_from(workspaces.len()).unwrap_or(u64::MAX);
        let candidates = workspaces_with_replay_work(self, workspaces).await?;
        let mut result = TombstoneReplayResult {
            workspaces: workspace_count,
            ..TombstoneReplayResult::default()
        };
        for workspace_id in candidates {
            let mut tx = self.begin_scoped_tx(&workspace_id).await?;
            let (sessions_deleted, session_events_deleted, tombstones_completed) =
                replay_workspace_tombstones(&mut tx, &workspace_id).await?;
            tx.commit().await?;
            result.sessions_deleted += sessions_deleted;
            result.session_events_deleted += session_events_deleted;
            result.tombstones_completed += tombstones_completed;
        }
        Ok(result)
    }
}

async fn replay_workspace_tombstones(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
) -> Result<(u64, u64, u64), StoreError> {
    // Drain events of session tombstones first so deleting the session row
    // never cascades an unbounded event backlog; the cascade-deleted events
    // were never counted in the replay result.
    loop {
        let deleted =
            replay_delete_events_batch(tx, workspace_id, "session", DEFAULT_RETENTION_BATCH)
                .await?;
        if deleted == 0 {
            break;
        }
    }
    let mut sessions_deleted = 0;
    loop {
        let deleted =
            replay_delete_sessions_batch(tx, workspace_id, DEFAULT_RETENTION_BATCH).await?;
        if deleted == 0 {
            break;
        }
        sessions_deleted += deleted;
    }
    let mut session_events_deleted = 0;
    loop {
        let deleted =
            replay_delete_events_batch(tx, workspace_id, "session_events", DEFAULT_RETENTION_BATCH)
                .await?;
        if deleted == 0 {
            break;
        }
        session_events_deleted += deleted;
    }
    loop {
        let deleted = replay_delete_outbox_batch(tx, workspace_id, DEFAULT_RETENTION_BATCH).await?;
        if deleted == 0 {
            break;
        }
    }
    loop {
        let deleted =
            replay_delete_sentinels_batch(tx, workspace_id, DEFAULT_RETENTION_BATCH).await?;
        if deleted == 0 {
            break;
        }
    }
    let tombstones_completed = sqlx::query(
        "UPDATE deletion_tombstones \
         SET status = 'completed', completed_at = COALESCE(completed_at, now()), \
             last_error = NULL \
         WHERE workspace_id = $1 \
           AND resource_type IN ('session', 'session_events') \
           AND status <> 'completed'",
    )
    .bind(workspace_id)
    .execute(&mut **tx)
    .await?
    .rows_affected();
    Ok((
        sessions_deleted,
        session_events_deleted,
        tombstones_completed,
    ))
}
