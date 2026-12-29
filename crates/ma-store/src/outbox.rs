// SPDX-License-Identifier: Apache-2.0

//! Transactional event outbox enqueue, fenced delivery, and cleanup.
//!
//! Canonical session events stay in `session_events`; every new event also
//! writes an `event_outbox` row in the same transaction. Background workers
//! claim bounded batches with `FOR UPDATE SKIP LOCKED` and mark rows processed
//! under a worker fence.

use sqlx::{FromRow, Postgres, Transaction};
use time::OffsetDateTime;

use crate::{Store, StoreError};

/// Default number of outbox rows claimed per batch.
pub const DEFAULT_OUTBOX_BATCH: i64 = 100;
/// Default maximum delivery attempts before a row stops being claimed.
pub const DEFAULT_OUTBOX_MAX_ATTEMPTS: i32 = 5;
/// Default claim lease before another worker may reclaim a row.
pub const DEFAULT_OUTBOX_CLAIM_LEASE_SECONDS: i64 = 60;
/// Default retention for processed outbox rows in hours.
pub const DEFAULT_OUTBOX_RETENTION_HOURS: i64 = 24 * 7;

const MAX_ERROR_BYTES: usize = 1000;

/// Claimed or processed outbox row.
#[derive(Debug, Clone, FromRow, PartialEq, Eq)]
pub struct EventOutboxRow {
    /// Monotonic outbox identifier.
    pub id: i64,
    /// Owning workspace.
    pub workspace_id: String,
    /// Owning session.
    pub session_id: String,
    /// Canonical event identifier.
    pub event_id: String,
    /// Canonical per-session event sequence.
    pub event_seq: i64,
    /// Canonical event type.
    pub event_type: String,
    /// Row creation timestamp.
    pub created_at: OffsetDateTime,
    /// Earliest timestamp at which the row may be claimed.
    pub available_at: OffsetDateTime,
    /// Attempts recorded so far.
    pub attempts: i32,
    /// Worker currently holding the claim.
    pub claimed_by: Option<String>,
    /// Claim timestamp.
    pub claimed_at: Option<OffsetDateTime>,
    /// Processing completion timestamp.
    pub processed_at: Option<OffsetDateTime>,
    /// Last delivery error, if any.
    pub last_error: Option<String>,
}

/// Result of one bounded outbox processing call.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OutboxBatchResult {
    /// Rows claimed (attempts incremented) in this batch.
    pub claimed: u64,
    /// Rows delivered and marked processed.
    pub processed: u64,
    /// Rows whose delivery failed and were re-scheduled.
    pub failed: u64,
}

/// Inserts an outbox row inside the canonical event transaction.
pub(crate) async fn enqueue_event_outbox_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
    event_id: &str,
    event_seq: i64,
    event_type: &str,
) -> Result<(), StoreError> {
    sqlx::query(
        "INSERT INTO event_outbox \
         (workspace_id, session_id, event_id, event_seq, event_type) \
         VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(workspace_id)
    .bind(session_id)
    .bind(event_id)
    .bind(event_seq)
    .bind(event_type)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

fn validate_worker_id(worker_id: &str) -> Result<(), StoreError> {
    if worker_id.trim().is_empty() {
        return Err(StoreError::Invalid(
            "outbox worker id must not be empty".to_owned(),
        ));
    }
    Ok(())
}

fn retry_delay_seconds(attempts: i32) -> i64 {
    let exponent = u32::try_from(attempts.clamp(0, 6)).unwrap_or(0);
    (5i64 << exponent).min(300)
}

fn truncate_error(error: &str) -> String {
    error.chars().take(MAX_ERROR_BYTES).collect()
}

impl Store {
    /// Claims up to `batch_limit` deliverable outbox rows for `worker_id`.
    ///
    /// Rows are selected with `FOR UPDATE SKIP LOCKED`; attempts are
    /// incremented and the claim is persisted before returning. Stale claims
    /// older than `claim_lease_seconds` and expired `available_at` backoffs are
    /// reclaimable until `attempts` reaches `max_attempts`.
    pub async fn claim_event_outbox_batch(
        &self,
        worker_id: &str,
        batch_limit: i64,
        max_attempts: i32,
        claim_lease_seconds: i64,
    ) -> Result<Vec<EventOutboxRow>, StoreError> {
        validate_worker_id(worker_id)?;
        if batch_limit <= 0 {
            return Err(StoreError::Invalid(
                "outbox batch limit must be greater than zero".to_owned(),
            ));
        }
        if max_attempts <= 0 {
            return Err(StoreError::Invalid(
                "outbox max attempts must be greater than zero".to_owned(),
            ));
        }
        if claim_lease_seconds <= 0 {
            return Err(StoreError::Invalid(
                "outbox claim lease must be greater than zero".to_owned(),
            ));
        }
        let rows = sqlx::query_as::<_, EventOutboxRow>(
            "WITH candidates AS ( \
               SELECT id FROM event_outbox \
               WHERE processed_at IS NULL \
                 AND available_at <= now() \
                 AND attempts < $3 \
                 AND ( \
                   claimed_by IS NULL \
                   OR claimed_at IS NULL \
                   OR claimed_at < now() - ($4::double precision * interval '1 second') \
                 ) \
               ORDER BY available_at ASC, id ASC \
               LIMIT $1 \
               FOR UPDATE SKIP LOCKED \
             ) \
             UPDATE event_outbox AS outbox \
             SET claimed_by = $2, claimed_at = now(), attempts = outbox.attempts + 1 \
             FROM candidates \
             WHERE outbox.id = candidates.id \
             RETURNING outbox.id, outbox.workspace_id, outbox.session_id, outbox.event_id, \
                       outbox.event_seq, outbox.event_type, outbox.created_at, \
                       outbox.available_at, outbox.attempts, outbox.claimed_by, \
                       outbox.claimed_at, outbox.processed_at, outbox.last_error",
        )
        .bind(batch_limit)
        .bind(worker_id)
        .bind(max_attempts)
        .bind(claim_lease_seconds)
        .fetch_all(&mut *self.acquire_primary_conn().await?)
        .await?;
        Ok(rows)
    }

    /// Marks one claimed row processed under the claim fence.
    ///
    /// Returns `false` when the claim was lost or the row was already
    /// processed.
    pub async fn mark_event_outbox_processed(
        &self,
        row: &EventOutboxRow,
        worker_id: &str,
    ) -> Result<bool, StoreError> {
        validate_worker_id(worker_id)?;
        let updated: Option<i64> = sqlx::query_scalar(
            "UPDATE event_outbox \
             SET processed_at = now(), claimed_by = NULL, claimed_at = NULL, last_error = NULL \
             WHERE id = $1 AND claimed_by = $2 AND attempts = $3 AND processed_at IS NULL \
             RETURNING id",
        )
        .bind(row.id)
        .bind(worker_id)
        .bind(row.attempts)
        .fetch_optional(&mut *self.acquire_primary_conn().await?)
        .await?;
        Ok(updated.is_some())
    }

    /// Marks a batch of fenced claims processed in one transaction. Returns the
    /// number of rows whose claim still matched.
    ///
    /// Target rows are locked in ascending `id` order before the fenced update
    /// so concurrent session deletion, retention deletion, and batch marking
    /// share one lock order. Rows whose `claimed_by`, `attempts`, or
    /// `processed_at` no longer match are left untouched.
    pub async fn mark_event_outbox_processed_batch(
        &self,
        rows: &[&EventOutboxRow],
        worker_id: &str,
    ) -> Result<u64, StoreError> {
        validate_worker_id(worker_id)?;
        if rows.is_empty() {
            return Ok(0);
        }
        let ids: Vec<i64> = rows.iter().map(|row| row.id).collect();
        let attempts: Vec<i32> = rows.iter().map(|row| row.attempts).collect();
        let mut tx = self.begin_primary_tx().await?;
        crate::outbox_lock::lock_event_outbox_rows_tx(
            &mut tx,
            crate::outbox_lock::OutboxRowsLock::Ids(&ids),
        )
        .await?;
        let updated = sqlx::query(
            "UPDATE event_outbox AS outbox \
             SET processed_at = now(), claimed_by = NULL, claimed_at = NULL, last_error = NULL \
             FROM unnest($1::bigint[], $2::int[]) AS claim(id, attempts) \
             WHERE outbox.id = claim.id \
               AND outbox.claimed_by = $3 \
               AND outbox.attempts = claim.attempts \
               AND outbox.processed_at IS NULL",
        )
        .bind(&ids)
        .bind(&attempts)
        .bind(worker_id)
        .execute(&mut *tx)
        .await?;
        let processed = updated.rows_affected();
        tx.commit().await?;
        Ok(processed)
    }

    async fn record_outbox_failure(
        &self,
        row: &EventOutboxRow,
        worker_id: &str,
        message: &str,
    ) -> u64 {
        let retry_after = retry_delay_seconds(row.attempts);
        match self
            .fail_event_outbox_row(row.id, worker_id, message, retry_after)
            .await
        {
            Ok(_) => {
                tracing::warn!(
                    outbox_id = row.id,
                    error = %message,
                    "event outbox delivery failed"
                );
            }
            Err(record_error) => {
                tracing::warn!(
                    outbox_id = row.id,
                    error = %record_error,
                    "failed to record event outbox failure"
                );
            }
        }
        1
    }

    /// Records a fenced delivery failure and schedules a retry backoff.
    pub async fn fail_event_outbox_row(
        &self,
        id: i64,
        worker_id: &str,
        error: &str,
        retry_after_seconds: i64,
    ) -> Result<bool, StoreError> {
        validate_worker_id(worker_id)?;
        if retry_after_seconds < 0 {
            return Err(StoreError::Invalid(
                "outbox retry delay must not be negative".to_owned(),
            ));
        }
        let message = truncate_error(error);
        let updated: Option<i64> = sqlx::query_scalar(
            "UPDATE event_outbox \
             SET claimed_by = NULL, claimed_at = NULL, last_error = $3, \
                 available_at = now() + ($4::double precision * interval '1 second') \
             WHERE id = $1 AND claimed_by = $2 AND processed_at IS NULL \
             RETURNING id",
        )
        .bind(id)
        .bind(worker_id)
        .bind(&message)
        .bind(retry_after_seconds)
        .fetch_optional(&mut *self.acquire_primary_conn().await?)
        .await?;
        Ok(updated.is_some())
    }

    /// Claims and delivers one bounded batch of outbox rows.
    ///
    /// Each claimed row is delivered independently; delivery failures are
    /// recorded with `last_error` and a backoff without blocking other rows.
    pub async fn process_event_outbox_batch(
        &self,
        worker_id: &str,
        batch_limit: i64,
    ) -> Result<OutboxBatchResult, StoreError> {
        let rows = self
            .claim_event_outbox_batch(
                worker_id,
                batch_limit,
                DEFAULT_OUTBOX_MAX_ATTEMPTS,
                DEFAULT_OUTBOX_CLAIM_LEASE_SECONDS,
            )
            .await?;
        let claimed = u64::try_from(rows.len()).unwrap_or(u64::MAX);
        let mut processed = 0u64;
        let mut failed = 0u64;
        let mark_rows: Vec<&EventOutboxRow> = rows.iter().collect();
        match self
            .mark_event_outbox_processed_batch(&mark_rows, worker_id)
            .await
        {
            Ok(count) => processed += count,
            Err(error) => {
                tracing::warn!(
                    %error,
                    rows = mark_rows.len(),
                    "event outbox batch mark failed; falling back to per-row marks"
                );
                for row in &mark_rows {
                    match self.mark_event_outbox_processed(row, worker_id).await {
                        Ok(true) => processed += 1,
                        Ok(false) => {}
                        Err(row_error) => {
                            let message = row_error.to_string();
                            failed += self.record_outbox_failure(row, worker_id, &message).await;
                        }
                    }
                }
            }
        }
        Ok(OutboxBatchResult {
            claimed,
            processed,
            failed,
        })
    }

    /// Deletes up to `batch_limit` processed rows older than `retention_hours`
    /// and permanently exhausted unprocessed rows whose backoff has also
    /// outlived the retention window and whose final claim is no longer live.
    pub async fn cleanup_processed_event_outbox(
        &self,
        retention_hours: i64,
        batch_limit: i64,
    ) -> Result<u64, StoreError> {
        if retention_hours < 0 {
            return Err(StoreError::Invalid(
                "outbox retention hours must not be negative".to_owned(),
            ));
        }
        if batch_limit <= 0 {
            return Err(StoreError::Invalid(
                "outbox cleanup batch limit must be greater than zero".to_owned(),
            ));
        }
        let result = sqlx::query(
            "WITH expired AS ( \
               SELECT id FROM event_outbox \
               WHERE ( \
                 processed_at IS NOT NULL \
                 AND processed_at < now() - ($1::double precision * interval '1 hour') \
               ) OR ( \
                 processed_at IS NULL \
                 AND attempts >= $3 \
                 AND ( \
                   claimed_by IS NULL \
                   OR claimed_at IS NULL \
                   OR claimed_at < now() - ($4::double precision * interval '1 second') \
                 ) \
                 AND available_at < now() - ($1::double precision * interval '1 hour') \
               ) \
               ORDER BY COALESCE(processed_at, available_at) ASC, id ASC \
               LIMIT $2 \
               FOR UPDATE SKIP LOCKED \
             ) \
             DELETE FROM event_outbox AS target \
             USING expired \
             WHERE target.id = expired.id",
        )
        .bind(retention_hours)
        .bind(batch_limit)
        .bind(DEFAULT_OUTBOX_MAX_ATTEMPTS)
        .bind(DEFAULT_OUTBOX_CLAIM_LEASE_SECONDS)
        .execute(&mut *self.acquire_primary_conn().await?)
        .await?;
        Ok(result.rows_affected())
    }
}

#[cfg(test)]
mod tests;
