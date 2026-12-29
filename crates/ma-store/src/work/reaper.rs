// SPDX-License-Identifier: Apache-2.0

//! Background reaper for expired `stopping` work items.

use time::{Duration, OffsetDateTime};

use super::types::STOPPING_GRACE_SECONDS;
use crate::{Store, StoreError};

/// Default maximum expired `stopping` rows finalized per workspace per reaper tick.
pub const DEFAULT_EXPIRED_STOPPING_BATCH: i64 = 100;

/// Discovers workspaces with at least one expired `stopping` work row on an
/// active (non-archived) environment.
pub(super) const DISCOVERY_SQL: &str = "SELECT DISTINCT w.workspace_id \
    FROM environment_work w \
    JOIN environments e \
      ON e.workspace_id = w.workspace_id \
     AND e.id = w.environment_id \
    WHERE w.state = 'stopping' AND w.stop_requested_at IS NOT NULL \
      AND w.stop_requested_at <= $1 \
      AND e.archived_at IS NULL \
    ORDER BY w.workspace_id";

/// Finalizes one bounded batch of expired `stopping` work rows for a workspace,
/// using a sargable `stop_requested_at <= $2` predicate against
/// `environment_work_stopping_grace_idx`.
pub(super) const UPDATE_SQL: &str = "WITH candidates AS ( \
        SELECT w.id FROM environment_work w \
        JOIN environments e \
          ON e.workspace_id = w.workspace_id \
         AND e.id = w.environment_id \
        WHERE w.workspace_id = $1 AND w.state = 'stopping' \
          AND w.stop_requested_at IS NOT NULL \
          AND w.stop_requested_at <= $2 \
          AND e.archived_at IS NULL \
        ORDER BY w.stop_requested_at ASC, w.id ASC \
        LIMIT $3 \
        FOR UPDATE OF w SKIP LOCKED \
    ), stopped AS ( \
        UPDATE environment_work w \
        SET state = 'stopped', stopped_at = COALESCE(w.stopped_at, $4), \
            claim_worker_id = NULL, claimed_at = NULL, \
            revision = w.revision + 1, updated_at = $4 \
        FROM candidates c \
        WHERE w.workspace_id = $1 AND w.id = c.id \
        RETURNING w.data_type, w.data_id \
    ) \
    SELECT data_type, data_id FROM stopped";

pub(super) fn reaper_cutoff(now: OffsetDateTime) -> OffsetDateTime {
    now - Duration::seconds(STOPPING_GRACE_SECONDS)
}

impl Store {
    /// Finalizes expired `stopping` work across workspaces and wakes affected
    /// session harness runs after commit.
    ///
    /// Candidate workspace ids are discovered on the maintenance pool; each
    /// update runs in a workspace-scoped transaction so the mutation stays
    /// behind the workspace RLS policy (or the privileged background role in
    /// production). Archived environments are skipped. Returns the number of
    /// finalized work rows.
    pub async fn reap_expired_stopping_work(&self, batch_limit: i64) -> Result<u64, StoreError> {
        if batch_limit <= 0 {
            return Err(StoreError::Invalid(
                "reaper batch limit must be greater than zero".to_owned(),
            ));
        }
        let now = OffsetDateTime::now_utc();
        let cutoff = reaper_cutoff(now);
        let workspace_ids: Vec<String> = sqlx::query_scalar(DISCOVERY_SQL)
            .bind(cutoff)
            .fetch_all(&mut *self.acquire_primary_conn().await?)
            .await?;
        let mut total = 0u64;
        for workspace_id in workspace_ids {
            let mut tx = self.begin_scoped_tx(&workspace_id).await?;
            let rows: Vec<(String, String)> = sqlx::query_as(UPDATE_SQL)
                .bind(&workspace_id)
                .bind(cutoff)
                .bind(batch_limit)
                .bind(now)
                .fetch_all(&mut *tx)
                .await?;
            tx.commit().await?;
            for (data_type, data_id) in &rows {
                if data_type != "session" {
                    continue;
                }
                if let Err(error) = self
                    .wake_harness_for_session_after_commit(&workspace_id, data_id, "work_stopped")
                    .await
                {
                    // The finalized work row is already committed; a failed
                    // wake must not abort the remaining rows. The durable
                    // compensation sweep re-wakes the parked run later.
                    tracing::warn!(
                        workspace_id = %workspace_id,
                        session_id = %data_id,
                        error = %error,
                        "failed to wake harness after finalizing stopped work"
                    );
                }
            }
            total += u64::try_from(rows.len()).unwrap_or(u64::MAX);
        }
        Ok(total)
    }
}
