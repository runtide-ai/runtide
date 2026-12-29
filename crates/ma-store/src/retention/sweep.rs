// SPDX-License-Identifier: Apache-2.0

//! Bounded retention sweep enqueueing deletion tombstones, pruning audit rows,
//! and deleting expired queue auxiliary and terminal work rows.

use serde_json::Value;
use sqlx::{Postgres, Transaction};

use super::candidates::workspaces_with_retention_work;
use super::{RetentionPolicy, RetentionSweepResult};
use crate::{Store, StoreError};

impl Store {
    /// Enqueues retention tombstones for archived/terminal sessions, deletes
    /// expired audit rows according to each workspace's effective policy, and
    /// prunes expired queue auxiliary rows and terminal work.
    ///
    /// Workspaces with no expired row or enqueueable tombstone are skipped
    /// without opening a scoped transaction; each workspace with pending work
    /// runs in its own transaction with explicit workspace RLS context. A
    /// workspace whose sweep fails has its transaction rolled back, logs a
    /// warning with the workspace id, and does not block the remaining
    /// workspaces; totals from workspaces that succeeded are preserved. Every
    /// statement is bounded by `batch_limit`. Failed deletion tombstones are
    /// re-queued with a fresh attempt budget rather than permanently skipping
    /// retention for their resource. Queue cleanup
    /// removes only idle `environment_work_workers` rows, `session_tokens` of
    /// terminal (`stopped`) work once the work terminal timestamp and any
    /// `revoked_at` exceed the token window, and terminal (`stopped`)
    /// `environment_work` rows; non-terminal work and its tokens are never
    /// deleted by retention.
    pub async fn sweep_retention(
        &self,
        batch_limit: i64,
    ) -> Result<RetentionSweepResult, StoreError> {
        if batch_limit <= 0 {
            return Err(StoreError::Invalid(
                "retention batch limit must be greater than zero".to_owned(),
            ));
        }
        let workspaces: Vec<(String, Value)> =
            sqlx::query_as("SELECT id, retention_overrides FROM workspaces ORDER BY id ASC")
                .fetch_all(&mut *self.acquire_primary_conn().await?)
                .await?;
        let workspaces = workspaces_with_retention_work(self, workspaces).await?;
        let mut totals = RetentionSweepResult::default();
        for (workspace_id, policy) in workspaces {
            let counts = match self
                .sweep_one_workspace(&workspace_id, policy, batch_limit)
                .await
            {
                Ok(counts) => counts,
                Err(error) => {
                    tracing::warn!(
                        %workspace_id,
                        error = %error,
                        "retention sweep failed for workspace"
                    );
                    continue;
                }
            };
            totals.event_tombstones += counts.event_tombstones;
            totals.session_tombstones += counts.session_tombstones;
            totals.audit_rows_deleted += counts.audit_rows_deleted;
            totals.session_deleted_events_purged += counts.session_deleted_events_purged;
            totals.work_workers_deleted += counts.work_workers_deleted;
            totals.session_tokens_deleted += counts.session_tokens_deleted;
            totals.terminal_work_deleted += counts.terminal_work_deleted;
            totals.worker_launches_deleted += counts.worker_launches_deleted;
            totals.worker_launch_credentials_deleted += counts.worker_launch_credentials_deleted;
            totals.worker_rate_lane_windows_deleted += counts.worker_rate_lane_windows_deleted;
            totals.rate_windows_deleted += counts.rate_windows_deleted;
        }
        if totals.work_workers_deleted > 0
            || totals.session_tokens_deleted > 0
            || totals.terminal_work_deleted > 0
            || totals.rate_windows_deleted > 0
        {
            tracing::info!(
                work_workers_deleted = totals.work_workers_deleted,
                session_tokens_deleted = totals.session_tokens_deleted,
                terminal_work_deleted = totals.terminal_work_deleted,
                rate_windows_deleted = totals.rate_windows_deleted,
                "queue retention sweep cleaned rows"
            );
        }
        Ok(totals)
    }

    async fn sweep_one_workspace(
        &self,
        workspace_id: &str,
        policy: RetentionPolicy,
        batch_limit: i64,
    ) -> Result<RetentionSweepResult, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let counts = sweep_workspace(&mut tx, workspace_id, policy, batch_limit).await?;
        if counts.audit_rows_deleted > 0 {
            self.append_audit(
                &mut tx,
                workspace_id,
                "system:retention",
                "audit.retention_delete",
                Some("workspace"),
                Some(workspace_id),
                "success",
                None,
            )
            .await?;
        }
        tx.commit().await?;
        Ok(counts)
    }
}

async fn sweep_workspace(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    policy: RetentionPolicy,
    batch_limit: i64,
) -> Result<RetentionSweepResult, StoreError> {
    let event_tombstones = enqueue_session_tombstones(
        tx,
        workspace_id,
        "session_events",
        policy.session_events_days,
        true,
        batch_limit,
    )
    .await?;
    let session_tombstones = enqueue_session_tombstones(
        tx,
        workspace_id,
        "session",
        policy.session_metadata_days,
        false,
        batch_limit,
    )
    .await?;
    let audit_rows_deleted =
        delete_expired_audit_rows(tx, workspace_id, policy.audit_log_days, batch_limit).await?;
    let session_deleted_events_purged =
        purge_session_deleted_events(tx, workspace_id, policy.session_events_days, batch_limit)
            .await?;
    let work_workers_deleted = delete_expired_work_workers(
        tx,
        workspace_id,
        policy.environment_work_worker_days,
        batch_limit,
    )
    .await?;
    // Delete eligible tokens before terminal work so the work-row deletion
    // cascade only removes tokens that are not independently eligible.
    let session_tokens_deleted =
        delete_expired_session_tokens(tx, workspace_id, policy.session_token_days, batch_limit)
            .await?;
    let terminal_work_deleted =
        delete_expired_terminal_work(tx, workspace_id, policy.environment_work_days, batch_limit)
            .await?;
    let worker_retention =
        crate::worker_launch::retention::sweep_workspace_worker_launch_retention(
            tx,
            workspace_id,
            policy.worker_launch_history_days,
            batch_limit,
        )
        .await?;
    let rate_windows_deleted = delete_expired_rate_windows(tx, workspace_id, batch_limit).await?;
    Ok(RetentionSweepResult {
        event_tombstones,
        session_tombstones,
        audit_rows_deleted,
        session_deleted_events_purged,
        work_workers_deleted,
        session_tokens_deleted,
        terminal_work_deleted,
        worker_launches_deleted: worker_retention.worker_launches_deleted,
        worker_launch_credentials_deleted: worker_retention.worker_launch_credentials_deleted,
        worker_rate_lane_windows_deleted: worker_retention.worker_rate_lane_windows_deleted,
        rate_windows_deleted,
    })
}

async fn enqueue_session_tombstones(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    resource_type: &str,
    days: i64,
    require_events: bool,
    batch_limit: i64,
) -> Result<u64, StoreError> {
    let rows = sqlx::query(
        "INSERT INTO deletion_tombstones (workspace_id, resource_type, resource_id) \
         SELECT s.workspace_id, $4, s.id \
         FROM sessions s \
         WHERE s.workspace_id = $1 \
           AND (s.archived_at IS NOT NULL OR s.status = 'terminated') \
           AND COALESCE(s.archived_at, s.updated_at) \
               < now() - ($2::double precision * interval '1 day') \
           AND ($5::boolean = false OR EXISTS ( \
             SELECT 1 FROM session_events e \
             WHERE e.workspace_id = s.workspace_id AND e.session_id = s.id \
           )) \
           AND NOT EXISTS ( \
             SELECT 1 FROM deletion_tombstones t \
             WHERE t.workspace_id = s.workspace_id \
               AND t.resource_type = $4 \
               AND t.resource_id = s.id \
               AND t.status <> 'failed' \
           ) \
         ORDER BY COALESCE(s.archived_at, s.updated_at) ASC, s.id ASC \
         LIMIT $3 \
         ON CONFLICT (resource_type, resource_id) DO UPDATE \
           SET status = 'pending', \
               requested_at = now(), \
               attempts = 0, \
               last_error = NULL \
         WHERE deletion_tombstones.workspace_id = EXCLUDED.workspace_id \
           AND deletion_tombstones.status = 'failed'",
    )
    .bind(workspace_id)
    .bind(days)
    .bind(batch_limit)
    .bind(resource_type)
    .bind(require_events)
    .execute(&mut **tx)
    .await?
    .rows_affected();
    Ok(rows)
}

async fn delete_expired_audit_rows(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    days: i64,
    batch_limit: i64,
) -> Result<u64, StoreError> {
    let rows = sqlx::query(
        "WITH expired AS ( \
           SELECT id FROM audit_log \
           WHERE workspace_id = $1 \
             AND created_at < now() - ($2::double precision * interval '1 day') \
           ORDER BY created_at ASC, id ASC \
           LIMIT $3 \
           FOR UPDATE SKIP LOCKED \
         ) \
         DELETE FROM audit_log AS target \
         USING expired \
         WHERE target.id = expired.id",
    )
    .bind(workspace_id)
    .bind(days)
    .bind(batch_limit)
    .execute(&mut **tx)
    .await?
    .rows_affected();
    Ok(rows)
}

async fn purge_session_deleted_events(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    days: i64,
    batch_limit: i64,
) -> Result<u64, StoreError> {
    let rows = sqlx::query(
        "WITH expired AS ( \
           SELECT session_id, seq FROM session_deleted_events \
           WHERE workspace_id = $1 \
             AND processed_at < now() - ($2::double precision * interval '1 day') \
           ORDER BY processed_at ASC, session_id ASC, seq ASC \
           LIMIT $3 \
           FOR UPDATE SKIP LOCKED \
         ) \
         DELETE FROM session_deleted_events AS target \
         USING expired \
         WHERE target.workspace_id = $1 \
           AND target.session_id = expired.session_id \
           AND target.seq = expired.seq",
    )
    .bind(workspace_id)
    .bind(days)
    .bind(batch_limit)
    .execute(&mut **tx)
    .await?
    .rows_affected();
    Ok(rows)
}

async fn delete_expired_work_workers(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    days: i64,
    batch_limit: i64,
) -> Result<u64, StoreError> {
    let rows = sqlx::query(
        "WITH expired AS ( \
           SELECT workspace_id, environment_id, worker_id \
           FROM environment_work_workers \
           WHERE workspace_id = $1 \
             AND last_polled_at < now() - ($2::double precision * interval '1 day') \
           ORDER BY last_polled_at ASC, environment_id ASC, worker_id ASC \
           LIMIT $3 \
           FOR UPDATE SKIP LOCKED \
         ) \
         DELETE FROM environment_work_workers AS target \
         USING expired \
         WHERE target.workspace_id = $1 \
           AND target.environment_id = expired.environment_id \
           AND target.worker_id = expired.worker_id",
    )
    .bind(workspace_id)
    .bind(days)
    .bind(batch_limit)
    .execute(&mut **tx)
    .await?
    .rows_affected();
    Ok(rows)
}

async fn delete_expired_session_tokens(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    days: i64,
    batch_limit: i64,
) -> Result<u64, StoreError> {
    let rows = sqlx::query(
        "WITH terminal_work AS ( \
           SELECT w0.id, COALESCE(w0.stopped_at, w0.updated_at) AS terminal_at \
           FROM environment_work w0 \
           WHERE w0.workspace_id = $1 AND w0.state = 'stopped' \
             AND COALESCE(w0.stopped_at, w0.updated_at) \
                 < now() - ($2::double precision * interval '1 day') \
             AND EXISTS ( \
               SELECT 1 FROM session_tokens t \
               WHERE t.workspace_id = $1 AND t.work_id = w0.id \
                 AND (t.revoked_at IS NULL \
                      OR t.revoked_at < now() - ($2::double precision * interval '1 day')) \
             ) \
           ORDER BY COALESCE(w0.stopped_at, w0.updated_at) ASC, w0.id ASC \
           LIMIT $3 \
         ), expired AS ( \
           SELECT t.id FROM terminal_work w \
           CROSS JOIN LATERAL ( \
             SELECT t.id FROM session_tokens t \
             WHERE t.workspace_id = $1 AND t.work_id = w.id \
               AND (t.revoked_at IS NULL \
                    OR t.revoked_at < now() - ($2::double precision * interval '1 day')) \
             LIMIT $3 \
             FOR UPDATE OF t SKIP LOCKED \
           ) t \
           ORDER BY w.terminal_at ASC, w.id ASC \
           LIMIT $3 \
         ) \
         DELETE FROM session_tokens AS target \
         USING expired \
         WHERE target.workspace_id = $1 AND target.id = expired.id",
    )
    .bind(workspace_id)
    .bind(days)
    .bind(batch_limit)
    .execute(&mut **tx)
    .await?
    .rows_affected();
    Ok(rows)
}

async fn delete_expired_terminal_work(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    days: i64,
    batch_limit: i64,
) -> Result<u64, StoreError> {
    let rows = sqlx::query(
        "WITH expired AS ( \
           SELECT id FROM environment_work \
           WHERE workspace_id = $1 \
             AND state = 'stopped' \
             AND COALESCE(stopped_at, updated_at) \
                 < now() - ($2::double precision * interval '1 day') \
           ORDER BY COALESCE(stopped_at, updated_at) ASC, id ASC \
           LIMIT $3 \
           FOR UPDATE SKIP LOCKED \
         ) \
         DELETE FROM environment_work AS target \
         USING expired \
         WHERE target.workspace_id = $1 AND target.id = expired.id",
    )
    .bind(workspace_id)
    .bind(days)
    .bind(batch_limit)
    .execute(&mut **tx)
    .await?
    .rows_affected();
    Ok(rows)
}

async fn delete_expired_rate_windows(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    batch_limit: i64,
) -> Result<u64, StoreError> {
    let rows = sqlx::query(
        "WITH expired AS ( \
           SELECT workspace_id, window_start FROM workspace_rate_windows \
           WHERE workspace_id = $1 \
             AND window_start < now() - interval '1 day' \
           ORDER BY window_start ASC \
           LIMIT $2 \
           FOR UPDATE SKIP LOCKED \
         ) \
         DELETE FROM workspace_rate_windows AS target \
         USING expired \
         WHERE target.workspace_id = expired.workspace_id \
           AND target.window_start = expired.window_start",
    )
    .bind(workspace_id)
    .bind(batch_limit)
    .execute(&mut **tx)
    .await?
    .rows_affected();
    Ok(rows)
}
