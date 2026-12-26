// SPDX-License-Identifier: Apache-2.0

//! Retention cleanup for terminal launch history, revoked launch credentials,
//! and churn rate-lane windows.

use sqlx::{Postgres, Transaction};

use crate::StoreError;

/// Counts produced by worker-launch retention for one Workspace.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct WorkerLaunchRetentionCounts {
    pub worker_launches_deleted: u64,
    pub worker_launch_credentials_deleted: u64,
    pub worker_rate_lane_windows_deleted: u64,
}

pub(crate) async fn sweep_workspace_worker_launch_retention(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    history_days: i64,
    batch_limit: i64,
) -> Result<WorkerLaunchRetentionCounts, StoreError> {
    let credentials = sqlx::query(
        "WITH expired AS ( \
             SELECT id FROM environment_keys \
             WHERE workspace_id = $1 AND launch_request_id IS NOT NULL \
               AND revoked_at IS NOT NULL \
               AND revoked_at < now() - ($2::double precision * interval '1 day') \
             ORDER BY revoked_at ASC, id ASC \
             LIMIT $3 FOR UPDATE SKIP LOCKED \
         ) \
         DELETE FROM environment_keys AS target \
         USING expired \
         WHERE target.workspace_id = $1 AND target.id = expired.id",
    )
    .bind(workspace_id)
    .bind(history_days)
    .bind(batch_limit)
    .execute(&mut **tx)
    .await?
    .rows_affected();
    let launches = sqlx::query(
        "WITH expired AS ( \
             SELECT id FROM environment_worker_launches \
             WHERE workspace_id = $1 AND NOT is_current \
               AND state IN ('failed','stopped') AND finished_at IS NOT NULL \
               AND finished_at < now() - ($2::double precision * interval '1 day') \
             ORDER BY finished_at ASC, id ASC \
             LIMIT $3 FOR UPDATE SKIP LOCKED \
         ) \
         DELETE FROM environment_worker_launches AS target \
         USING expired \
         WHERE target.workspace_id = $1 AND target.id = expired.id",
    )
    .bind(workspace_id)
    .bind(history_days)
    .bind(batch_limit)
    .execute(&mut **tx)
    .await?
    .rows_affected();
    let windows = sqlx::query(
        "WITH expired AS ( \
             SELECT workspace_id, lane, window_start \
             FROM workspace_rate_lane_windows \
             WHERE workspace_id = $1 AND window_start < now() - interval '1 day' \
             ORDER BY window_start ASC, lane ASC \
             LIMIT $2 FOR UPDATE SKIP LOCKED \
         ) \
         DELETE FROM workspace_rate_lane_windows AS target \
         USING expired \
         WHERE target.workspace_id = expired.workspace_id \
           AND target.lane = expired.lane \
           AND target.window_start = expired.window_start",
    )
    .bind(workspace_id)
    .bind(batch_limit)
    .execute(&mut **tx)
    .await?
    .rows_affected();
    Ok(WorkerLaunchRetentionCounts {
        worker_launches_deleted: launches,
        worker_launch_credentials_deleted: credentials,
        worker_rate_lane_windows_deleted: windows,
    })
}
