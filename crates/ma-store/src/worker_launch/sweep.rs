// SPDX-License-Identifier: Apache-2.0

//! Presence expiry sweep for online launches without fresh launch-credential polls.

use time::OffsetDateTime;

use super::{audit_launch_action, revoke_launch_credentials};
use crate::{Store, StoreError};

/// Result of one presence expiry sweep.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WorkerLaunchSweepResult {
    /// Online launches moved back to `provisioning`.
    pub expired: u64,
    /// Online launches moved to `failed` at the failure threshold.
    pub failed: u64,
}

impl Store {
    /// Sweeps stale `online` launches in bounded oldest-first batches.
    ///
    /// Runs on the privileged/background Store because it spans Workspaces;
    /// it reads only launch and presence state and takes no Workspace lock.
    pub async fn sweep_worker_launch_presence(
        &self,
        failure_threshold: i32,
        presence_timeout_seconds: i64,
        batch_limit: i64,
    ) -> Result<WorkerLaunchSweepResult, StoreError> {
        if failure_threshold < 1 {
            return Err(StoreError::Invalid(
                "failure threshold must be at least 1".to_owned(),
            ));
        }
        if presence_timeout_seconds <= 0 {
            return Err(StoreError::Invalid(
                "presence timeout must be positive".to_owned(),
            ));
        }
        if batch_limit <= 0 {
            return Err(StoreError::Invalid(
                "sweep batch limit must be greater than zero".to_owned(),
            ));
        }
        let now = OffsetDateTime::now_utc();
        let mut tx = self.pool().begin().await?;
        let rows: Vec<(String, String, String)> = sqlx::query_as(
            "WITH selected AS ( \
                 SELECT cur.id FROM environment_worker_launches cur \
                 WHERE cur.state = 'online' AND cur.is_current \
                   AND NOT EXISTS ( \
                       SELECT 1 FROM environment_work_workers w \
                       WHERE w.workspace_id = cur.workspace_id \
                         AND w.environment_id = cur.environment_id \
                         AND w.launch_request_id = cur.id \
                         AND w.last_polled_at >= now() \
                             - ($2::double precision * interval '1 second')) \
                 ORDER BY cur.updated_at, cur.id \
                 LIMIT $3 FOR UPDATE OF cur SKIP LOCKED \
             ) \
             UPDATE environment_worker_launches l \
             SET state = CASE WHEN l.consecutive_failures >= $1 \
                              THEN 'failed' ELSE 'provisioning' END, \
                 terminal_reason = CASE WHEN l.consecutive_failures >= $1 \
                                        THEN 'failure_threshold' \
                                        ELSE l.terminal_reason END, \
                 finished_at = CASE WHEN l.consecutive_failures >= $1 \
                                    THEN now() ELSE l.finished_at END, \
                 cleanup_required = CASE \
                     WHEN l.consecutive_failures >= $1 \
                          AND (l.worker_id IS NOT NULL OR l.provider_ref IS NOT NULL) \
                     THEN true ELSE l.cleanup_required END, \
                 lease_owner = CASE WHEN l.consecutive_failures >= $1 \
                                    THEN NULL ELSE l.lease_owner END, \
                 lease_token_hash = CASE WHEN l.consecutive_failures >= $1 \
                                         THEN NULL ELSE l.lease_token_hash END, \
                 lease_expires_at = CASE WHEN l.consecutive_failures >= $1 \
                                         THEN NULL ELSE l.lease_expires_at END, \
                 updated_at = now() \
             FROM selected s \
             WHERE l.id = s.id \
             RETURNING l.id, l.workspace_id, l.state",
        )
        .bind(failure_threshold)
        .bind(presence_timeout_seconds)
        .bind(batch_limit)
        .fetch_all(&mut *tx)
        .await?;
        let mut result = WorkerLaunchSweepResult::default();
        for (launch_id, workspace_id, state) in rows {
            if state == "failed" {
                result.failed += 1;
                audit_launch_action(
                    self,
                    &mut tx,
                    &workspace_id,
                    "system:worker_launch_sweep",
                    "worker_launch.failed",
                    &launch_id,
                    None,
                )
                .await?;
                revoke_launch_credentials(
                    self,
                    &mut tx,
                    &workspace_id,
                    &launch_id,
                    "failure_threshold",
                    "system:worker_launch_sweep",
                    now,
                )
                .await?;
            } else {
                result.expired += 1;
            }
        }
        tx.commit().await?;
        Ok(result)
    }
}
