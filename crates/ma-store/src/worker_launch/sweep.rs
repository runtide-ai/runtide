// SPDX-License-Identifier: Apache-2.0

//! Presence expiry sweep for online launches without fresh launch-credential polls.

use ma_domain::worker_launch::{
    CredentialRevocationReason, PresenceExpiryDecision, cleanup_required, presence_expiry_decision,
};
use sqlx::{Postgres, Transaction};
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

#[derive(Debug, sqlx::FromRow)]
struct PresenceCandidate {
    id: String,
    consecutive_failures: i32,
    cleanup_required: bool,
    worker_id: Option<String>,
    provider_ref: Option<String>,
}

async fn select_stale_presence_candidates(
    tx: &mut Transaction<'_, Postgres>,
    presence_timeout_seconds: i64,
    batch_limit: i64,
) -> Result<Vec<PresenceCandidate>, StoreError> {
    sqlx::query_as::<_, PresenceCandidate>(
        "SELECT cur.id, cur.consecutive_failures, cur.cleanup_required, \
                cur.worker_id, cur.provider_ref \
         FROM environment_worker_launches cur \
         WHERE cur.state = 'online' AND cur.is_current \
           AND NOT EXISTS ( \
               SELECT 1 FROM environment_work_workers w \
               WHERE w.workspace_id = cur.workspace_id \
                 AND w.environment_id = cur.environment_id \
                 AND w.launch_request_id = cur.id \
                 AND w.last_polled_at >= now() \
                     - ($2::double precision * interval '1 second')) \
         ORDER BY cur.updated_at, cur.id \
         LIMIT $1 FOR UPDATE OF cur SKIP LOCKED",
    )
    .bind(batch_limit)
    .bind(presence_timeout_seconds)
    .fetch_all(&mut **tx)
    .await
    .map_err(Into::into)
}

async fn fail_expired_launches(
    tx: &mut Transaction<'_, Postgres>,
    failed: &[(String, bool)],
) -> Result<Vec<(String, String)>, StoreError> {
    if failed.is_empty() {
        return Ok(Vec::new());
    }
    let ids: Vec<&str> = failed.iter().map(|(id, _)| id.as_str()).collect();
    let cleanup: Vec<bool> = failed.iter().map(|(_, value)| *value).collect();
    sqlx::query_as(
        "UPDATE environment_worker_launches l \
         SET state = 'failed', terminal_reason = 'failure_threshold', \
             finished_at = now(), cleanup_required = u.cleanup_required, \
             lease_owner = NULL, lease_token_hash = NULL, \
             lease_expires_at = NULL, updated_at = now() \
         FROM unnest($1::text[], $2::bool[]) AS u(id, cleanup_required) \
         WHERE l.id = u.id AND l.state = 'online' \
         RETURNING l.id, l.workspace_id",
    )
    .bind(ids)
    .bind(cleanup)
    .fetch_all(&mut **tx)
    .await
    .map_err(Into::into)
}

async fn requeue_expired_launches(
    tx: &mut Transaction<'_, Postgres>,
    ids: &[String],
) -> Result<Vec<(String, String)>, StoreError> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    sqlx::query_as(
        "UPDATE environment_worker_launches l \
         SET state = 'provisioning', updated_at = now() \
         FROM unnest($1::text[]) AS u(id) \
         WHERE l.id = u.id AND l.state = 'online' \
         RETURNING l.id, l.workspace_id",
    )
    .bind(ids)
    .fetch_all(&mut **tx)
    .await
    .map_err(Into::into)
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
        let mut tx = self.begin_primary_tx().await?;
        let candidates =
            select_stale_presence_candidates(&mut tx, presence_timeout_seconds, batch_limit)
                .await?;
        let mut to_fail = Vec::new();
        let mut to_requeue = Vec::new();
        for candidate in candidates {
            let has_resource = cleanup_required(
                candidate.worker_id.as_deref(),
                candidate.provider_ref.as_deref(),
            );
            match presence_expiry_decision(
                candidate.consecutive_failures,
                failure_threshold,
                candidate.cleanup_required,
                has_resource,
            ) {
                PresenceExpiryDecision::Fail { cleanup_required } => {
                    to_fail.push((candidate.id, cleanup_required));
                }
                PresenceExpiryDecision::Requeue => to_requeue.push(candidate.id),
            }
        }
        let failed_rows = fail_expired_launches(&mut tx, &to_fail).await?;
        let requeued_rows = requeue_expired_launches(&mut tx, &to_requeue).await?;
        let mut result = WorkerLaunchSweepResult {
            expired: requeued_rows.len() as u64,
            failed: 0,
        };
        let revoke_reason = CredentialRevocationReason::FailureThreshold.as_str();
        for (launch_id, workspace_id) in failed_rows {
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
                revoke_reason,
                "system:worker_launch_sweep",
                now,
            )
            .await?;
        }
        tx.commit().await?;
        Ok(result)
    }
}
