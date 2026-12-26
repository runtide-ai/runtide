// SPDX-License-Identifier: Apache-2.0

//! Shared admission advisory lock, per-Workspace/global caps, and churn rate lane.

use ma_domain::ErrorCode;
use sqlx::{Postgres, Transaction};

use super::types::WorkerLaunchAdmissionConfig;
use crate::usage::RateLimitDecision;
use crate::{Store, StoreError, is_database_code};

/// Fixed admission advisory-lock timeout (2 s).
const ADMISSION_LOCK_TIMEOUT: &str = "2s";
/// Fixed admission advisory-lock key shared by writes, retries, and claims.
const ADMISSION_LOCK_KEY: &str = "runtide:worker_launch_admission";

/// Takes the cluster-wide admission advisory lock as an early statement of `tx`.
pub(crate) async fn lock_admission_section(
    tx: &mut Transaction<'_, Postgres>,
) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT set_config('lock_timeout', $1, true)")
        .bind(ADMISSION_LOCK_TIMEOUT)
        .execute(&mut **tx)
        .await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(ADMISSION_LOCK_KEY)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

/// Maps a lock-timeout failure on the admission path to a retryable conflict.
pub(crate) fn map_admission_error(error: sqlx::Error) -> StoreError {
    if is_database_code(&error, "55P03") {
        return StoreError::conflict(
            ErrorCode::WorkerLaunchContended,
            "worker launch admission lock timed out; retry",
        );
    }
    StoreError::Database(error)
}

/// Verifies active-slot and global queue capacity under the admission lock.
///
/// Callers must hold the admission advisory lock and the Environment row lock,
/// and must have locked the current launch row before calling this.
pub(crate) async fn ensure_admission_capacity(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    environment_id: &str,
    admission: &WorkerLaunchAdmissionConfig,
) -> Result<(), StoreError> {
    if admission.default_max_active_per_workspace < 0
        || admission.global_cap < 0
        || admission.queue_cap < 0
    {
        return Err(StoreError::Invalid(
            "worker launch admission limits must be non-negative".to_owned(),
        ));
    }
    let configured: Option<Option<i32>> = sqlx::query_scalar(
        "SELECT max_active_workers FROM workspace_limits \
         WHERE workspace_id = $1 FOR UPDATE",
    )
    .bind(workspace_id)
    .fetch_optional(&mut **tx)
    .await?;
    let cap = configured
        .flatten()
        .unwrap_or(admission.default_max_active_per_workspace);
    let active_slots: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM environment_worker_launches \
         WHERE workspace_id = $1 AND is_current \
           AND state IN ('requested','provisioning','online') \
           AND environment_id <> $2",
    )
    .bind(workspace_id)
    .bind(environment_id)
    .fetch_one(&mut **tx)
    .await?;
    if active_slots >= i64::from(cap) {
        return Err(StoreError::rate_limited(
            ErrorCode::WorkerActiveQuotaExceeded,
            "workspace active worker cap reached",
        ));
    }
    let queue_depth: i64 = sqlx::query_scalar("SELECT runtide_worker_launch_queue_depth()")
        .fetch_one(&mut **tx)
        .await?;
    if queue_depth >= admission.queue_cap {
        return Err(StoreError::rate_limited(
            ErrorCode::WorkerLaunchQueueFull,
            "worker launch queue is full",
        ));
    }
    Ok(())
}

impl Store {
    /// Counts a churn-lane request in the current fixed 60-second window for
    /// the `worker_launch` lane and compares it against `limit_per_minute`.
    ///
    /// The counter lives in `workspace_rate_lane_windows`, separate from the
    /// ordinary `workspace_rate_windows` limiter.
    pub async fn check_worker_launch_rate_limit(
        &self,
        workspace_id: &str,
        limit_per_minute: i32,
    ) -> Result<RateLimitDecision, StoreError> {
        if limit_per_minute < 0 {
            return Err(StoreError::Invalid(
                "worker launch change limit must be zero or greater".to_owned(),
            ));
        }
        let mut conn = self.scoped_conn(workspace_id).await?;
        let (request_count, retry_after_seconds): (i32, i64) = sqlx::query_as(
            "INSERT INTO workspace_rate_lane_windows \
                 (workspace_id, lane, window_start, request_count) \
             VALUES ($1, 'worker_launch', \
                     to_timestamp(floor(extract(epoch FROM now()) / 60) * 60), 1) \
             ON CONFLICT (workspace_id, lane, window_start) DO UPDATE \
             SET request_count = workspace_rate_lane_windows.request_count + 1 \
             RETURNING request_count, \
                GREATEST(1, CEIL(EXTRACT(EPOCH FROM \
                    (window_start + interval '1 minute' - now()))))::bigint",
        )
        .bind(workspace_id)
        .fetch_one(&mut *conn)
        .await?;
        conn.finish().await?;
        let allowed = request_count <= limit_per_minute;
        Ok(RateLimitDecision {
            allowed,
            limit: Some(limit_per_minute),
            request_count: Some(request_count),
            retry_after_seconds: if allowed {
                None
            } else {
                Some(retry_after_seconds)
            },
        })
    }
}
