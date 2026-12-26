// SPDX-License-Identifier: Apache-2.0

//! Read-only launch aggregates for `/metrics` gauges and `ma-server doctor`.

use super::validate_launcher_id;
use crate::{Store, StoreError};

/// Current launch rows counted by lifecycle state.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WorkerLaunchStateCounts {
    /// Rows in `requested`.
    pub requested: i64,
    /// Rows in `provisioning`.
    pub provisioning: i64,
    /// Rows in `online`.
    pub online: i64,
    /// Rows in `failed`.
    pub failed: i64,
    /// Rows in `stopped`.
    pub stopped: i64,
}

impl WorkerLaunchStateCounts {
    /// Rows in `requested`, `provisioning`, or `online`.
    #[must_use]
    pub const fn active(self) -> i64 {
        self.requested
            .saturating_add(self.provisioning)
            .saturating_add(self.online)
    }
}

/// Cluster-wide launch state counts and stuck-launch diagnostics.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WorkerLaunchStats {
    /// Launch rows grouped by lifecycle state.
    pub counts: WorkerLaunchStateCounts,
    /// Current `requested` rows older than the staleness window.
    pub stuck_requested: i64,
    /// `cleanup_required` rows whose terminal timestamp is older than the staleness window.
    pub stuck_cleanup: i64,
}

impl Store {
    /// Reads cluster-wide launch state counts and stuck-launch diagnostics in
    /// the launcher lane.
    pub async fn worker_launch_stats(
        &self,
        launcher_id: &str,
        staleness_seconds: i64,
    ) -> Result<WorkerLaunchStats, StoreError> {
        validate_launcher_id(launcher_id)?;
        if staleness_seconds <= 0 {
            return Err(StoreError::Invalid(
                "worker launch staleness seconds must be positive".to_owned(),
            ));
        }
        let mut tx = self.begin_launcher_tx(launcher_id).await?;
        let rows: Vec<(String, i64)> = sqlx::query_as(
            "SELECT state, count(*)::bigint FROM environment_worker_launches \
             WHERE is_current GROUP BY state",
        )
        .fetch_all(&mut *tx)
        .await?;
        let mut counts = WorkerLaunchStateCounts::default();
        for (state, count) in rows {
            match state.as_str() {
                "requested" => counts.requested = count,
                "provisioning" => counts.provisioning = count,
                "online" => counts.online = count,
                "failed" => counts.failed = count,
                "stopped" => counts.stopped = count,
                _ => {}
            }
        }
        let (stuck_requested, stuck_cleanup): (i64, i64) = sqlx::query_as(
            "SELECT \
                 (SELECT count(*)::bigint FROM environment_worker_launches \
                  WHERE state = 'requested' AND is_current \
                    AND requested_at < now() - ($1::double precision * interval '1 second')), \
                 (SELECT count(*)::bigint FROM environment_worker_launches \
                  WHERE cleanup_required \
                    AND COALESCE(finished_at, updated_at) \
                        < now() - ($1::double precision * interval '1 second'))",
        )
        .bind(staleness_seconds as f64)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(WorkerLaunchStats {
            counts,
            stuck_requested,
            stuck_cleanup,
        })
    }
}
