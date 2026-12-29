// SPDX-License-Identifier: Apache-2.0

//! Server-side presence sweep wrapper that records the expired-launch metric.

use ma_store::Store;
use ma_store::worker_launch::WorkerLaunchSweepResult;

use crate::metrics;

/// Runs one bounded presence-sweep tick and records the launches it expired.
///
/// The sweep itself lives in `ma_runtime::worker_launch_sweep`; this wrapper
/// keeps the server's Prometheus counter in `runtide_worker_launch_presence_expired_total`.
pub async fn run_worker_launch_presence_sweep_tick(
    store: &Store,
    failure_threshold: i32,
    presence_timeout_seconds: i64,
    sweep_batch: i64,
) -> Result<WorkerLaunchSweepResult, ma_store::StoreError> {
    let result = ma_runtime::worker_launch_sweep::run_worker_launch_presence_sweep_tick(
        store,
        failure_threshold,
        presence_timeout_seconds,
        sweep_batch,
    )
    .await?;
    let expired = result.expired.saturating_add(result.failed);
    if expired > 0 {
        metrics::global().record_worker_launch_presence_expired(expired);
    }
    Ok(result)
}
