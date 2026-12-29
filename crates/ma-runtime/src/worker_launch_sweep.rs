// SPDX-License-Identifier: Apache-2.0

//! Server-side presence sweep for Environment worker auto-launch.

use ma_store::Store;
use ma_store::worker_launch::WorkerLaunchSweepResult;

/// Runs one bounded presence-sweep tick.
///
/// The sweep spans Workspaces, so `store` must be the privileged/background
/// store. `expired` counts stale `online` launches moved back to
/// `provisioning`; `failed` counts launches terminalized at the failure
/// threshold. Callers record their own metrics from the returned counts.
pub async fn run_worker_launch_presence_sweep_tick(
    store: &Store,
    failure_threshold: i32,
    presence_timeout_seconds: i64,
    sweep_batch: i64,
) -> Result<WorkerLaunchSweepResult, ma_store::StoreError> {
    store
        .sweep_worker_launch_presence(failure_threshold, presence_timeout_seconds, sweep_batch)
        .await
}
