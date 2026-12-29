// SPDX-License-Identifier: Apache-2.0

//! Single-task harness dispatcher with a semaphore concurrency bound and batched claims.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use ma_store::StoreError;
use ma_store::harness::ClaimedRun;
use tokio::sync::{Semaphore, mpsc, watch};
use tokio::task::{JoinHandle, JoinSet};

use super::{HarnessError, HarnessRuntime};
use runtime::{DrainDecision, WaitOutcome, claim_once, drain_tasks, reap_finished, wait_for_wake};

mod runtime;

const NOTIFY_FALLBACK_INTERVAL: Duration = Duration::from_secs(5);
const POLL_INTERVAL: Duration = Duration::from_millis(250);
const SHUTDOWN_GRACE: Duration = Duration::from_secs(10);

pub(super) trait DispatcherBackend: Clone + Send + Sync + 'static {
    fn claim_batch(
        &self,
        workspace_id: Option<&str>,
        limit: i64,
    ) -> impl Future<Output = Result<Vec<ClaimedRun>, StoreError>> + Send;
    fn run_claimed(
        &self,
        claimed: ClaimedRun,
    ) -> impl Future<Output = Result<(), HarnessError>> + Send;
}

#[allow(clippy::manual_async_fn)]
impl DispatcherBackend for HarnessRuntime {
    fn claim_batch(
        &self,
        workspace_id: Option<&str>,
        limit: i64,
    ) -> impl Future<Output = Result<Vec<ClaimedRun>, StoreError>> + Send {
        async move { HarnessRuntime::claim_runs(self, workspace_id, limit).await }
    }

    fn run_claimed(
        &self,
        claimed: ClaimedRun,
    ) -> impl Future<Output = Result<(), HarnessError>> + Send {
        async move { HarnessRuntime::run_claimed(self, claimed).await }
    }
}

/// Spawns the single harness dispatcher task.
pub fn spawn_dispatcher(
    runtime: HarnessRuntime,
    concurrency: usize,
    claim_batch_size: usize,
    notifications_active: bool,
    workspace_rx: mpsc::Receiver<Option<String>>,
    shutdown: watch::Receiver<bool>,
) -> JoinHandle<()> {
    let fallback = if notifications_active {
        NOTIFY_FALLBACK_INTERVAL
    } else {
        POLL_INTERVAL
    };
    tokio::spawn(run_dispatcher(
        runtime,
        concurrency.max(1),
        claim_batch_size,
        fallback,
        workspace_rx,
        shutdown,
        SHUTDOWN_GRACE,
    ))
}

pub(super) async fn run_dispatcher<B: DispatcherBackend>(
    backend: B,
    concurrency: usize,
    claim_batch_size: usize,
    fallback_interval: Duration,
    mut workspace_rx: mpsc::Receiver<Option<String>>,
    mut shutdown: watch::Receiver<bool>,
    shutdown_grace: Duration,
) {
    let semaphore = Arc::new(Semaphore::new(concurrency.max(1)));
    let max_batch = runtime::effective_batch_cap(claim_batch_size);
    let mut tasks = JoinSet::new();
    let mut workspace: Option<String> = None;
    let mut need_capacity = false;
    loop {
        if *shutdown.borrow() {
            break;
        }
        let outcome = wait_for_wake(
            &mut tasks,
            &mut workspace_rx,
            &mut shutdown,
            fallback_interval,
            &mut workspace,
            &mut need_capacity,
        )
        .await;
        match outcome {
            WaitOutcome::Shutdown => break,
            WaitOutcome::Closed => {
                drain_tasks(&mut tasks, shutdown_grace).await;
                return;
            }
            WaitOutcome::Woken => {}
        }
        loop {
            if *shutdown.borrow() {
                break;
            }
            reap_finished(&mut tasks);
            match claim_once(
                &backend,
                &semaphore,
                max_batch,
                workspace.as_deref(),
                &mut tasks,
            )
            .await
            {
                DrainDecision::Continue => {}
                DrainDecision::Wait => break,
                DrainDecision::NeedCapacity => {
                    need_capacity = true;
                    break;
                }
            }
        }
    }
    drain_tasks(&mut tasks, shutdown_grace).await;
}
