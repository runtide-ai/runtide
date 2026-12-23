// SPDX-License-Identifier: Apache-2.0

//! Global FIFO execution-permit scheduler shared by one worker process.
//!
//! The permit pool is a fair [`tokio::sync::Semaphore`]. Each execution task owns its granted
//! permit through [`ExecutionPermit`] and drops it when local settlement completes; no other task
//! can release a borrowed permit.

use std::sync::Arc;
use std::time::Instant;

use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

use super::metrics::WorkerRuntimeMetrics;

/// Process-wide execution permit pool sized by `MA_WORKER_CONCURRENCY`.
#[derive(Debug)]
pub(crate) struct ExecutionScheduler {
    semaphore: Arc<Semaphore>,
    metrics: Arc<WorkerRuntimeMetrics>,
}

impl ExecutionScheduler {
    pub(crate) fn new(concurrency: usize, metrics: Arc<WorkerRuntimeMetrics>) -> Self {
        Self {
            semaphore: Arc::new(Semaphore::new(concurrency.max(1))),
            metrics,
        }
    }

    /// Acquires one permit in FIFO order, observing cancellation before granting.
    ///
    /// Waits behind the fair semaphore without holding anything until granted; cancellation
    /// drops the pending acquisition. Returns `None` when the request is canceled.
    pub(crate) async fn acquire(
        &self,
        cancel: &mut watch::Receiver<bool>,
    ) -> Option<ExecutionPermit> {
        if *cancel.borrow() {
            return None;
        }
        self.metrics.queue_depth_added();
        let queued_at = Instant::now();
        let acquire = Arc::clone(&self.semaphore).acquire_owned();
        let mut cancel_wait = cancel.clone();
        let permit = tokio::select! {
            biased;
            () = wait_cancelled(&mut cancel_wait) => {
                self.metrics.queue_depth_removed();
                return None;
            }
            result = acquire => match result {
                Ok(permit) => permit,
                Err(_) => {
                    self.metrics.queue_depth_removed();
                    return None;
                }
            }
        };
        self.metrics.queue_depth_removed();
        self.metrics.permit_acquired(queued_at.elapsed());
        Some(ExecutionPermit {
            permit: Some(permit),
            metrics: Arc::clone(&self.metrics),
            held_since: Instant::now(),
        })
    }
}

/// Owned execution permit guard; dropping it releases the permit and records hold duration.
#[derive(Debug)]
pub(crate) struct ExecutionPermit {
    permit: Option<OwnedSemaphorePermit>,
    metrics: Arc<WorkerRuntimeMetrics>,
    held_since: Instant,
}

impl Drop for ExecutionPermit {
    fn drop(&mut self) {
        self.metrics.permit_released(self.held_since.elapsed());
        drop(self.permit.take());
    }
}

async fn wait_cancelled(receiver: &mut watch::Receiver<bool>) {
    loop {
        if *receiver.borrow() {
            return;
        }
        match receiver.changed().await {
            Ok(()) => {
                if *receiver.borrow() {
                    return;
                }
            }
            Err(_) => std::future::pending::<()>().await,
        }
    }
}
