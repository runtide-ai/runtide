// SPDX-License-Identifier: Apache-2.0

//! Dispatcher wait/drain helpers kept separate from the public entry point.

use std::sync::Arc;
use std::time::Duration;

use ma_store::harness::ClaimedRun;
use tokio::sync::{Semaphore, mpsc, watch};
use tokio::task::JoinSet;

use super::DispatcherBackend;

pub(super) enum WaitOutcome {
    Woken,
    Shutdown,
    Closed,
}

pub(super) enum DrainDecision {
    Continue,
    Wait,
    NeedCapacity,
}

pub(super) async fn wait_for_wake(
    tasks: &mut JoinSet<()>,
    workspace_rx: &mut mpsc::Receiver<Option<String>>,
    shutdown: &mut watch::Receiver<bool>,
    fallback_interval: Duration,
    workspace: &mut Option<String>,
    need_capacity: &mut bool,
) -> WaitOutcome {
    let fallback = tokio::time::sleep(fallback_interval);
    tokio::pin!(fallback);
    loop {
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return WaitOutcome::Shutdown;
                }
            }
            notice = workspace_rx.recv() => match notice {
                Some(next) => {
                    *workspace = next;
                    *need_capacity = false;
                    return WaitOutcome::Woken;
                }
                None => return WaitOutcome::Closed,
            },
            joined = tasks.join_next(), if !tasks.is_empty() => {
                log_join(joined);
                if *need_capacity {
                    *need_capacity = false;
                    return WaitOutcome::Woken;
                }
            }
            () = &mut fallback => {
                *workspace = None;
                *need_capacity = false;
                return WaitOutcome::Woken;
            }
        }
    }
}

pub(super) fn reap_finished(tasks: &mut JoinSet<()>) {
    while let Some(joined) = tasks.try_join_next() {
        log_join(Some(joined));
    }
}

pub(super) async fn claim_once<B: DispatcherBackend>(
    backend: &B,
    semaphore: &Arc<Semaphore>,
    max_batch: usize,
    workspace: Option<&str>,
    tasks: &mut JoinSet<()>,
) -> DrainDecision {
    let available = semaphore.available_permits();
    if available == 0 {
        return DrainDecision::NeedCapacity;
    }
    let Some(permits) = acquire_permits(semaphore, available.min(max_batch)) else {
        return DrainDecision::NeedCapacity;
    };
    let requested = permits.len();
    match backend
        .claim_batch(workspace, i64::try_from(requested).unwrap_or(i64::MAX))
        .await
    {
        Ok(claimed) => {
            let claimed_count = claimed.len();
            spawn_claimed(backend.clone(), claimed, permits, tasks);
            if claimed_count < requested {
                DrainDecision::Wait
            } else if semaphore.available_permits() == 0 {
                DrainDecision::NeedCapacity
            } else {
                DrainDecision::Continue
            }
        }
        Err(error) => {
            tracing::warn!(%error, "harness batch claim failed");
            DrainDecision::Wait
        }
    }
}

fn acquire_permits(
    semaphore: &Arc<Semaphore>,
    limit: usize,
) -> Option<Vec<tokio::sync::OwnedSemaphorePermit>> {
    let mut permits = Vec::with_capacity(limit);
    for _ in 0..limit {
        match Arc::clone(semaphore).try_acquire_owned() {
            Ok(permit) => permits.push(permit),
            Err(_) => break,
        }
    }
    (!permits.is_empty()).then_some(permits)
}

fn spawn_claimed<B: DispatcherBackend>(
    backend: B,
    claimed: Vec<ClaimedRun>,
    permits: Vec<tokio::sync::OwnedSemaphorePermit>,
    tasks: &mut JoinSet<()>,
) {
    let mut permits = permits.into_iter();
    for run in claimed {
        let Some(permit) = permits.next() else {
            break;
        };
        let backend = backend.clone();
        tasks.spawn(async move {
            let _permit = permit;
            if let Err(error) = backend.run_claimed(run).await {
                tracing::warn!(%error, "harness run processing failed");
            }
        });
    }
}

pub(super) async fn drain_tasks(tasks: &mut JoinSet<()>, grace: Duration) {
    if tasks.is_empty() {
        return;
    }
    let deadline = tokio::time::sleep(grace);
    tokio::pin!(deadline);
    while !tasks.is_empty() {
        tokio::select! {
            joined = tasks.join_next() => {
                if joined.is_none() {
                    break;
                }
                log_join(joined);
            }
            () = &mut deadline => {
                tracing::warn!("harness dispatcher shutdown grace elapsed; aborting in-flight runs");
                tasks.abort_all();
                while tasks.join_next().await.is_some() {}
                break;
            }
        }
    }
}

pub(super) fn effective_batch_cap(configured: usize) -> usize {
    let store_cap = usize::try_from(ma_store::harness::CLAIM_BATCH_MAX).unwrap_or(256);
    configured.clamp(1, store_cap)
}

fn log_join(result: Option<Result<(), tokio::task::JoinError>>) {
    if let Some(Err(error)) = result {
        tracing::warn!(%error, "harness run task failed");
    }
}
