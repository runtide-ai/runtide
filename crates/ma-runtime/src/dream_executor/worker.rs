// SPDX-License-Identifier: Apache-2.0

//! Shutdown-aware background worker loop for dream execution.

use std::sync::Arc;
use std::time::Duration;

use ma_harness::provider::ModelRouteResolver;
use ma_store::Store;
use time::OffsetDateTime;
use tokio::sync::watch;

use super::{DreamExecutor, DreamExecutorSettings};
use crate::isolation::IsolationGuard;

const DREAM_EXECUTOR_INTERVAL: Duration = Duration::from_secs(5);

/// Runs the dream executor worker until shutdown is signaled.
pub async fn run_worker(
    store: Store,
    resolver: Arc<dyn ModelRouteResolver>,
    settings: DreamExecutorSettings,
    isolation: Arc<IsolationGuard>,
    mut shutdown: watch::Receiver<bool>,
) {
    let owner = format!("dream-executor-{}", uuid::Uuid::now_v7().simple());
    let executor = DreamExecutor::new(store, resolver, owner, settings, isolation);
    let mut interval = tokio::time::interval(DREAM_EXECUTOR_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        if *shutdown.borrow() {
            break;
        }
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            _ = interval.tick() => {
                match executor.run_tick(OffsetDateTime::now_utc()).await {
                    Ok(summary) if summary.claimed > 0 || summary.errors > 0 => {
                        tracing::info!(
                            claimed = summary.claimed,
                            completed = summary.completed,
                            failed = summary.failed,
                            abandoned = summary.abandoned,
                            errors = summary.errors,
                            "dream executor tick completed"
                        );
                    }
                    Ok(_) => {}
                    Err(error) => tracing::warn!(error = %error, "dream executor tick failed"),
                }
            }
        }
    }
}
