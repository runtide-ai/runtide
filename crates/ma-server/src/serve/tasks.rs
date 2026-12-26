// SPDX-License-Identifier: Apache-2.0

//! Structured background task supervision and periodic maintenance loops for
//! the long-running server.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use ma_server::harness::HarnessRuntime;
use ma_store::Store;
use ma_store::idempotency::DEFAULT_IDEMPOTENCY_CLEANUP_BATCH;
use ma_store::kms::Kms;
use ma_store::outbox::{DEFAULT_OUTBOX_BATCH, DEFAULT_OUTBOX_RETENTION_HOURS};
use ma_store::retention::{DEFAULT_RETENTION_BATCH, DEFAULT_TOMBSTONE_MAX_ATTEMPTS};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

const IDEMPOTENCY_CLEANUP_INTERVAL: Duration = Duration::from_secs(300);
const IDEMPOTENCY_CLEANUP_MAX_BATCHES: usize = 20;
const HARNESS_REAPER_INTERVAL: Duration = Duration::from_secs(5);
const OUTBOX_PROCESS_INTERVAL: Duration = Duration::from_secs(2);
const OUTBOX_CLEANUP_INTERVAL: Duration = Duration::from_secs(300);
const OUTBOX_MAX_BATCHES: usize = 20;
const RETENTION_MAX_BATCHES: usize = 10;
const DEPLOYMENT_SCHEDULER_INTERVAL: Duration = Duration::from_secs(15);

/// A tracked background task that finished while the server was running.
#[derive(Debug)]
pub(crate) struct BackgroundTaskExit {
    /// Stable task name.
    pub(crate) name: &'static str,
    /// Join result; panics and normal early returns are both unexpected.
    pub(crate) result: Result<(), tokio::task::JoinError>,
}

impl BackgroundTaskExit {
    /// Converts an unexpected task exit into the server error returned before
    /// remaining infrastructure is torn down.
    pub(crate) fn into_error(self) -> anyhow::Error {
        match self.result {
            Ok(()) => anyhow::anyhow!("background task {} exited unexpectedly", self.name),
            Err(error) if error.is_panic() => {
                anyhow::anyhow!("background task {} panicked: {error}", self.name)
            }
            Err(error) => anyhow::anyhow!("background task {} failed: {error}", self.name),
        }
    }
}

/// Tracks every background task registered with the server supervisor so a
/// premature exit stops the server and shutdown aborts and joins all handles.
/// The harness dispatcher remains explicitly joined by `serve` via
/// `shutdown_harness`.
pub(crate) struct BackgroundTasks {
    shutdown: watch::Receiver<bool>,
    handles: Vec<(&'static str, JoinHandle<()>)>,
}

impl BackgroundTasks {
    pub(crate) fn new(shutdown: watch::Receiver<bool>) -> Self {
        Self {
            shutdown,
            handles: Vec::new(),
        }
    }

    /// Spawns a future and tracks its handle under `name`.
    pub(crate) fn spawn<F>(&mut self, name: &'static str, future: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.handles.push((name, tokio::spawn(future)));
    }

    /// Resolves when any tracked task finishes during normal server operation.
    ///
    /// Tracks finished handles out of the set so shutdown only aborts and
    /// joins tasks that are still running.
    pub(crate) async fn next_exit(&mut self) -> BackgroundTaskExit {
        std::future::poll_fn(|cx| {
            for index in 0..self.handles.len() {
                let (_, handle) = &mut self.handles[index];
                if let Poll::Ready(result) = Pin::new(handle).poll(cx) {
                    let (name, _) = self.handles.swap_remove(index);
                    return Poll::Ready(BackgroundTaskExit { name, result });
                }
            }
            Poll::Pending
        })
        .await
    }

    /// Spawns a shutdown-aware periodic loop with `MissedTickBehavior::Delay`.
    pub(crate) fn spawn_periodic<F, Fut>(
        &mut self,
        name: &'static str,
        interval: Duration,
        mut tick: F,
    ) where
        F: FnMut() -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let mut shutdown = self.shutdown.clone();
        self.spawn(name, async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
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
                    _ = ticker.tick() => {
                        tick().await;
                    }
                }
            }
        });
    }

    /// Aborts every tracked background task and joins it, logging panics.
    pub(crate) async fn shutdown_all(self) {
        for (_, handle) in &self.handles {
            handle.abort();
        }
        for (name, handle) in self.handles {
            if let Err(error) = handle.await {
                if error.is_panic() {
                    tracing::error!(task = name, %error, "background task panicked");
                } else if !error.is_cancelled() {
                    tracing::warn!(task = name, %error, "background task join failed");
                }
            }
        }
    }
}

/// Spawns idempotency cleanup, outbox processing, retention sweeps, and
/// deployment scheduling on `tasks`.
pub(super) fn spawn_maintenance_workers(
    tasks: &mut BackgroundTasks,
    store: &Store,
    kms: Arc<dyn Kms>,
    retention_interval: Duration,
    shutdown: &watch::Receiver<bool>,
) {
    let idem_store = store.clone();
    tasks.spawn_periodic(
        "idempotency_cleanup",
        IDEMPOTENCY_CLEANUP_INTERVAL,
        move || {
            let store = idem_store.clone();
            async move { run_idempotency_cleanup_tick(&store).await }
        },
    );

    let outbox_store = store.clone();
    let outbox_worker_id = format!("outbox-{}", uuid::Uuid::now_v7().simple());
    let outbox_shutdown = shutdown.clone();
    tasks.spawn("outbox_worker", async move {
        run_outbox_worker(outbox_store, outbox_worker_id, outbox_shutdown).await;
    });

    let retention_store = store.clone();
    tasks.spawn_periodic("retention_worker", retention_interval, move || {
        let store = retention_store.clone();
        async move { run_retention_tick(&store).await }
    });

    let scheduler_store = store.clone();
    tasks.spawn_periodic(
        "deployment_scheduler",
        DEPLOYMENT_SCHEDULER_INTERVAL,
        move || {
            let store = scheduler_store.clone();
            let kms = Arc::clone(&kms);
            async move { run_deployment_scheduler_tick(&store, kms.as_ref()).await }
        },
    );
}

/// Subscribes to session notifications (forwarding workspace wakeups) and
/// spawns the expired-run / expired-stopping-work reaper under `tasks`.
pub(super) async fn spawn_harness_support_workers(
    tasks: &mut BackgroundTasks,
    runtime: &HarnessRuntime,
    background_store: &Store,
    workspace_tx: &mpsc::Sender<Option<String>>,
    shutdown: &watch::Receiver<bool>,
) -> bool {
    let notifications_active = if let Ok(mut events) = runtime.store_subscribe().await {
        let mut notification_shutdown = shutdown.clone();
        let notification_tx = workspace_tx.clone();
        tasks.spawn("session_notifications", async move {
            loop {
                tokio::select! {
                    changed = notification_shutdown.changed() => {
                        if changed.is_err() || *notification_shutdown.borrow() {
                            break;
                        }
                    }
                    event = events.recv() => match event {
                        Ok(notice) => {
                            let _ = notification_tx.try_send(notice.workspace_id);
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                            let _ = notification_tx.try_send(None);
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    }
                }
            }
        });
        true
    } else {
        tracing::warn!("failed to subscribe to session notifications; using polling only");
        false
    };

    let reaper_runtime = runtime.clone();
    let reaper_tx = workspace_tx.clone();
    let work_reaper_store = background_store.clone();
    tasks.spawn_periodic("harness_reaper", HARNESS_REAPER_INTERVAL, move || {
        let runtime = reaper_runtime.clone();
        let tx = reaper_tx.clone();
        let store = work_reaper_store.clone();
        async move {
            match runtime.reap_expired_worker_runs(None).await {
                Ok(0) => {}
                Ok(_) => drop(tx.try_send(None)),
                Err(error) => tracing::warn!(error = %error, "harness recovery reaper failed"),
            }
            let batch = ma_store::work::DEFAULT_EXPIRED_STOPPING_BATCH;
            match store.reap_expired_stopping_work(batch).await {
                Ok(0) => {}
                Ok(_) => drop(tx.try_send(None)),
                Err(error) => {
                    tracing::warn!(error = %error, "expired stopping work reaper failed");
                }
            }
        }
    });

    notifications_active
}

async fn run_idempotency_cleanup_tick(store: &Store) {
    for _ in 0..IDEMPOTENCY_CLEANUP_MAX_BATCHES {
        match store
            .delete_expired_idempotency(DEFAULT_IDEMPOTENCY_CLEANUP_BATCH)
            .await
        {
            Ok(0) => break,
            Ok(_) => {}
            Err(error) => {
                tracing::warn!(error = %error, "idempotency cleanup failed");
                break;
            }
        }
    }
}

async fn run_outbox_worker(store: Store, worker_id: String, mut shutdown: watch::Receiver<bool>) {
    let mut process_interval = tokio::time::interval(OUTBOX_PROCESS_INTERVAL);
    process_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut cleanup_interval = tokio::time::interval(OUTBOX_CLEANUP_INTERVAL);
    cleanup_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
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
            _ = process_interval.tick() => {
                for _ in 0..OUTBOX_MAX_BATCHES {
                    match store
                        .process_event_outbox_batch(&worker_id, DEFAULT_OUTBOX_BATCH)
                        .await
                    {
                        Ok(batch) => {
                            let batch_size =
                                u64::try_from(DEFAULT_OUTBOX_BATCH).unwrap_or(u64::MAX);
                            if batch.claimed == 0 || batch.claimed < batch_size {
                                break;
                            }
                        }
                        Err(error) => {
                            tracing::warn!(error = %error, "event outbox processing failed");
                            break;
                        }
                    }
                }
            }
            _ = cleanup_interval.tick() => {
                for _ in 0..OUTBOX_MAX_BATCHES {
                    match store
                        .cleanup_processed_event_outbox(
                            DEFAULT_OUTBOX_RETENTION_HOURS,
                            DEFAULT_OUTBOX_BATCH,
                        )
                        .await
                    {
                        Ok(0) => break,
                        Ok(_) => {}
                        Err(error) => {
                            tracing::warn!(error = %error, "event outbox cleanup failed");
                            break;
                        }
                    }
                }
            }
        }
    }
}

async fn run_retention_tick(store: &Store) {
    for _ in 0..RETENTION_MAX_BATCHES {
        let sweep = match store.sweep_retention(DEFAULT_RETENTION_BATCH).await {
            Ok(result) => result,
            Err(error) => {
                tracing::warn!(error = %error, "retention sweep failed");
                break;
            }
        };
        let tombstones = match store
            .process_deletion_tombstones(DEFAULT_RETENTION_BATCH, DEFAULT_TOMBSTONE_MAX_ATTEMPTS)
            .await
        {
            Ok(result) => result,
            Err(error) => {
                tracing::warn!(error = %error, "deletion tombstone processing failed");
                break;
            }
        };
        if sweep.is_empty() && tombstones.claimed == 0 {
            break;
        }
    }
}

async fn run_deployment_scheduler_tick(store: &Store, kms: &dyn Kms) {
    match ma_server::deployment_scheduler::run_deployment_scheduler_tick(
        store,
        kms,
        time::OffsetDateTime::now_utc(),
    )
    .await
    {
        Ok(summary) if summary.fired > 0 || summary.failed > 0 || summary.swept > 0 => {
            tracing::info!(
                scanned = summary.scanned,
                fired = summary.fired,
                failed = summary.failed,
                auto_paused = summary.auto_paused,
                swept = summary.swept,
                "deployment scheduler tick completed"
            );
        }
        Ok(_) => {}
        Err(error) => {
            tracing::warn!(error = %error, "deployment scheduler tick failed");
        }
    }
}
