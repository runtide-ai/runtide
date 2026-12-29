// SPDX-License-Identifier: Apache-2.0

//! Shared session-token claim fence liveness monitoring for SSE streams.
//!
//! All local SSE connections that use the same claim fence share one watch
//! channel. A single background monitor polls fences on a fixed interval,
//! evaluating active workspaces in bounded cross-workspace batches (falling
//! back to scoped per-workspace checks under forced workspace RLS), and flips
//! every affected watch to `false` when a fence is revoked, expires, or its
//! liveness query fails.

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ma_store::sessions::fence_probe::{
    FENCE_PROBE_MAX_WORKSPACES_PER_BATCH, MultiWorkspaceFenceProbe, WorkspaceFenceProbe,
};
use ma_store::work::SessionFence;
use ma_store::{Store, StoreError};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;

const FENCE_CHECK_INTERVAL: Duration = Duration::from_secs(1);

const PROBE_MODE_UNKNOWN: u8 = 0;
const PROBE_MODE_BATCHED: u8 = 1;
const PROBE_MODE_SCOPED: u8 = 2;

/// Shared slot holding the server shutdown watch once wired by the runtime.
#[derive(Debug, Clone, Default)]
pub struct ShutdownSlot {
    receiver: Arc<Mutex<Option<watch::Receiver<bool>>>>,
}

impl ShutdownSlot {
    /// Creates an unwired shutdown slot.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Installs the server shutdown receiver.
    pub fn install(&self, receiver: watch::Receiver<bool>) {
        if let Ok(mut slot) = self.receiver.lock() {
            *slot = Some(receiver);
        }
    }

    /// Returns a clone of the installed shutdown receiver, if any.
    #[must_use]
    pub fn receiver(&self) -> Option<watch::Receiver<bool>> {
        self.receiver
            .lock()
            .ok()
            .and_then(|slot| slot.as_ref().cloned())
    }
}

/// Resolves once shutdown is signaled or its sender is dropped; never resolves
/// when the task is unwired from a shutdown channel.
pub async fn wait_for_shutdown(shutdown: &mut Option<watch::Receiver<bool>>) {
    let Some(receiver) = shutdown.as_mut() else {
        std::future::pending::<()>().await;
        return;
    };
    loop {
        if *receiver.borrow() {
            return;
        }
        if receiver.changed().await.is_err() {
            return;
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct FenceKey {
    workspace_id: String,
    session_id: String,
    work_id: String,
    token_id: String,
    claim_generation: i64,
}

impl From<&SessionFence> for FenceKey {
    fn from(fence: &SessionFence) -> Self {
        Self {
            workspace_id: fence.workspace_id.clone(),
            session_id: fence.session_id.clone(),
            work_id: fence.work_id.clone(),
            token_id: fence.token_id.clone(),
            claim_generation: fence.claim_generation,
        }
    }
}

impl FenceKey {
    fn to_session_fence(&self) -> SessionFence {
        SessionFence {
            workspace_id: self.workspace_id.clone(),
            session_id: self.session_id.clone(),
            work_id: self.work_id.clone(),
            token_id: self.token_id.clone(),
            claim_generation: self.claim_generation,
        }
    }
}

#[derive(Debug)]
struct FenceWatch {
    alive: watch::Sender<bool>,
}

type FenceRegistry = Arc<Mutex<HashMap<FenceKey, Arc<FenceWatch>>>>;

/// Registry and lazily started monitor for shared claim-fence watches.
#[derive(Debug)]
pub struct FenceMonitor {
    store: Store,
    started: tokio::sync::OnceCell<()>,
    fences: FenceRegistry,
    shutdown: ShutdownSlot,
    monitor: Mutex<Option<JoinHandle<()>>>,
}

impl FenceMonitor {
    /// Creates a lazy fence monitor backed by `store`.
    #[must_use]
    pub fn new(store: Store, shutdown: ShutdownSlot) -> Self {
        Self {
            store,
            started: tokio::sync::OnceCell::new(),
            fences: Arc::new(Mutex::new(HashMap::new())),
            shutdown,
            monitor: Mutex::new(None),
        }
    }

    async fn ensure_started(&self) -> Result<(), StoreError> {
        self.started
            .get_or_try_init(|| async {
                let fences = Arc::clone(&self.fences);
                let store = self.store.clone();
                let shutdown = self.shutdown.receiver();
                let handle = tokio::spawn(run_fence_monitor(store, fences, shutdown));
                if let Ok(mut slot) = self.monitor.lock() {
                    *slot = Some(handle);
                }
                Ok::<(), StoreError>(())
            })
            .await
            .map(|_| ())
    }

    /// Takes the spawned monitor handle; intended for lifecycle tests.
    #[doc(hidden)]
    pub fn take_monitor_handle_for_test(&self) -> Option<JoinHandle<()>> {
        self.monitor.lock().ok().and_then(|mut slot| slot.take())
    }

    /// Marks one watched fence dead; intended for liveness tests.
    #[doc(hidden)]
    pub fn force_dead_for_test(&self, fence: &SessionFence) {
        let key = FenceKey::from(fence);
        if let Ok(map) = self.fences.lock()
            && let Some(watch) = map.get(&key)
        {
            watch.alive.send_replace(false);
        }
    }

    /// Subscribes to shared liveness for one session-token claim fence.
    ///
    /// A dead or unobserved watch is never reused: a fresh live watch is
    /// installed instead.
    pub async fn watch(&self, fence: &SessionFence) -> Result<watch::Receiver<bool>, StoreError> {
        self.ensure_started().await?;
        let key = FenceKey::from(fence);
        let mut map = self
            .fences
            .lock()
            .map_err(|_| StoreError::Invalid("session fence registry unavailable".to_owned()))?;
        if let Some(existing) = map.get(&key)
            && existing.alive.receiver_count() > 0
            && *existing.alive.borrow()
        {
            return Ok(existing.alive.subscribe());
        }
        let (alive, receiver) = watch::channel(true);
        map.insert(key, Arc::new(FenceWatch { alive }));
        Ok(receiver)
    }
}

impl Drop for FenceMonitor {
    fn drop(&mut self) {
        if let Ok(mut slot) = self.monitor.lock()
            && let Some(handle) = slot.take()
        {
            handle.abort();
        }
    }
}

struct FenceProbeRequest {
    workspace_id: String,
    fences: Vec<SessionFence>,
}

enum FenceProbeOutcome {
    Alive(Vec<bool>),
    Failed(Arc<StoreError>),
}

trait FenceTicks: Send {
    async fn next_tick(&mut self);
}

struct IntervalTicks {
    interval: tokio::time::Interval,
}

impl IntervalTicks {
    fn new() -> Self {
        let mut interval = tokio::time::interval_at(
            tokio::time::Instant::now() + FENCE_CHECK_INTERVAL,
            FENCE_CHECK_INTERVAL,
        );
        interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
        Self { interval }
    }
}

impl FenceTicks for IntervalTicks {
    async fn next_tick(&mut self) {
        self.interval.tick().await;
    }
}

async fn check_scoped_workspace(store: &Store, request: &FenceProbeRequest) -> FenceProbeOutcome {
    match store
        .check_session_fences_batch(&request.workspace_id, &request.fences)
        .await
    {
        Ok(alive) => FenceProbeOutcome::Alive(alive),
        Err(error) => FenceProbeOutcome::Failed(Arc::new(error)),
    }
}

async fn check_fences(
    store: &Store,
    requests: Vec<FenceProbeRequest>,
    mode: &AtomicU8,
) -> Vec<FenceProbeOutcome> {
    let mut outcomes = Vec::with_capacity(requests.len());
    for chunk in requests.chunks(FENCE_PROBE_MAX_WORKSPACES_PER_BATCH) {
        if chunk.len() == 1 {
            outcomes.push(check_scoped_workspace(store, &chunk[0]).await);
            continue;
        }
        if mode.load(Ordering::Relaxed) == PROBE_MODE_SCOPED {
            for request in chunk {
                outcomes.push(check_scoped_workspace(store, request).await);
            }
            continue;
        }
        let probes: Vec<WorkspaceFenceProbe<'_>> = chunk
            .iter()
            .map(|request| WorkspaceFenceProbe {
                workspace_id: request.workspace_id.as_str(),
                fences: &request.fences,
            })
            .collect();
        match store.check_session_fences_multi_workspace(&probes).await {
            Ok(MultiWorkspaceFenceProbe::Checked(alive_by_workspace)) => {
                if mode.load(Ordering::Relaxed) == PROBE_MODE_UNKNOWN {
                    mode.store(PROBE_MODE_BATCHED, Ordering::Relaxed);
                }
                for alive in alive_by_workspace {
                    outcomes.push(FenceProbeOutcome::Alive(alive));
                }
            }
            Ok(MultiWorkspaceFenceProbe::RlsScoped) => {
                mode.store(PROBE_MODE_SCOPED, Ordering::Relaxed);
                for request in chunk {
                    outcomes.push(check_scoped_workspace(store, request).await);
                }
            }
            Err(error) => {
                let error = Arc::new(error);
                for _request in chunk {
                    outcomes.push(FenceProbeOutcome::Failed(Arc::clone(&error)));
                }
            }
        }
    }
    outcomes
}

async fn run_fence_tick<F, Fut>(
    fences: &FenceRegistry,
    shutdown: &mut Option<watch::Receiver<bool>>,
    probe: &mut F,
) -> bool
where
    F: FnMut(Vec<FenceProbeRequest>) -> Fut,
    Fut: Future<Output = Vec<FenceProbeOutcome>>,
{
    let entries: Vec<(FenceKey, Arc<FenceWatch>)> = {
        let Ok(mut map) = fences.lock() else {
            return false;
        };
        map.retain(|_, watch| watch.alive.receiver_count() > 0);
        map.iter()
            .map(|(key, watch)| (key.clone(), Arc::clone(watch)))
            .collect()
    };
    if entries.is_empty() {
        return true;
    }
    let mut workspace_indices: HashMap<&str, Vec<usize>> = HashMap::new();
    for (index, (key, _)) in entries.iter().enumerate() {
        workspace_indices
            .entry(key.workspace_id.as_str())
            .or_default()
            .push(index);
    }
    let groups: Vec<(String, Vec<usize>)> = workspace_indices
        .into_iter()
        .map(|(workspace_id, indices)| (workspace_id.to_owned(), indices))
        .collect();
    let requests: Vec<FenceProbeRequest> = groups
        .iter()
        .map(|(workspace_id, indices)| FenceProbeRequest {
            workspace_id: workspace_id.clone(),
            fences: indices
                .iter()
                .map(|index| entries[*index].0.to_session_fence())
                .collect(),
        })
        .collect();
    let outcomes = tokio::select! {
        () = wait_for_shutdown(shutdown) => return false,
        outcomes = probe(requests) => outcomes,
    };
    for ((workspace_id, indices), outcome) in groups.into_iter().zip(outcomes) {
        match outcome {
            FenceProbeOutcome::Alive(results) => {
                for (position, index) in indices.iter().enumerate() {
                    if !results.get(position).copied().unwrap_or(false) {
                        entries[*index].1.alive.send_replace(false);
                    }
                }
            }
            FenceProbeOutcome::Failed(error) => {
                // Match the per-connection fence check: a failed liveness
                // query closes the session-token stream.
                tracing::warn!(
                    workspace_id = %workspace_id,
                    error = %error.as_ref(),
                    "session fence liveness query failed"
                );
                for index in indices {
                    entries[index].1.alive.send_replace(false);
                }
            }
        }
    }
    true
}

async fn run_fence_monitor_with<T, F, Fut>(
    fences: FenceRegistry,
    mut shutdown: Option<watch::Receiver<bool>>,
    mut ticks: T,
    mut probe: F,
) where
    T: FenceTicks,
    F: FnMut(Vec<FenceProbeRequest>) -> Fut,
    Fut: Future<Output = Vec<FenceProbeOutcome>> + Send,
{
    loop {
        tokio::select! {
            () = wait_for_shutdown(&mut shutdown) => return,
            () = ticks.next_tick() => {}
        }
        if !run_fence_tick(&fences, &mut shutdown, &mut probe).await {
            return;
        }
    }
}

async fn run_fence_monitor(
    store: Store,
    fences: FenceRegistry,
    shutdown: Option<watch::Receiver<bool>>,
) {
    let mode = Arc::new(AtomicU8::new(PROBE_MODE_UNKNOWN));
    let probe = move |requests: Vec<FenceProbeRequest>| {
        let store = store.clone();
        let mode = Arc::clone(&mode);
        async move { check_fences(&store, requests, &mode).await }
    };
    run_fence_monitor_with(fences, shutdown, IntervalTicks::new(), probe).await;
}

#[cfg(test)]
mod tests;
