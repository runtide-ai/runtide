// SPDX-License-Identifier: Apache-2.0

//! Shared session-token claim fence liveness monitoring for SSE streams.
//!
//! All local SSE connections that use the same claim fence share one watch
//! channel. A single background monitor polls fences in one batched query per
//! workspace on a fixed interval and flips every affected watch to `false`
//! when a fence is revoked, expires, or its liveness query fails.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ma_store::work::SessionFence;
use ma_store::{Store, StoreError};
use tokio::sync::watch;
use tokio::time::MissedTickBehavior;

const FENCE_CHECK_INTERVAL: Duration = Duration::from_secs(1);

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

struct FenceWatch {
    alive: watch::Sender<bool>,
}

/// Registry and lazily started monitor for shared claim-fence watches.
pub(crate) struct FenceMonitor {
    store: Store,
    started: tokio::sync::OnceCell<()>,
    fences: Arc<Mutex<HashMap<FenceKey, Arc<FenceWatch>>>>,
}

impl FenceMonitor {
    /// Creates a lazy fence monitor backed by `store`.
    pub(crate) fn new(store: Store) -> Self {
        Self {
            store,
            started: tokio::sync::OnceCell::new(),
            fences: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    async fn ensure_started(&self) -> Result<(), StoreError> {
        self.started
            .get_or_try_init(|| async {
                let fences = Arc::clone(&self.fences);
                let store = self.store.clone();
                tokio::spawn(async move {
                    run_fence_monitor(store, fences).await;
                });
                Ok::<(), StoreError>(())
            })
            .await
            .map(|_| ())
    }

    /// Subscribes to shared liveness for one session-token claim fence.
    ///
    /// A dead or unobserved watch is never reused: a fresh live watch is
    /// installed instead.
    pub(crate) async fn watch(
        &self,
        fence: &SessionFence,
    ) -> Result<watch::Receiver<bool>, StoreError> {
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

async fn check_fences(
    store: &Store,
    workspace_id: &str,
    keys: &[&FenceKey],
) -> Result<Vec<bool>, StoreError> {
    let fences: Vec<SessionFence> = keys.iter().map(|key| key.to_session_fence()).collect();
    store
        .check_session_fences_batch(workspace_id, &fences)
        .await
}

async fn run_fence_monitor(store: Store, fences: Arc<Mutex<HashMap<FenceKey, Arc<FenceWatch>>>>) {
    let mut tick = tokio::time::interval_at(
        tokio::time::Instant::now() + FENCE_CHECK_INTERVAL,
        FENCE_CHECK_INTERVAL,
    );
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let entries: Vec<(FenceKey, Arc<FenceWatch>)> = {
            let Ok(mut map) = fences.lock() else {
                return;
            };
            map.retain(|_, watch| watch.alive.receiver_count() > 0);
            map.iter()
                .map(|(key, watch)| (key.clone(), Arc::clone(watch)))
                .collect()
        };
        if entries.is_empty() {
            continue;
        }
        let mut groups: HashMap<&str, Vec<usize>> = HashMap::new();
        for (index, (key, _)) in entries.iter().enumerate() {
            groups
                .entry(key.workspace_id.as_str())
                .or_default()
                .push(index);
        }
        for (workspace_id, indices) in groups {
            let keys: Vec<&FenceKey> = indices.iter().map(|index| &entries[*index].0).collect();
            match check_fences(&store, workspace_id, &keys).await {
                Ok(results) => {
                    for (position, index) in indices.iter().enumerate() {
                        if !results.get(position).copied().unwrap_or(false) {
                            entries[*index].1.alive.send_replace(false);
                        }
                    }
                }
                Err(error) => {
                    // Match the per-connection fence check: a failed liveness
                    // query closes the session-token stream.
                    tracing::warn!(
                        workspace_id = %workspace_id,
                        %error,
                        "session fence liveness query failed"
                    );
                    for index in indices {
                        entries[index].1.alive.send_replace(false);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
impl FenceMonitor {
    pub(crate) fn force_dead_for_test(&self, fence: &SessionFence) {
        let key = FenceKey::from(fence);
        if let Ok(map) = self.fences.lock()
            && let Some(watch) = map.get(&key)
        {
            watch.alive.send_replace(false);
        }
    }
}
