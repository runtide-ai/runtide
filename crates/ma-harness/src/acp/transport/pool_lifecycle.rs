// SPDX-License-Identifier: Apache-2.0

//! Pool slot reservations and process shutdown/routing cleanup.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use super::AcpTransportError;
use super::StdioAcpConfig;
use super::pool_process::{PendingResponse, ProcessEntry, SessionInbound, lock};
use super::pool_state::{PoolInner, PoolKey, PoolState};

/// Reservation for one process capacity slot until it becomes an active session.
pub(super) struct Reservation {
    inner: Arc<PoolInner>,
    process_id: u64,
    armed: bool,
}

impl Reservation {
    pub(super) fn new(inner: Arc<PoolInner>, process_id: u64) -> Self {
        Self {
            inner,
            process_id,
            armed: true,
        }
    }

    pub(super) fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut retired = None;
        {
            let mut state = lock(&self.inner.state);
            let Some(entry) = state.processes.get(&self.process_id).cloned() else {
                return;
            };
            let mut runtime = lock(&entry.runtime);
            if !runtime.ready {
                drop(runtime);
                retired = state.processes.remove(&self.process_id);
                state
                    .bindings
                    .retain(|_, binding| binding.process_id != self.process_id);
            } else {
                runtime.reservations = runtime.reservations.saturating_sub(1);
                runtime.used_slots = runtime.used_slots.saturating_sub(1);
                if runtime.used_slots == 0 {
                    runtime.last_activity = tokio::time::Instant::now();
                }
            }
        }
        if let Some(entry) = retired {
            shutdown_entry_sync(
                &entry,
                AcpTransportError::terminal("ACP session setup cancelled"),
            );
        }
        self.inner.notify.notify_waiters();
    }
}

pub(super) async fn shutdown_entry(entry: &Arc<ProcessEntry>, error: AcpTransportError) {
    drain_entry(entry, error);
    let child = {
        let mut guard = lock(&entry.child);
        guard.take()
    };
    if let Some(mut child) = child {
        let _ = child.kill().await;
    }
    lock(&entry.pump_tasks).clear();
}

fn shutdown_entry_sync(entry: &Arc<ProcessEntry>, error: AcpTransportError) {
    drain_entry(entry, error);
    let child = {
        let mut guard = lock(&entry.child);
        guard.take()
    };
    if let Some(mut child) = child {
        let _ = child.start_kill();
    }
    lock(&entry.pump_tasks).clear();
}

fn drain_entry(entry: &Arc<ProcessEntry>, error: AcpTransportError) {
    entry.alive.store(false, Ordering::SeqCst);
    let (active, pending) = {
        let mut runtime = lock(&entry.runtime);
        runtime.ready = false;
        (
            std::mem::take(&mut runtime.active),
            std::mem::take(&mut runtime.pending),
        )
    };
    for (_, sender) in active {
        let _ = sender.send(SessionInbound::Error(error.clone()));
    }
    for (_, pending) in pending {
        if let PendingResponse::Setup(sender) = pending {
            let _ = sender.send(Err(error.clone()));
        }
    }
    if let Some(task) = lock(&entry.stderr_task).take() {
        task.abort();
    }
}

pub(super) fn find_ready_process(
    state: &PoolState,
    key: &PoolKey,
    config: &StdioAcpConfig,
) -> Option<Arc<ProcessEntry>> {
    let mut candidates: Vec<Arc<ProcessEntry>> = state
        .processes
        .values()
        .filter(|entry| entry.key == *key && entry.alive.load(Ordering::SeqCst))
        .cloned()
        .collect();
    candidates.sort_by_key(|entry| entry.id);
    candidates.into_iter().find(|entry| {
        let runtime = lock(&entry.runtime);
        runtime.ready && runtime.used_slots < config.max_sessions_per_process
    })
}

pub(super) enum EvictOutcome {
    Stale,
    Evicted,
    None,
}

pub(super) fn evict_binding(
    state: &mut PoolState,
    key: &(PoolKey, String),
    idle_since: tokio::time::Instant,
) {
    let Some(binding) = state.bindings.remove(key) else {
        return;
    };
    if let Some(entry) = state.processes.get(&binding.process_id).cloned() {
        let mut runtime = lock(&entry.runtime);
        runtime.used_slots = runtime.used_slots.saturating_sub(1);
        if runtime.used_slots == 0 {
            runtime.last_activity = idle_since;
        }
    }
}

pub(super) fn is_expired_idle(
    entry: &Arc<ProcessEntry>,
    now: tokio::time::Instant,
    ttl: Duration,
) -> bool {
    let runtime = lock(&entry.runtime);
    entry.alive.load(Ordering::SeqCst)
        && runtime.ready
        && runtime.used_slots == 0
        && now.duration_since(runtime.last_activity) >= ttl
}

pub(super) fn evict_lru_binding(
    state: &mut PoolState,
    key: &PoolKey,
    now: tokio::time::Instant,
) -> EvictOutcome {
    let mut stale = None;
    let mut victim: Option<((PoolKey, String), tokio::time::Instant)> = None;
    for (binding_key, binding) in &state.bindings {
        if binding_key.0 != *key {
            continue;
        }
        let live = state
            .processes
            .get(&binding.process_id)
            .is_some_and(|entry| entry.alive.load(Ordering::SeqCst));
        if !live {
            stale = Some(binding_key.clone());
            break;
        }
        if victim
            .as_ref()
            .is_none_or(|(_, last)| binding.last_used < *last)
        {
            victim = Some((binding_key.clone(), binding.last_used));
        }
    }
    if let Some(binding_key) = stale {
        state.bindings.remove(&binding_key);
        return EvictOutcome::Stale;
    }
    if let Some((binding_key, _)) = victim {
        evict_binding(state, &binding_key, now);
        return EvictOutcome::Evicted;
    }
    EvictOutcome::None
}
