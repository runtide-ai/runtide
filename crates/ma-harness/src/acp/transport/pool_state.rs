// SPDX-License-Identifier: Apache-2.0

//! Pool isolation keys, capacity accounting, idle reaping, and process lifecycle.

use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, HashMap};
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use tokio::sync::Notify;

use super::pool_lifecycle::{
    EvictOutcome, evict_binding, evict_lru_binding, find_ready_process, is_expired_idle,
    shutdown_entry,
};
use super::pool_process::{ProcessEntry, lock};
use super::{AbortOnDrop, AcpTransportError, StdioAcpConfig};
use crate::acp::protocol::RequestId;
use crate::acp::standard::AcpPermissionMode;

const REAPER_INTERVAL: Duration = Duration::from_secs(1);

/// Isolation key for persistent ACP processes and session bindings.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(super) struct PoolKey {
    pub(super) workspace: Option<String>,
    pub(super) driver_id: String,
    pub(super) driver_version: i32,
    pub(super) command: String,
    pub(super) args: Vec<String>,
    pub(super) cwd: String,
    pub(super) env_digest: u64,
    pub(super) permission_mode: u8,
}

#[derive(Clone)]
pub(super) struct Binding {
    pub(super) process_id: u64,
    acp_session_id: String,
    pub(super) last_used: tokio::time::Instant,
    pub(super) model: Option<String>,
}

/// Shared pool state protected by one short-lived mutex.
pub(super) struct PoolState {
    pub(super) next_process_id: u64,
    pub(super) processes: HashMap<u64, Arc<ProcessEntry>>,
    pub(super) bindings: HashMap<(PoolKey, String), Binding>,
}

/// Pool-wide state shared by transport clones and pump tasks.
pub(super) struct PoolInner {
    pub(super) config: StdioAcpConfig,
    driver_id: String,
    driver_version: i32,
    pub(super) state: Mutex<PoolState>,
    pub(super) notify: Notify,
    spawn_locks: Mutex<HashMap<PoolKey, Weak<tokio::sync::Mutex<()>>>>,
    shutdown_epoch: AtomicU64,
    shutting_down: AtomicBool,
    reaper: Mutex<Option<AbortOnDrop>>,
}

/// Completion metadata used to finalize one pooled prompt stream.
pub(super) struct SessionCompletion<'a> {
    pub(super) process_id: u64,
    pub(super) acp_session_id: &'a str,
    pub(super) prompt_id: &'a RequestId,
    pub(super) key: &'a PoolKey,
    pub(super) runde_session_id: &'a str,
    pub(super) model: Option<&'a str>,
    pub(super) reusable: bool,
}

impl PoolInner {
    pub(super) fn new(driver_id: String, driver_version: i32, config: StdioAcpConfig) -> Self {
        Self {
            config,
            driver_id,
            driver_version,
            state: Mutex::new(PoolState {
                next_process_id: 0,
                processes: HashMap::new(),
                bindings: HashMap::new(),
            }),
            notify: Notify::new(),
            spawn_locks: Mutex::new(HashMap::new()),
            shutdown_epoch: AtomicU64::new(0),
            shutting_down: AtomicBool::new(false),
            reaper: Mutex::new(None),
        }
    }

    pub(super) fn pool_key(&self, workspace_id: &str) -> PoolKey {
        PoolKey {
            workspace: if self.config.shared_trusted_execution_domain {
                None
            } else {
                Some(workspace_id.to_owned())
            },
            driver_id: self.driver_id.clone(),
            driver_version: self.driver_version,
            command: self.config.command.clone(),
            args: self.config.args.clone(),
            cwd: self.config.cwd.clone(),
            env_digest: env_digest(&self.config.env),
            permission_mode: permission_mode_code(self.config.permission_mode),
        }
    }

    pub(super) fn shutdown_epoch(&self) -> u64 {
        self.shutdown_epoch.load(Ordering::SeqCst)
    }

    pub(super) fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::SeqCst)
    }

    /// Returns the per-key spawn mutex so different pool keys can spawn concurrently.
    pub(super) fn key_spawn_lock(&self, key: &PoolKey) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = lock(&self.spawn_locks);
        locks.retain(|_, weak| weak.strong_count() > 0);
        if let Some(lock) = locks.get(key).and_then(Weak::upgrade) {
            return lock;
        }
        let lock = Arc::new(tokio::sync::Mutex::new(()));
        locks.insert(key.clone(), Arc::downgrade(&lock));
        lock
    }

    pub(super) fn ensure_reaper(self: &Arc<Self>) {
        let mut slot = lock(&self.reaper);
        if slot.is_some() {
            return;
        }
        let weak = Arc::downgrade(self);
        let handle = tokio::spawn(async move {
            let mut interval = tokio::time::interval(REAPER_INTERVAL);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            interval.tick().await;
            loop {
                interval.tick().await;
                let Some(inner) = weak.upgrade() else {
                    break;
                };
                inner.reap_idle().await;
            }
        });
        *slot = Some(AbortOnDrop(handle));
    }

    async fn reap_idle(&self) {
        let ttl = Duration::from_secs(self.config.idle_ttl_seconds);
        let now = tokio::time::Instant::now();
        let retired = {
            let mut state = lock(&self.state);
            let expired: Vec<(PoolKey, String, tokio::time::Instant)> = state
                .bindings
                .iter()
                .filter(|(_, binding)| now.duration_since(binding.last_used) >= ttl)
                .map(|(key, binding)| (key.0.clone(), key.1.clone(), binding.last_used))
                .collect();
            let changed = !expired.is_empty();
            for (pool_key, session, idle_since) in &expired {
                evict_binding(
                    &mut state,
                    &(pool_key.clone(), session.clone()),
                    *idle_since,
                );
            }
            let idle_ids: Vec<u64> = state
                .processes
                .iter()
                .filter(|(_, entry)| is_expired_idle(entry, now, ttl))
                .map(|(id, _)| *id)
                .collect();
            let mut retired = Vec::with_capacity(idle_ids.len());
            for id in idle_ids {
                if let Some(entry) = state.processes.remove(&id) {
                    state.bindings.retain(|_, binding| binding.process_id != id);
                    retired.push(entry);
                }
            }
            (changed || !retired.is_empty(), retired)
        };
        if retired.0 {
            self.notify.notify_waiters();
            for entry in retired.1 {
                shutdown_entry(
                    &entry,
                    AcpTransportError::terminal("ACP idle process reaped"),
                )
                .await;
            }
        }
    }

    pub(super) async fn fail_process(&self, process_id: u64, error: AcpTransportError) {
        let entry = {
            let mut state = lock(&self.state);
            let entry = state.processes.remove(&process_id);
            if entry.is_some() {
                state
                    .bindings
                    .retain(|_, binding| binding.process_id != process_id);
            }
            entry
        };
        if let Some(entry) = entry {
            self.notify.notify_waiters();
            shutdown_entry(&entry, error).await;
        }
    }

    pub(super) async fn shutdown(&self) {
        struct ShutdownSignal<'a>(&'a AtomicBool);
        impl Drop for ShutdownSignal<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::SeqCst);
            }
        }
        if let Some(reaper) = lock(&self.reaper).take() {
            reaper.abort();
        }
        let _signal = ShutdownSignal(&self.shutting_down);
        let entries: Vec<Arc<ProcessEntry>> = {
            let mut state = lock(&self.state);
            self.shutting_down.store(true, Ordering::SeqCst);
            self.shutdown_epoch.fetch_add(1, Ordering::SeqCst);
            state.bindings.clear();
            state.processes.drain().map(|(_, entry)| entry).collect()
        };
        self.notify.notify_waiters();
        for entry in entries {
            shutdown_entry(
                &entry,
                AcpTransportError::terminal("ACP transport shut down"),
            )
            .await;
        }
    }

    pub(super) fn finalize_session(
        &self,
        completion: SessionCompletion<'_>,
    ) -> Option<Arc<ProcessEntry>> {
        let now = tokio::time::Instant::now();
        let entry = {
            let mut state = lock(&self.state);
            let entry = state.processes.get(&completion.process_id).cloned()?;
            {
                let mut runtime = lock(&entry.runtime);
                runtime.pending.remove(completion.prompt_id);
                runtime.active.remove(completion.acp_session_id);
                if !completion.reusable {
                    runtime.used_slots = runtime.used_slots.saturating_sub(1);
                }
                if runtime.used_slots == 0 {
                    runtime.last_activity = now;
                }
            }
            if completion.reusable {
                let binding_key = (
                    completion.key.clone(),
                    completion.runde_session_id.to_owned(),
                );
                let replaced = state.bindings.insert(
                    binding_key,
                    Binding {
                        process_id: completion.process_id,
                        acp_session_id: completion.acp_session_id.to_owned(),
                        last_used: now,
                        model: completion.model.map(str::to_owned),
                    },
                );
                if let Some(old) = replaced
                    && (old.process_id != completion.process_id
                        || old.acp_session_id != completion.acp_session_id)
                    && let Some(old_entry) = state.processes.get(&old.process_id).cloned()
                {
                    let mut runtime = lock(&old_entry.runtime);
                    runtime.used_slots = runtime.used_slots.saturating_sub(1);
                    if runtime.used_slots == 0 {
                        runtime.last_activity = now;
                    }
                }
            }
            entry
        };
        self.notify.notify_waiters();
        Some(entry)
    }

    pub(super) fn drop_active_slot(
        &self,
        process_id: u64,
        acp_session_id: &str,
        prompt_id: &RequestId,
    ) {
        let entry = {
            let state = lock(&self.state);
            state.processes.get(&process_id).cloned()
        };
        if let Some(entry) = entry {
            let mut runtime = lock(&entry.runtime);
            runtime.active.remove(acp_session_id);
            runtime.pending.remove(prompt_id);
            runtime.used_slots = runtime.used_slots.saturating_sub(1);
            if runtime.used_slots == 0 {
                runtime.last_activity = tokio::time::Instant::now();
            }
        }
        self.notify.notify_waiters();
    }
}

fn permission_mode_code(mode: AcpPermissionMode) -> u8 {
    match mode {
        AcpPermissionMode::Deny => 0,
        AcpPermissionMode::AllowOnce => 1,
    }
}

fn env_digest(env: &BTreeMap<String, String>) -> u64 {
    let mut hasher = DefaultHasher::new();
    env.len().hash(&mut hasher);
    for (key, value) in env {
        key.hash(&mut hasher);
        value.hash(&mut hasher);
    }
    hasher.finish()
}

pub(super) enum Acquire {
    Reuse {
        entry: Arc<ProcessEntry>,
        acp_session_id: String,
        model: Option<String>,
    },
    New {
        entry: Arc<ProcessEntry>,
    },
    Evicted,
    Spawn,
    Wait,
}

pub(super) fn try_acquire(
    state: &mut PoolState,
    key: &PoolKey,
    session_id: &str,
    model: Option<&str>,
    can_reuse: bool,
    config: &StdioAcpConfig,
    now: tokio::time::Instant,
) -> Acquire {
    if can_reuse
        && let Some(binding) = state
            .bindings
            .get(&(key.clone(), session_id.to_owned()))
            .cloned()
    {
        let binding_key = (key.clone(), session_id.to_owned());
        let live = state
            .processes
            .get(&binding.process_id)
            .filter(|entry| entry.alive.load(Ordering::SeqCst))
            .cloned();
        let ttl = Duration::from_secs(config.idle_ttl_seconds);
        let expired = now.duration_since(binding.last_used) >= ttl;
        if live.is_some() && !expired && binding.model.as_deref() == model {
            state.bindings.remove(&binding_key);
            if let Some(entry) = live {
                let mut runtime = lock(&entry.runtime);
                runtime.reservations += 1;
                runtime.last_activity = now;
                drop(runtime);
                return Acquire::Reuse {
                    entry,
                    acp_session_id: binding.acp_session_id,
                    model: binding.model,
                };
            }
        } else {
            state.bindings.remove(&binding_key);
            if let Some(entry) = live {
                let mut runtime = lock(&entry.runtime);
                runtime.used_slots = runtime.used_slots.saturating_sub(1);
                if runtime.used_slots == 0 {
                    runtime.last_activity = now;
                }
            }
        }
    }

    if let Some(entry) = find_ready_process(state, key, config) {
        let reserved = {
            let mut runtime = lock(&entry.runtime);
            if runtime.ready && runtime.used_slots < config.max_sessions_per_process {
                runtime.used_slots += 1;
                runtime.reservations += 1;
                runtime.last_activity = now;
                true
            } else {
                false
            }
        };
        if reserved {
            return Acquire::New { entry };
        }
    }

    match evict_lru_binding(state, key, now) {
        EvictOutcome::Stale => return Acquire::Evicted,
        EvictOutcome::Evicted => return Acquire::Evicted,
        EvictOutcome::None => {}
    }

    let process_count = state
        .processes
        .values()
        .filter(|entry| entry.key == *key)
        .count();
    if process_count < config.max_processes {
        Acquire::Spawn
    } else {
        Acquire::Wait
    }
}
