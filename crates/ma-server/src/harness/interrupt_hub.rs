// SPDX-License-Identifier: Apache-2.0

//! Event-driven interrupt notification hub with a bounded database fallback.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use ma_store::SessionEventNotice;
use tokio::sync::{broadcast, watch};

/// Database fallback window even while notifications are healthy.
pub(super) const FALLBACK_DB_CHECK_INTERVAL: Duration = Duration::from_secs(5);

/// Tracks active session subscriptions and notification-driven dirty flags.
///
/// One session can be claimed by concurrent runs (for example the primary
/// thread and a child thread), so each session keeps one dirty flag per live
/// subscription and notifications fan out to all of them.
pub(super) struct InterruptHub {
    pub(super) active: Mutex<HashMap<String, Vec<Arc<AtomicBool>>>>,
    listener_ready: AtomicBool,
}

impl InterruptHub {
    pub(super) fn new() -> Self {
        Self {
            active: Mutex::new(HashMap::new()),
            listener_ready: AtomicBool::new(false),
        }
    }

    /// Registers an active session subscription. The returned guard unregisters
    /// only its own entry on drop.
    pub(super) fn subscribe(self: &Arc<Self>, session_id: &str) -> InterruptSubscription {
        let dirty = Arc::new(AtomicBool::new(false));
        self.lock_active()
            .entry(session_id.to_owned())
            .or_default()
            .push(Arc::clone(&dirty));
        InterruptSubscription {
            hub: Arc::clone(self),
            session_id: session_id.to_owned(),
            dirty,
            last_db_check: Mutex::new(None),
        }
    }

    /// Marks every subscription for an active session dirty after a notification.
    pub(super) fn mark_dirty(&self, session_id: &str) {
        let active = self.lock_active();
        if let Some(subscribers) = active.get(session_id) {
            for dirty in subscribers {
                dirty.store(true, Ordering::Release);
            }
        }
    }

    /// Marks every active session subscription dirty (used on broadcast lag or reconnect).
    pub(super) fn mark_all_dirty(&self) {
        for subscribers in self.lock_active().values() {
            for dirty in subscribers {
                dirty.store(true, Ordering::Release);
            }
        }
    }

    /// Updates listener readiness and invalidates all sessions on reconnect.
    pub(super) fn set_listener_ready(&self, ready: bool) {
        let previous = self.listener_ready.swap(ready, Ordering::AcqRel);
        if ready && !previous {
            self.mark_all_dirty();
        }
    }

    pub(super) fn listener_ready(&self) -> bool {
        self.listener_ready.load(Ordering::Acquire)
    }

    fn lock_active(&self) -> std::sync::MutexGuard<'_, HashMap<String, Vec<Arc<AtomicBool>>>> {
        match self.active.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }
}

/// RAII registration guard for one active harness session.
pub(super) struct InterruptSubscription {
    hub: Arc<InterruptHub>,
    session_id: String,
    dirty: Arc<AtomicBool>,
    last_db_check: Mutex<Option<Instant>>,
}

impl InterruptSubscription {
    /// Returns whether the next interrupt check must query the database.
    pub(super) fn needs_db_check(&self) -> bool {
        self.needs_db_check_at(Instant::now())
    }

    /// `needs_db_check` with an explicit clock for deterministic fallback tests.
    pub(super) fn needs_db_check_at(&self, now: Instant) -> bool {
        if !self.hub.listener_ready() {
            return true;
        }
        let dirty = self.dirty.swap(false, Ordering::AcqRel);
        let mut last = match self.last_db_check.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        let expired = last
            .map(|at| now.saturating_duration_since(at) >= FALLBACK_DB_CHECK_INTERVAL)
            .unwrap_or(true);
        if dirty || expired {
            *last = Some(now);
            true
        } else {
            false
        }
    }

    /// Forces the next check to query again (for example after a failed query).
    pub(super) fn mark_dirty(&self) {
        self.dirty.store(true, Ordering::Release);
    }
}

impl Drop for InterruptSubscription {
    fn drop(&mut self) {
        let mut active = self.hub.lock_active();
        let session_removed = match active.get_mut(&self.session_id) {
            Some(subscribers) => {
                subscribers.retain(|dirty| !Arc::ptr_eq(dirty, &self.dirty));
                subscribers.is_empty()
            }
            None => false,
        };
        if session_removed {
            active.remove(&self.session_id);
        }
    }
}

/// Pumps store session notifications into the hub until shutdown.
///
/// Shutdown leaves readiness unchanged so in-flight runs draining after the
/// signal keep their bounded 5-second fallback instead of polling every tick.
pub(super) async fn run_listener(
    hub: Arc<InterruptHub>,
    mut events: broadcast::Receiver<SessionEventNotice>,
    mut readiness: watch::Receiver<bool>,
    mut shutdown: watch::Receiver<bool>,
) {
    hub.set_listener_ready(*readiness.borrow());
    if *shutdown.borrow() {
        return;
    }
    let mut clear_ready = true;
    loop {
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    clear_ready = false;
                    break;
                }
            }
            changed = readiness.changed() => {
                if changed.is_err() {
                    break;
                }
                hub.set_listener_ready(*readiness.borrow());
            }
            event = events.recv() => match event {
                Ok(notice) => hub.mark_dirty(&notice.session_id),
                Err(broadcast::error::RecvError::Lagged(_)) => hub.mark_all_dirty(),
                Err(broadcast::error::RecvError::Closed) => break,
            },
        }
    }
    if clear_ready {
        hub.set_listener_ready(false);
    }
}
