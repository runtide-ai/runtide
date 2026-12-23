// SPDX-License-Identifier: Apache-2.0

//! Process-wide attachment capacity accounting, poll gate, reaper matching, and shutdown.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sha2::{Digest, Sha256};
use tokio::sync::{mpsc, oneshot, watch};
use tracing::{debug, warn};

use crate::client::{WorkItem, WorkerClient};
use crate::config::WorkerConfig;
use crate::sandbox::{ReapedSandbox, SandboxFactory, SessionClaim};

use super::super::metrics::WorkerRuntimeMetrics;
use super::super::scheduler::ExecutionScheduler;
use super::{
    AttachmentActorContext, AttachmentId, AttachmentOutcome, AttachmentState, ControlMessage,
    StopReason, StopSlot, actor::spawn_attachment, new_stop_slot, set_stop_reason,
};

pub(crate) const CONTROL_INBOX_CAPACITY: usize = 64;
pub(crate) const CANONICAL_INBOX_CAPACITY: usize = 32;

mod ops;
mod transitions;

struct ManagerInner {
    state: Mutex<ManagerState>,
    state_tx: watch::Sender<u64>,
    client: WorkerClient,
    config: WorkerConfig,
    factory: Arc<dyn SandboxFactory>,
    claim_generations: Arc<AtomicU64>,
    concurrency: usize,
    max_attachments: usize,
    provider_cap: Option<usize>,
    metrics: Arc<WorkerRuntimeMetrics>,
    scheduler: Arc<ExecutionScheduler>,
}

struct ManagerState {
    next_id: u64,
    poll_in_flight: bool,
    reservations: usize,
    entries: BTreeMap<AttachmentId, Entry>,
}

struct Entry {
    work_id: String,
    session_id: String,
    claim_generation: u64,
    state: AttachmentState,
    capacity_held: bool,
    initial_waiting: bool,
    executing: bool,
    waiting_permit: bool,
    binding_missing: bool,
    instance_identity: Option<String>,
    control_tx: mpsc::Sender<ControlMessage>,
    cancel_tx: watch::Sender<bool>,
    stop_slot: StopSlot,
    abort_handle: Option<tokio::task::AbortHandle>,
    done_tx: Option<oneshot::Sender<AttachmentOutcome>>,
}

impl Entry {
    fn count_capacity(&self) -> bool {
        self.capacity_held
    }
}

/// Snapshot of live attachment accounting for invariants, metrics, and tests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ManagerSnapshot {
    pub attachments: usize,
    pub reservations: usize,
    pub poll_in_flight: bool,
    pub initial_admission_waiting: usize,
    pub executing_units: usize,
    pub waiting_permit: usize,
    pub parked: usize,
    pub cleanup_failed: usize,
    pub entries: Vec<AttachmentSummary>,
}

/// Per-attachment summary in a manager snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AttachmentSummary {
    pub id: AttachmentId,
    pub work_id: String,
    pub state: AttachmentState,
    pub initial_waiting: bool,
    pub executing: bool,
    pub waiting_permit: bool,
    pub binding_missing: bool,
    pub instance_identity: Option<String>,
}

/// One attachment-capacity slot reserved for an in-flight poll.
pub(crate) struct PollReservation {
    inner: Arc<ManagerInner>,
    active: bool,
}

impl PollReservation {
    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for PollReservation {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        if let Ok(mut state) = self.inner.state.lock() {
            if state.reservations > 0 {
                state.reservations -= 1;
            }
            state.poll_in_flight = false;
        }
        self.inner.metrics.reservation_removed();
        self.inner.bump();
    }
}

/// Shared process-wide attachment manager (one per worker process).
#[derive(Clone)]
pub(crate) struct AttachmentManager {
    inner: Arc<ManagerInner>,
}

impl std::fmt::Debug for AttachmentManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AttachmentManager")
            .field("concurrency", &self.inner.concurrency)
            .field("max_attachments", &self.inner.max_attachments)
            .finish()
    }
}

impl ManagerInner {
    fn bump(&self) {
        self.state_tx.send_modify(|revision| {
            *revision = revision.wrapping_add(1);
        });
    }
}

impl AttachmentManager {
    pub(crate) fn new(
        config: WorkerConfig,
        client: WorkerClient,
        factory: Arc<dyn SandboxFactory>,
        claim_generations: Arc<AtomicU64>,
        metrics: Arc<WorkerRuntimeMetrics>,
        max_attachments: usize,
    ) -> Self {
        let concurrency = config.concurrency.max(1);
        let scheduler = Arc::new(ExecutionScheduler::new(concurrency, Arc::clone(&metrics)));
        let provider_cap = config.provider_session_cap();
        let manager = Self {
            inner: Arc::new(ManagerInner {
                state: Mutex::new(ManagerState {
                    next_id: 1,
                    poll_in_flight: false,
                    reservations: 0,
                    entries: BTreeMap::new(),
                }),
                state_tx: watch::channel(0).0,
                client,
                config,
                factory,
                claim_generations,
                concurrency,
                max_attachments,
                provider_cap,
                metrics,
                scheduler,
            }),
        };
        if let Err(error) = manager.check_invariants() {
            tracing::error!(%error, "attachment manager invariant violation");
        }
        manager
    }

    pub(crate) fn state_signal(&self) -> watch::Receiver<u64> {
        self.inner.state_tx.subscribe()
    }

    fn lock_state(&self) -> std::sync::MutexGuard<'_, ManagerState> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Atomically checks the poll gate, reserves one attachment-capacity slot, and records the
    /// single in-flight poll. Polling never reserves an execution permit.
    pub(crate) fn try_begin_poll(&self) -> Option<PollReservation> {
        let mut state = self.lock_state();
        if state.poll_in_flight {
            return None;
        }
        let initial_waiting = state.entries.values().filter(|e| e.initial_waiting).count();
        if initial_waiting >= self.inner.concurrency {
            return None;
        }
        let held = state
            .entries
            .values()
            .filter(|e| e.count_capacity())
            .count();
        let occupied = held.saturating_add(state.reservations);
        if occupied >= self.inner.max_attachments {
            return None;
        }
        if let Some(cap) = self.inner.provider_cap
            && occupied >= cap
        {
            return None;
        }
        state.poll_in_flight = true;
        state.reservations += 1;
        drop(state);
        self.inner.metrics.reservation_added();
        self.inner.bump();
        Some(PollReservation {
            inner: Arc::clone(&self.inner),
            active: true,
        })
    }

    /// Binds an already-reserved poll capacity slot to one accepted claim.
    ///
    /// This transition is synchronous: the reservation becomes a live attachment counted in
    /// `initial_admission_waiting` before acknowledgement, heartbeat, or any other await starts.
    pub(crate) fn accept_claim(
        &self,
        mut reservation: PollReservation,
        work: WorkItem,
    ) -> Option<(AttachmentId, oneshot::Receiver<AttachmentOutcome>)> {
        if !reservation.active || !Arc::ptr_eq(&reservation.inner, &self.inner) {
            return None;
        }
        let claim_generation = self.inner.claim_generations.fetch_add(1, Ordering::SeqCst) + 1;
        let root = work_root(&self.inner.config, &work.id);
        let claim = SessionClaim {
            worker_id: self.inner.config.worker_id.clone(),
            session_id: work.session_id.clone(),
            work_id: work.id.clone(),
            claim_generation,
        };
        let (control_tx, control_rx) = mpsc::channel(CONTROL_INBOX_CAPACITY);
        let (event_tx, event_rx) = mpsc::channel(CANONICAL_INBOX_CAPACITY);
        let (cancel_tx, _cancel_rx) = watch::channel(false);
        let stop_slot: StopSlot = new_stop_slot();
        let (done_tx, done_rx) = oneshot::channel();
        let id = {
            let mut state = self.lock_state();
            if !state.poll_in_flight || state.reservations == 0 {
                return None;
            }
            state.reservations -= 1;
            state.poll_in_flight = false;
            let id = state.next_id;
            state.next_id = state.next_id.saturating_add(1);
            state.entries.insert(
                id,
                Entry {
                    work_id: work.id.clone(),
                    session_id: work.session_id.clone(),
                    claim_generation,
                    state: AttachmentState::InitialAdmissionWaiting,
                    capacity_held: true,
                    initial_waiting: true,
                    executing: false,
                    waiting_permit: false,
                    binding_missing: false,
                    instance_identity: None,
                    control_tx: control_tx.clone(),
                    cancel_tx: cancel_tx.clone(),
                    stop_slot: Arc::clone(&stop_slot),
                    abort_handle: None,
                    done_tx: Some(done_tx),
                },
            );
            id
        };
        reservation.disarm();
        self.inner.metrics.reservation_removed();
        self.inner.metrics.attachment_added();
        self.inner.metrics.initial_waiting_added();
        self.inner.bump();
        let context = AttachmentActorContext {
            client: self.inner.client.clone(),
            config: self.inner.config.clone(),
            factory: Arc::clone(&self.inner.factory),
            manager: self.clone(),
            scheduler: Arc::clone(&self.inner.scheduler),
            metrics: Arc::clone(&self.inner.metrics),
            work,
            claim,
            root,
            id,
            stop_slot,
            binding_missing: false,
        };
        let handle = spawn_attachment(
            context, control_tx, control_rx, event_tx, event_rx, cancel_tx,
        );
        let abort_handle = handle.abort_handle();
        {
            let mut state = self.lock_state();
            if let Some(entry) = state.entries.get_mut(&id) {
                entry.abort_handle = Some(abort_handle);
            }
        }
        Some((id, done_rx))
    }
}

fn work_root(config: &WorkerConfig, work_id: &str) -> PathBuf {
    let work_hash = hex::encode(Sha256::digest(work_id.as_bytes()));
    let claim_id = uuid::Uuid::now_v7().simple();
    config
        .work_root
        .join(format!("work-{work_hash}-{claim_id}"))
}
