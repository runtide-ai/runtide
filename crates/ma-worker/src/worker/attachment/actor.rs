// SPDX-License-Identifier: Apache-2.0

//! Single-consumer attachment actor: serializes event ingestion, scheduling, stop, and cleanup.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{Mutex, mpsc, watch};
use tracing::{debug, warn};

use crate::client::{WorkItem, WorkerClient, WorkerError};
use crate::config::WorkerConfig;
use crate::resources::HydratedResources;
use crate::sandbox::{Sandbox, SandboxFactory, SessionClaim};

use super::super::cleanup::spawn_cleanup_attempt;
use super::super::execution::{UnitContext, run_execution_unit};
use super::super::metrics::WorkerRuntimeMetrics;
use super::super::scheduler::ExecutionScheduler;
use super::super::tools::SessionToolState;
use super::stream::spawn_stream_pump;

mod cleanup;
use super::lease::spawn_lease_task;
use super::{
    AttachmentActorContext, AttachmentId, AttachmentManager, AttachmentOutcome, AttachmentState,
    CanonicalEvent, CleanupResult, CleanupShared, ControlMessage, ExecutionReport, SessionEnd,
    SnapshotResponse, StopReason, StopSlot, mark_heartbeat_stopped, set_stop_reason,
    stop_reason_of,
};

pub(crate) fn spawn_attachment(
    context: AttachmentActorContext,
    control_tx: mpsc::Sender<ControlMessage>,
    control_rx: mpsc::Receiver<ControlMessage>,
    event_tx: mpsc::Sender<CanonicalEvent>,
    event_rx: mpsc::Receiver<CanonicalEvent>,
    cancel_tx: watch::Sender<bool>,
) -> tokio::task::JoinHandle<()> {
    let lease = spawn_lease_task(
        context.client.clone(),
        context.config.clone(),
        context.work.clone(),
        control_tx.clone(),
        cancel_tx.clone(),
        Arc::clone(&context.stop_slot),
    );
    let actor = AttachmentActor {
        id: context.id,
        manager: context.manager.clone(),
        scheduler: context.scheduler.clone(),
        client: context.client,
        config: context.config,
        factory: context.factory,
        work: context.work,
        claim: context.claim,
        root: context.root,
        metrics: context.metrics,
        control_tx,
        event_tx,
        cancel_tx,
        control_rx,
        event_rx,
        stop_slot: Arc::clone(&context.stop_slot),
        stop_reason: None,
        error: None,
        end: None,
        state: AttachmentState::InitialAdmissionWaiting,
        stopping: false,
        initial_started: false,
        admitted: false,
        unit_active: false,
        hydrated: None,
        sandbox: None,
        binding_missing: context.binding_missing,
        tool_state: SessionToolState::default(),
        replay_done: false,
        tip_seq: None,
        lease_task: Some(lease),
        stream_task: None,
        cleanup_in_progress: false,
        cleanup_attempts: 0,
        cleanup_shared: None,
    };
    tokio::spawn(async move { actor.run().await })
}

struct AttachmentActor {
    id: AttachmentId,
    manager: AttachmentManager,
    scheduler: Arc<ExecutionScheduler>,
    client: WorkerClient,
    config: WorkerConfig,
    factory: Arc<dyn SandboxFactory>,
    work: WorkItem,
    claim: SessionClaim,
    root: std::path::PathBuf,
    metrics: Arc<WorkerRuntimeMetrics>,
    control_tx: mpsc::Sender<ControlMessage>,
    event_tx: mpsc::Sender<CanonicalEvent>,
    cancel_tx: watch::Sender<bool>,
    control_rx: mpsc::Receiver<ControlMessage>,
    event_rx: mpsc::Receiver<CanonicalEvent>,
    stop_slot: StopSlot,
    stop_reason: Option<StopReason>,
    error: Option<WorkerError>,
    end: Option<SessionEnd>,
    state: AttachmentState,
    stopping: bool,
    initial_started: bool,
    admitted: bool,
    unit_active: bool,
    hydrated: Option<HydratedResources>,
    sandbox: Option<Arc<dyn Sandbox>>,
    binding_missing: bool,
    tool_state: SessionToolState,
    replay_done: bool,
    tip_seq: Option<i64>,
    lease_task: Option<tokio::task::JoinHandle<()>>,
    stream_task: Option<tokio::task::JoinHandle<()>>,
    cleanup_in_progress: bool,
    cleanup_attempts: u32,
    cleanup_shared: Option<Arc<Mutex<CleanupShared>>>,
}

impl Drop for AttachmentActor {
    fn drop(&mut self) {
        if let Some(task) = self.stream_task.take() {
            task.abort();
        }
        if let Some(task) = self.lease_task.take() {
            task.abort();
        }
    }
}

impl AttachmentActor {
    async fn run(mut self) {
        loop {
            if self.state == AttachmentState::Cleaned {
                break;
            }
            tokio::select! {
                biased;
                control = self.control_rx.recv() => {
                    if let Some(message) = control {
                        self.handle_control(message);
                        if self.state == AttachmentState::Cleaned {
                            break;
                        }
                    } else if !self.stopping {
                        self.begin_stop(StopReason::Failure);
                    }
                }
                event = self.event_rx.recv(), if !self.unit_active => {
                    if let Some(event) = event {
                        self.handle_event(event);
                    }
                }
            }
        }
        if let Some(task) = self.stream_task.take() {
            task.abort();
        }
        if let Some(task) = self.lease_task.take() {
            task.abort();
        }
    }

    fn handle_control(&mut self, message: ControlMessage) {
        match message {
            ControlMessage::ClaimReady => {
                if !self.stopping {
                    self.schedule_initial();
                }
            }
            ControlMessage::ClaimFailed { error } => {
                if self.error.is_none() {
                    self.error = Some(error);
                }
                self.begin_stop(StopReason::ClaimFailed);
            }
            ControlMessage::Stop(reason) => self.begin_stop(reason),
            ControlMessage::StreamStarted { tip_seq } => {
                self.tip_seq = Some(tip_seq);
                self.replay_done = tip_seq == 0;
                if self.replay_done && self.admitted && !self.stopping {
                    self.maybe_schedule();
                }
            }
            ControlMessage::StreamFailed(error) => {
                if self.error.is_none() {
                    self.error = Some(error);
                }
                self.begin_stop(StopReason::Failure);
            }
            ControlMessage::ExecutionFinished(report) => {
                self.on_execution_finished(*report);
            }
            ControlMessage::ProviderReaperObserved => {
                self.binding_missing = true;
                debug!(work_id = %self.work.id, "attachment sandbox binding marked missing by reaper");
            }
            ControlMessage::SnapshotRequest { respond } => {
                let response = if self.stopping || !self.admitted {
                    SnapshotResponse {
                        calls: Vec::new(),
                        binding_missing: self.binding_missing,
                    }
                } else {
                    let calls = self.tool_state.snapshot_eligible();
                    let binding_missing =
                        self.binding_missing || self.manager.binding_missing_snapshot(self.id);
                    SnapshotResponse {
                        calls,
                        binding_missing,
                    }
                };
                let _ = respond.send(response);
            }
            ControlMessage::CleanupFinished(result) => self.on_cleanup_finished(*result),
            ControlMessage::CleanupRetry => {
                if self.manager.mark_cleanup_retry(self.id) {
                    self.manager.begin_cleanup_attempt(self.id);
                    self.spawn_cleanup();
                }
            }
        }
    }

    fn handle_event(&mut self, event: CanonicalEvent) {
        if self.stopping {
            return;
        }
        let terminated = self.tool_state.apply(&event.event);
        if !self.replay_done && self.tip_seq.is_some_and(|tip| event.seq >= tip) {
            self.replay_done = true;
            if self
                .work
                .claim_generation
                .is_some_and(|generation| generation > 1)
            {
                self.tool_state.suppress_unsettled();
            }
        }
        if terminated {
            self.end = Some(SessionEnd::Terminated);
            self.begin_stop(StopReason::Terminated);
            return;
        }
        if self.replay_done && self.admitted && !self.unit_active {
            self.maybe_schedule();
        }
    }

    fn schedule_initial(&mut self) {
        if self.initial_started || self.unit_active || self.stopping {
            return;
        }
        self.initial_started = true;
        self.unit_active = true;
        self.spawn_unit(true);
    }

    fn schedule_resume(&mut self) {
        if self.unit_active || self.stopping || !self.admitted {
            return;
        }
        if !self.manager.mark_waiting_permit(self.id) {
            return;
        }
        self.state = AttachmentState::WaitingPermit;
        self.unit_active = true;
        self.spawn_unit(false);
    }

    fn maybe_schedule(&mut self) {
        if self.stopping || !self.admitted || self.unit_active {
            return;
        }
        if self.tool_state.has_eligible() {
            self.schedule_resume();
        } else {
            self.manager.mark_parked(self.id);
            self.state = AttachmentState::Parked;
        }
    }

    fn spawn_unit(&mut self, initial: bool) {
        let hydrated = if initial { None } else { self.hydrated.take() };
        let context = UnitContext {
            id: self.id,
            manager: self.manager.clone(),
            scheduler: Arc::clone(&self.scheduler),
            client: self.client.clone(),
            config: self.config.clone(),
            factory: Arc::clone(&self.factory),
            work: self.work.clone(),
            claim: self.claim.clone(),
            root: self.root.clone(),
            sandbox: self.sandbox.clone(),
            hydrated,
            initial,
            control_tx: self.control_tx.clone(),
            cancel_rx: self.cancel_tx.subscribe(),
            metrics: Arc::clone(&self.metrics),
        };
        let control = self.control_tx.clone();
        let manager = self.manager.clone();
        let id = self.id;
        tokio::spawn(async move {
            let inner = tokio::spawn(run_execution_unit(context));
            let report = match inner.await {
                Ok(report) => report,
                Err(error) => {
                    warn!(attachment_id = id, error = %error, "execution unit task panicked");
                    manager.unit_released(id);
                    ExecutionReport {
                        initial,
                        canceled: false,
                        end: None,
                        error: Some(WorkerError::InvalidResponse(format!(
                            "execution unit task panicked: {error}"
                        ))),
                        settled: Vec::new(),
                        hydrated: None,
                        sandbox: None,
                        sandbox_replaced: false,
                        rehydrated: false,
                        instance_identity: None,
                    }
                }
            };
            let _ = control
                .send(ControlMessage::ExecutionFinished(Box::new(report)))
                .await;
        });
    }

    fn on_execution_finished(&mut self, report: ExecutionReport) {
        self.unit_active = false;
        let ExecutionReport {
            initial,
            canceled,
            end,
            error,
            settled,
            hydrated,
            sandbox,
            sandbox_replaced,
            rehydrated,
            instance_identity,
        } = report;
        self.tool_state.settled.extend(settled);
        if let Some(hydrated) = hydrated {
            self.hydrated = Some(hydrated);
        }
        let had_sandbox = sandbox.is_some();
        if let Some(sandbox) = sandbox {
            self.sandbox = Some(sandbox);
        }
        if had_sandbox {
            self.manager
                .set_instance_identity(self.id, instance_identity);
        } else if sandbox_replaced {
            self.manager.set_instance_identity(self.id, None);
        }
        if rehydrated {
            self.binding_missing = false;
            self.manager.set_binding_missing(self.id, false);
        }
        if let Some(error) = error {
            if self.error.is_none() {
                self.error = Some(error);
            }
            self.begin_stop(StopReason::Failure);
            return;
        }
        if let Some(end) = end {
            self.end = Some(end);
            let reason = match end {
                SessionEnd::Fatal => StopReason::Fatal,
                SessionEnd::Terminated => StopReason::Terminated,
                SessionEnd::Stopped => StopReason::Stopped,
            };
            self.begin_stop(reason);
            return;
        }
        if canceled && !self.stopping {
            let reason = stop_reason_of(&self.stop_slot).unwrap_or(StopReason::Stopped);
            self.begin_stop(reason);
        }
        if self.stopping {
            if !self.unit_active && !self.cleanup_in_progress {
                self.spawn_cleanup();
            }
            return;
        }
        if initial {
            self.admitted = true;
            self.start_stream();
            self.maybe_schedule();
        } else {
            self.maybe_schedule();
        }
    }

    fn start_stream(&mut self) {
        if self.stream_task.is_some() || self.stopping {
            return;
        }
        let handle = spawn_stream_pump(
            self.client.clone(),
            self.config.clone(),
            self.work.clone(),
            self.event_tx.clone(),
            self.control_tx.clone(),
            self.cancel_tx.subscribe(),
            Arc::clone(&self.metrics),
        );
        self.stream_task = Some(handle);
    }

    fn begin_stop(&mut self, reason: StopReason) {
        set_stop_reason(&self.stop_slot, reason);
        if reason.stops_heartbeat() {
            mark_heartbeat_stopped(&self.stop_slot);
            if let Some(task) = self.lease_task.take() {
                task.abort();
            }
        }
        let reason = stop_reason_of(&self.stop_slot).unwrap_or(reason);
        if self.stopping {
            return;
        }
        self.stopping = true;
        self.stop_reason = Some(reason);
        self.manager.begin_stopping(self.id);
        let _ = self.cancel_tx.send(true);
        if reason.is_lease_loss() {
            self.metrics.lease_loss();
        }
        match reason {
            StopReason::Terminated => self.end = Some(SessionEnd::Terminated),
            StopReason::Fatal => self.end = Some(SessionEnd::Fatal),
            _ => {
                if self.end.is_none() {
                    self.end = Some(SessionEnd::Stopped);
                }
            }
        }
        if let Some(task) = self.stream_task.take() {
            task.abort();
        }
        if !self.unit_active {
            self.spawn_cleanup();
        }
    }
}
