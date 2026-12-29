// SPDX-License-Identifier: Apache-2.0

//! Claim attachments: capacity accounting, single-consumer actor, stream pump, and cleanup.

mod actor;
pub(crate) mod lease;
pub(crate) mod manager;
mod stream;

use std::sync::Arc;

use serde_json::Value;
use tokio::sync::oneshot;

use crate::client::WorkerError;
use crate::resources::HydratedResources;
use crate::sandbox::Sandbox;

use super::tools::ToolUseCall;

pub(crate) use manager::{AttachmentManager, PollReservation};

/// Monotonic id of one live session attachment inside a worker process.
pub(crate) type AttachmentId = u64;

/// Maximum cleanup attempts (initial attempt plus three backed-off retries) before an
/// attachment abandons unconfirmed provider cleanup and releases its capacity slot.
pub(crate) const MAX_CLEANUP_ATTEMPTS: u32 = 4;

/// Outcome reported when one attachment reaches `Cleaned`.
pub(crate) struct AttachmentOutcome {
    /// Session end classification (stopped/terminated/fatal).
    #[allow(dead_code)]
    pub end: SessionEnd,
    /// First fatal attachment error, if any.
    #[allow(dead_code)]
    pub error: Option<WorkerError>,
}

/// How a claimed session stream ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SessionEnd {
    /// Stopped, shutdown, lease loss, or server stop.
    Stopped,
    /// Session reached `session.status_terminated`.
    Terminated,
    /// Stream or result submission was permanently rejected.
    Fatal,
}

/// Attachment lifecycle state (design §1.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AttachmentState {
    /// Claim bound; initial admission/hydration unit waits for a permit.
    InitialAdmissionWaiting,
    /// An execution unit is active (permit held) or in permit acquisition for a resume.
    Executing,
    /// Attached with no executable tool calls and no permit held.
    Parked,
    /// A tool call is queued for a FIFO execution permit; no permit is held.
    WaitingPermit,
    /// Stopping, canceling pending work, or cleaning up.
    Stopping,
    /// Cleanup failed and is waiting for a bounded retry.
    CleanupFailed,
    /// Backoff elapsed; cleanup is about to be retried.
    CleanupRetry,
    /// Terminal state before removal from the manager.
    Cleaned,
}

impl AttachmentState {
    /// True once the attachment has left active attachment: stopping, in cleanup (failed or
    /// retrying), or cleaned. Managers ignore provider reaper reports for these states and
    /// refuse transitions back into capacity-consuming states.
    pub(crate) fn is_terminating(self) -> bool {
        matches!(
            self,
            Self::Stopping | Self::CleanupFailed | Self::CleanupRetry | Self::Cleaned
        )
    }
}

/// Why an attachment left active execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StopReason {
    /// Heartbeat returned `stopping`/`stopped` or refused lease extension.
    ServerStopping,
    /// Heartbeat failed, expired, or was rejected; lease is no longer authoritative.
    LeaseLost,
    /// Canonical session termination event.
    Terminated,
    /// Stream status or tool-result permanent rejection.
    Fatal,
    /// Hydration, sandbox, or execution infrastructure failure.
    Failure,
    /// Worker shutdown.
    Shutdown,
    /// Claim acknowledgement or initial heartbeat failed before admission.
    ClaimFailed,
    /// Session reached a clean end (for example readmission cancellation).
    Stopped,
}

impl StopReason {
    pub(crate) fn force_stop(self) -> bool {
        matches!(
            self,
            Self::ServerStopping | Self::LeaseLost | Self::Terminated | Self::Fatal | Self::Failure
        )
    }

    pub(crate) fn is_lease_loss(self) -> bool {
        matches!(self, Self::LeaseLost)
    }

    pub(crate) fn stops_heartbeat(self) -> bool {
        matches!(
            self,
            Self::ServerStopping | Self::LeaseLost | Self::ClaimFailed
        )
    }

    pub(crate) fn sync_error_is_fatal(self) -> bool {
        !matches!(self, Self::Fatal | Self::Failure | Self::ClaimFailed)
    }
}

/// One canonical committed event forwarded from the SSE pump.
pub(crate) struct CanonicalEvent {
    pub seq: i64,
    pub event: Value,
}

/// Priority control/result messages drained before canonical events.
pub(crate) enum ControlMessage {
    /// Ack and initial heartbeat completed; queue the initial admission unit.
    ClaimReady,
    /// Ack or initial heartbeat failed with a typed error.
    ClaimFailed { error: WorkerError },
    /// Stop request with an explicit reason; cancellation is also signaled directly.
    Stop(StopReason),
    /// Stream tip sequence fetched for replay accounting.
    StreamStarted { tip_seq: i64 },
    /// Latest-sequence fetch or stream setup failed with a typed error.
    StreamFailed(WorkerError),
    /// Execution unit completed (permit already released).
    ExecutionFinished(Box<ExecutionReport>),
    /// Provider idle reaper removed this attachment's bound sandbox instance.
    ProviderReaperObserved,
    /// Request a snapshot of currently executable calls after permit acquisition.
    SnapshotRequest {
        respond: oneshot::Sender<SnapshotResponse>,
    },
    /// Cleanup attempt completed.
    CleanupFinished(Box<CleanupResult>),
    /// Cleanup retry backoff elapsed.
    CleanupRetry,
}

/// Snapshot of executable tool calls taken when the unit acquires its permit.
pub(crate) struct SnapshotResponse {
    pub calls: Vec<ToolUseCall>,
    pub binding_missing: bool,
}

/// Result of one execution unit. The permit guard was already dropped.
pub(crate) struct ExecutionReport {
    pub initial: bool,
    pub canceled: bool,
    pub end: Option<SessionEnd>,
    pub error: Option<WorkerError>,
    pub settled: Vec<String>,
    pub hydrated: Option<HydratedResources>,
    pub sandbox: Option<Arc<dyn Sandbox>>,
    pub sandbox_replaced: bool,
    pub rehydrated: bool,
    pub instance_identity: Option<String>,
}

impl std::fmt::Debug for ExecutionReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExecutionReport")
            .field("initial", &self.initial)
            .field("canceled", &self.canceled)
            .field("end", &self.end)
            .field("settled", &self.settled.len())
            .field("sandbox_replaced", &self.sandbox_replaced)
            .field("rehydrated", &self.rehydrated)
            .finish()
    }
}

/// One cleanup attempt outcome.
pub(crate) struct CleanupResult {
    pub sandbox_error: Option<WorkerError>,
    pub sync_error: Option<WorkerError>,
    pub stop_error: Option<WorkerError>,
}

/// Mutable state shared across cleanup retry attempts.
pub(crate) struct CleanupShared {
    pub hydrated: Option<HydratedResources>,
    pub sync_error: Option<WorkerError>,
    pub force_stop: bool,
    pub sandbox_cleaned: bool,
    pub stop_confirmed: bool,
    pub stop_attempted: bool,
    pub stop_slot: StopSlot,
}

/// Shared state for the single-consumer actor loop.
pub(crate) struct AttachmentActorContext {
    pub client: crate::client::WorkerClient,
    pub config: crate::config::WorkerConfig,
    pub factory: Arc<dyn crate::sandbox::SandboxFactory>,
    pub manager: AttachmentManager,
    pub scheduler: Arc<super::scheduler::ExecutionScheduler>,
    pub metrics: Arc<super::metrics::WorkerRuntimeMetrics>,
    pub work: crate::client::WorkItem,
    pub claim: crate::sandbox::SessionClaim,
    pub root: std::path::PathBuf,
    pub id: AttachmentId,
    pub stop_slot: StopSlot,
    pub binding_missing: bool,
}

#[derive(Debug, Default)]
pub(crate) struct StopState {
    reason: Option<StopReason>,
    heartbeat_stopped: bool,
}

pub(crate) type StopSlot = Arc<std::sync::Mutex<StopState>>;

pub(crate) fn new_stop_slot() -> StopSlot {
    Arc::new(std::sync::Mutex::new(StopState::default()))
}

pub(crate) fn set_stop_reason(slot: &StopSlot, reason: StopReason) -> bool {
    let Ok(mut guard) = slot.lock() else {
        return false;
    };
    if guard.reason.is_some() {
        return false;
    }
    guard.reason = Some(reason);
    true
}

pub(crate) fn stop_reason_of(slot: &StopSlot) -> Option<StopReason> {
    slot.lock().ok().and_then(|guard| guard.reason)
}

pub(crate) fn mark_heartbeat_stopped(slot: &StopSlot) {
    if let Ok(mut guard) = slot.lock() {
        guard.heartbeat_stopped = true;
    }
}

pub(crate) fn heartbeat_stopped(slot: &StopSlot) -> bool {
    slot.lock()
        .ok()
        .is_some_and(|guard| guard.heartbeat_stopped)
}

pub(crate) async fn signal_stop(
    control_tx: &tokio::sync::mpsc::Sender<ControlMessage>,
    cancel_tx: &tokio::sync::watch::Sender<bool>,
    slot: &StopSlot,
    reason: StopReason,
) {
    set_stop_reason(slot, reason);
    if reason.stops_heartbeat() {
        mark_heartbeat_stopped(slot);
    }
    let _ = cancel_tx.send(true);
    let _ = control_tx.send(ControlMessage::Stop(reason)).await;
}
