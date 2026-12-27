// SPDX-License-Identifier: Apache-2.0

//! Pure worker-launch transition decisions.
//!
//! Every function here computes a decision from values alone. Storage locks
//! the relevant row, calls these rules, and persists the returned decision
//! under the same lock or guarded update.

use time::OffsetDateTime;

use super::{
    LaunchBackoffConfig, LaunchTerminalReason, LauncherReportEvent, WorkerDesiredState,
    WorkerLaunchState, normalize_launch_error_code,
};

/// Maximum number of launches returned by one claim request.
pub const MAX_CLAIM_BATCH: i64 = 8;

/// Clamps a requested claim batch size into `1..=MAX_CLAIM_BATCH`.
#[must_use]
pub fn claim_batch_limit(requested: i64) -> i64 {
    requested.clamp(1, MAX_CLAIM_BATCH)
}

/// Work launches that fit in a claim after cleanup reservations and the
/// deployment-wide active cap. Never negative.
#[must_use]
pub fn claim_work_batch(limit: i64, cleanup_count: i64, global_cap: i64, active: i64) -> i64 {
    (limit - cleanup_count)
        .min((global_cap - active).max(0))
        .max(0)
}

/// Launch state after a claim: `requested` becomes `provisioning`, while
/// reclaims and cleanup-only claims keep their state.
#[must_use]
pub const fn claim_state(state: WorkerLaunchState) -> WorkerLaunchState {
    match state {
        WorkerLaunchState::Requested => WorkerLaunchState::Provisioning,
        other => other,
    }
}

/// Whether a launch recorded a provider resource that may need cleanup.
#[must_use]
pub const fn cleanup_required(worker_id: Option<&str>, provider_ref: Option<&str>) -> bool {
    matches!((worker_id, provider_ref), (Some(_), _) | (_, Some(_)))
}

/// The predecessor launch that blocks a replacement until cleanup completes.
#[must_use]
pub fn blocked_by_launch_id(predecessor_id: &str, cleanup_required: bool) -> Option<&str> {
    cleanup_required.then_some(predecessor_id)
}

/// Whether a state accepts active-launch reports, credentials, and cleanup leases.
#[must_use]
pub const fn is_active_launch_state(state: WorkerLaunchState) -> bool {
    matches!(
        state,
        WorkerLaunchState::Provisioning | WorkerLaunchState::Online
    )
}

/// Whether a desired-state update to `running` replaces the current launch.
#[must_use]
pub fn desired_running_requires_replacement(
    previous_desired: WorkerDesiredState,
    previous_profile: &str,
    profile: &str,
) -> bool {
    previous_profile != profile || previous_desired != WorkerDesiredState::Running
}

/// Reason recorded when launch-bound credentials are revoked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CredentialRevocationReason {
    /// Crash-loop failure threshold reached.
    FailureThreshold,
    /// Launcher reported `unknown_profile`.
    UnknownProfile,
    /// Replaced by a newer launch at the same revision.
    Superseded,
    /// Desired state was set to stopped.
    DesiredStopped,
    /// The Environment was archived.
    EnvironmentArchived,
    /// The Workspace was archived.
    WorkspaceArchived,
    /// The launcher rotated the launch credential.
    CredentialRotated,
}

impl CredentialRevocationReason {
    /// Stable audit reason string.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::FailureThreshold => "failure_threshold",
            Self::UnknownProfile => "unknown_profile",
            Self::Superseded => "superseded",
            Self::DesiredStopped => "desired_stopped",
            Self::EnvironmentArchived => "environment_archived",
            Self::WorkspaceArchived => "workspace_archived",
            Self::CredentialRotated => "credential_rotated",
        }
    }
}

/// Action selected for one launcher report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReportAction {
    /// Record worker/provider attribution; `worker_started` preserves `claimed_at`.
    Attribution {
        /// Whether the update keeps (or sets) the first-claim timestamp.
        keep_claimed: bool,
    },
    /// Clear the lease without terminalizing.
    Release,
    /// Increment counters and either back off or terminalize.
    WorkerFailed,
    /// Complete cleanup on a stopped launch or a failed launch with cleanup pending.
    CleanupCompleted,
}

const fn active_report(state: WorkerLaunchState, action: ReportAction) -> Option<ReportAction> {
    if is_active_launch_state(state) {
        Some(action)
    } else {
        None
    }
}

/// Chooses the action for a report event against a launch state.
///
/// Returns `None` when the state does not accept that report.
#[must_use]
pub const fn report_action(
    state: WorkerLaunchState,
    event: LauncherReportEvent,
    cleanup_required: bool,
) -> Option<ReportAction> {
    match event {
        LauncherReportEvent::WorkerStarted => {
            active_report(state, ReportAction::Attribution { keep_claimed: true })
        }
        LauncherReportEvent::Adopted | LauncherReportEvent::Progress => active_report(
            state,
            ReportAction::Attribution {
                keep_claimed: false,
            },
        ),
        LauncherReportEvent::WorkerFailed => active_report(state, ReportAction::WorkerFailed),
        LauncherReportEvent::Release => active_report(state, ReportAction::Release),
        LauncherReportEvent::Stopped => {
            let acceptable = matches!(state, WorkerLaunchState::Stopped)
                || (matches!(state, WorkerLaunchState::Failed) && cleanup_required);
            if acceptable {
                Some(ReportAction::CleanupCompleted)
            } else {
                None
            }
        }
    }
}

/// Inputs for one `worker_failed` report over a locked launch row.
#[derive(Debug, Clone, Copy)]
pub struct WorkerFailureInput<'a> {
    /// Launch request identifier used for deterministic jitter.
    pub launch_request_id: &'a str,
    /// Attempt count before this report.
    pub attempt_count: i32,
    /// Consecutive failure count before this report.
    pub consecutive_failures: i32,
    /// Worker id already stored on the row.
    pub current_worker_id: Option<&'a str>,
    /// Provider ref already stored on the row.
    pub current_provider_ref: Option<&'a str>,
    /// Worker id reported with this failure.
    pub reported_worker_id: Option<&'a str>,
    /// Provider ref reported with this failure.
    pub reported_provider_ref: Option<&'a str>,
    /// Raw launcher-reported error code.
    pub error_code: Option<&'a str>,
    /// Server-owned backoff curve and failure threshold.
    pub backoff: &'a LaunchBackoffConfig,
    /// Report time, injected by the caller.
    pub now: OffsetDateTime,
}

/// Terminal outcome of a `worker_failed` report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TerminalFailure {
    /// Attempt count after this report.
    pub attempt_count: i32,
    /// Consecutive failure count after this report.
    pub consecutive_failures: i32,
    /// Why the launch became terminal.
    pub terminal_reason: LaunchTerminalReason,
    /// Whether cleanup may still be required after attribution.
    pub cleanup_required: bool,
    /// Reason recorded when revoking launch-bound credentials.
    pub revoke_reason: CredentialRevocationReason,
    /// Whether the launcher reported `unknown_profile`.
    pub unknown_profile: bool,
}

/// Non-terminal outcome of a `worker_failed` report that schedules a retry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackoffFailure {
    /// Attempt count after this report.
    pub attempt_count: i32,
    /// Consecutive failure count after this report.
    pub consecutive_failures: i32,
    /// Deterministic jittered backoff delay in milliseconds.
    pub delay_ms: u64,
    /// Earliest next attempt timestamp.
    pub next_attempt_at: OffsetDateTime,
}

/// Outcome of a `worker_failed` report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureReportOutcome {
    /// Failure reached the terminal threshold or reported `unknown_profile`.
    Terminal(TerminalFailure),
    /// Failure below the threshold; schedule the next attempt.
    Backoff(BackoffFailure),
}

impl FailureReportOutcome {
    /// Backoff delay for a non-terminal failure, or `None` when terminal.
    #[must_use]
    pub const fn backoff_ms(&self) -> Option<u64> {
        match self {
            Self::Backoff(backoff) => Some(backoff.delay_ms),
            Self::Terminal(_) => None,
        }
    }
}

/// Decides whether a `worker_failed` report terminalizes or backs off.
#[must_use]
pub fn worker_failure_outcome(input: WorkerFailureInput<'_>) -> FailureReportOutcome {
    let attempt_count = input.attempt_count.saturating_add(1);
    let consecutive_failures = input.consecutive_failures.saturating_add(1);
    let unknown_profile = normalize_launch_error_code(input.error_code) == "unknown_profile";
    let threshold_hit = consecutive_failures >= input.backoff.failure_threshold;
    if unknown_profile || threshold_hit {
        let (terminal_reason, revoke_reason) = if unknown_profile {
            (
                LaunchTerminalReason::LauncherReported,
                CredentialRevocationReason::UnknownProfile,
            )
        } else {
            (
                LaunchTerminalReason::FailureThreshold,
                CredentialRevocationReason::FailureThreshold,
            )
        };
        let has_resource = cleanup_required(
            input.reported_worker_id.or(input.current_worker_id),
            input.reported_provider_ref.or(input.current_provider_ref),
        );
        return FailureReportOutcome::Terminal(TerminalFailure {
            attempt_count,
            consecutive_failures,
            terminal_reason,
            cleanup_required: has_resource,
            revoke_reason,
            unknown_profile,
        });
    }
    let delay_ms = input
        .backoff
        .delay_ms(input.launch_request_id, consecutive_failures);
    let delay = i64::try_from(delay_ms).unwrap_or(i64::MAX);
    let next_attempt_at = input
        .now
        .checked_add(time::Duration::milliseconds(delay))
        .unwrap_or(input.now);
    FailureReportOutcome::Backoff(BackoffFailure {
        attempt_count,
        consecutive_failures,
        delay_ms,
        next_attempt_at,
    })
}

/// Decision for stopping or superseding a launch row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopDecision {
    /// Row is already terminal; only current-row flag changes are possible.
    AlreadyTerminal,
    /// Move the row to `stopped` with this cleanup requirement.
    Stop {
        /// Whether a provider resource may still need cleanup.
        cleanup_required: bool,
    },
}

/// Decides whether stopping or superseding a launch changes its state.
#[must_use]
pub const fn stop_decision(
    state: WorkerLaunchState,
    worker_id: Option<&str>,
    provider_ref: Option<&str>,
) -> StopDecision {
    if state.is_terminal() {
        StopDecision::AlreadyTerminal
    } else {
        StopDecision::Stop {
            cleanup_required: cleanup_required(worker_id, provider_ref),
        }
    }
}

/// Decision for an online launch whose presence expired.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PresenceExpiryDecision {
    /// Return to provisioning for another claim.
    Requeue,
    /// Terminalize at the failure threshold.
    Fail {
        /// Whether cleanup is required after this transition.
        cleanup_required: bool,
    },
}

/// Decides what a stale online launch becomes when its presence expires.
#[must_use]
pub const fn presence_expiry_decision(
    consecutive_failures: i32,
    failure_threshold: i32,
    current_cleanup_required: bool,
    has_resource: bool,
) -> PresenceExpiryDecision {
    if consecutive_failures >= failure_threshold {
        PresenceExpiryDecision::Fail {
            cleanup_required: current_cleanup_required || has_resource,
        }
    } else {
        PresenceExpiryDecision::Requeue
    }
}
