// SPDX-License-Identifier: Apache-2.0

//! Core data shapes for Environment worker launch storage.

use ma_domain::{LaunchTerminalReason, WorkerDesiredState, WorkerLaunchState};
use time::OffsetDateTime;

use crate::StoreError;

/// Column list shared by launch `SELECT`/`RETURNING` statements.
pub(crate) const LAUNCH_COLUMNS: &str = "id, workspace_id, environment_id, revision, profile, \
    state, is_current, worker_id, provider_ref, lease_owner, lease_token_hash, \
    lease_generation, lease_expires_at, attempt_count, consecutive_failures, next_attempt_at, \
    last_error_code, last_error_message, first_online_at, last_online_at, \
    blocked_by_launch_id, cleanup_required, terminal_reason, requested_at, claimed_at, \
    finished_at, updated_at";

/// Admission and global cap settings supplied by the server configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerLaunchAdmissionConfig {
    /// Per-Workspace active worker cap used when no `workspace_limits` row or value is set.
    pub default_max_active_per_workspace: i32,
    /// Deployment-wide concurrent launch/provisioning/online cap enforced at claim time.
    pub global_cap: i64,
    /// Deployment-wide bound on the `requested` backlog.
    pub queue_cap: i64,
}

/// Input for `PUT .../worker-desired-state` storage.
#[derive(Debug, Clone, Copy)]
pub struct SetWorkerDesiredState<'a> {
    /// Owning Workspace.
    pub workspace_id: &'a str,
    /// Target Environment.
    pub environment_id: &'a str,
    /// Requested desired state.
    pub desired_state: WorkerDesiredState,
    /// Requested profile; `None` resolves to `default_profile`.
    pub profile: Option<&'a str>,
    /// Deployment default profile name.
    pub default_profile: &'a str,
    /// Audit actor label.
    pub actor: &'a str,
    /// Acting Workspace principal id.
    pub principal_id: Option<&'a str>,
    /// Admission limits.
    pub admission: &'a WorkerLaunchAdmissionConfig,
}

/// Input for `POST .../worker-retry` storage.
#[derive(Debug, Clone, Copy)]
pub struct RetryWorkerLaunch<'a> {
    /// Owning Workspace.
    pub workspace_id: &'a str,
    /// Target Environment.
    pub environment_id: &'a str,
    /// Deployment default profile name.
    pub default_profile: &'a str,
    /// Audit actor label.
    pub actor: &'a str,
    /// Acting Workspace principal id.
    pub principal_id: Option<&'a str>,
    /// Admission limits.
    pub admission: &'a WorkerLaunchAdmissionConfig,
}

/// Desired-state projection for one Environment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerDesiredStateView {
    /// Environment identifier.
    pub environment_id: String,
    /// Stored desired state (`stopped` when no row exists).
    pub desired_state: WorkerDesiredState,
    /// Effective desired state after the archive gate (`running` only while active).
    pub effective_state: WorkerDesiredState,
    /// Archive gate value (`active`, `environment_archived`, or `workspace_archived`).
    pub state_gate: String,
    /// Stored or default profile name.
    pub profile: String,
    /// Monotonic revision (`0` when no row exists).
    pub revision: i64,
    /// Last update timestamp, if a row exists.
    pub updated_at: Option<OffsetDateTime>,
}

/// Full launch row projection without credential or lease material.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerLaunch {
    /// Launch request identifier (`launch_...`).
    pub launch_request_id: String,
    /// Owning Workspace.
    pub workspace_id: String,
    /// Target Environment.
    pub environment_id: String,
    /// Desired-state revision this launch was created for.
    pub revision: i64,
    /// Opaque launcher profile name.
    pub profile: String,
    /// Launch lifecycle state.
    pub state: WorkerLaunchState,
    /// Whether this launch is the Environment's current launch.
    pub is_current: bool,
    /// Worker identifier reported by the launcher.
    pub worker_id: Option<String>,
    /// Provider resource reference reported by the launcher.
    pub provider_ref: Option<String>,
    /// Launcher identity label holding the lease, if any.
    pub lease_owner: Option<String>,
    /// Monotonic lease generation.
    pub lease_generation: i64,
    /// Lease expiration timestamp, if a lease exists.
    pub lease_expires_at: Option<OffsetDateTime>,
    /// Cumulative attempts over the launch lifetime.
    pub attempt_count: i32,
    /// Consecutive failures since the last observed online presence.
    pub consecutive_failures: i32,
    /// Earliest next allowed attempt, when backing off.
    pub next_attempt_at: Option<OffsetDateTime>,
    /// Closed-set or normalized error code from the last failure.
    pub last_error_code: Option<String>,
    /// Bounded error message from the last failure.
    pub last_error_message: Option<String>,
    /// First time a launch-credential poll marked the launch online.
    pub first_online_at: Option<OffsetDateTime>,
    /// Most recent online transition timestamp.
    pub last_online_at: Option<OffsetDateTime>,
    /// Launch whose cleanup must complete before this one is claimable.
    pub blocked_by_launch_id: Option<String>,
    /// Whether a provider resource may still need cleanup.
    pub cleanup_required: bool,
    /// Terminal reason for `failed`/`stopped` launches.
    pub terminal_reason: Option<LaunchTerminalReason>,
    /// Creation timestamp of the launch request.
    pub requested_at: OffsetDateTime,
    /// First claim timestamp.
    pub claimed_at: Option<OffsetDateTime>,
    /// Terminal timestamp, or cleanup completion timestamp.
    pub finished_at: Option<OffsetDateTime>,
    /// Row update timestamp.
    pub updated_at: OffsetDateTime,
}

/// Launch bound to a worker poll credential and optional extension labels.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WorkerPollAttribution<'a> {
    /// Authenticated environment key record id (`Principal::EnvironmentKey`).
    pub environment_key_id: Option<&'a str>,
    /// Optional `x-runtide-launch-request-id` header value.
    pub launch_request_id_header: Option<&'a str>,
    /// Optional self-reported worker type header.
    pub worker_type: Option<&'a str>,
    /// Optional self-reported sandbox provider header.
    pub sandbox_provider: Option<&'a str>,
    /// Optional self-reported runtime version header.
    pub runtime_version: Option<&'a str>,
}

/// Database row for a launch, decoded before domain conversion.
#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct RawWorkerLaunchRow {
    pub id: String,
    pub workspace_id: String,
    pub environment_id: String,
    pub revision: i64,
    pub profile: String,
    pub state: String,
    pub is_current: bool,
    pub worker_id: Option<String>,
    pub provider_ref: Option<String>,
    pub lease_owner: Option<String>,
    pub lease_token_hash: Option<Vec<u8>>,
    pub lease_generation: i64,
    pub lease_expires_at: Option<OffsetDateTime>,
    pub attempt_count: i32,
    pub consecutive_failures: i32,
    pub next_attempt_at: Option<OffsetDateTime>,
    pub last_error_code: Option<String>,
    pub last_error_message: Option<String>,
    pub first_online_at: Option<OffsetDateTime>,
    pub last_online_at: Option<OffsetDateTime>,
    pub blocked_by_launch_id: Option<String>,
    pub cleanup_required: bool,
    pub terminal_reason: Option<String>,
    pub requested_at: OffsetDateTime,
    pub claimed_at: Option<OffsetDateTime>,
    pub finished_at: Option<OffsetDateTime>,
    pub updated_at: OffsetDateTime,
}

impl RawWorkerLaunchRow {
    pub(crate) fn into_public(self) -> Result<WorkerLaunch, StoreError> {
        let state = WorkerLaunchState::parse(&self.state)
            .ok_or_else(|| StoreError::Invalid(format!("unknown launch state {:?}", self.state)))?;
        let terminal_reason = match self.terminal_reason.as_deref() {
            None => None,
            Some(value) => Some(LaunchTerminalReason::parse(value).ok_or_else(|| {
                StoreError::Invalid(format!("unknown terminal reason {value:?}"))
            })?),
        };
        Ok(WorkerLaunch {
            launch_request_id: self.id,
            workspace_id: self.workspace_id,
            environment_id: self.environment_id,
            revision: self.revision,
            profile: self.profile,
            state,
            is_current: self.is_current,
            worker_id: self.worker_id,
            provider_ref: self.provider_ref,
            lease_owner: self.lease_owner,
            lease_generation: self.lease_generation,
            lease_expires_at: self.lease_expires_at,
            attempt_count: self.attempt_count,
            consecutive_failures: self.consecutive_failures,
            next_attempt_at: self.next_attempt_at,
            last_error_code: self.last_error_code,
            last_error_message: self.last_error_message,
            first_online_at: self.first_online_at,
            last_online_at: self.last_online_at,
            blocked_by_launch_id: self.blocked_by_launch_id,
            cleanup_required: self.cleanup_required,
            terminal_reason,
            requested_at: self.requested_at,
            claimed_at: self.claimed_at,
            finished_at: self.finished_at,
            updated_at: self.updated_at,
        })
    }
}

/// Raw desired-state row.
#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct RawDesiredStateRow {
    pub environment_id: String,
    pub desired_state: String,
    pub profile: String,
    pub revision: i64,
    pub state_gate: String,
    pub updated_at: OffsetDateTime,
}

impl RawDesiredStateRow {
    pub(crate) fn into_view(self) -> Result<WorkerDesiredStateView, StoreError> {
        let desired_state = WorkerDesiredState::parse(&self.desired_state).ok_or_else(|| {
            StoreError::Invalid(format!("unknown desired state {:?}", self.desired_state))
        })?;
        let effective_state =
            if desired_state == WorkerDesiredState::Running && self.state_gate == "active" {
                WorkerDesiredState::Running
            } else {
                WorkerDesiredState::Stopped
            };
        Ok(WorkerDesiredStateView {
            environment_id: self.environment_id,
            desired_state,
            effective_state,
            state_gate: self.state_gate,
            profile: self.profile,
            revision: self.revision,
            updated_at: Some(self.updated_at),
        })
    }
}

pub(crate) fn implicit_desired_state(
    environment_id: &str,
    default_profile: &str,
) -> WorkerDesiredStateView {
    WorkerDesiredStateView {
        environment_id: environment_id.to_owned(),
        desired_state: WorkerDesiredState::Stopped,
        effective_state: WorkerDesiredState::Stopped,
        state_gate: "active".to_owned(),
        profile: default_profile.to_owned(),
        revision: 0,
        updated_at: None,
    }
}

pub(crate) fn sanitize_worker_label(value: Option<&str>) -> Option<String> {
    let value = value?;
    if value.is_empty() || value.len() > 64 {
        tracing::debug!(len = value.len(), "dropping worker label outside bounds");
        return None;
    }
    if !value.bytes().all(|byte| (0x20..=0x7e).contains(&byte)) {
        tracing::debug!("dropping worker label with non-printable bytes");
        return None;
    }
    Some(value.to_owned())
}

pub(crate) fn now_plus_seconds(now: OffsetDateTime, seconds: i64) -> OffsetDateTime {
    now.checked_add(time::Duration::seconds(seconds))
        .unwrap_or(now)
}
