// SPDX-License-Identifier: Apache-2.0

//! Environment worker auto-launch state, launch backoff, and label rules.
//!
//! Every rule here is pure: no I/O, no clock, no database. The storage layer
//! translates these values into transactions, and the HTTP layer maps them to
//! stable `details.error_code` strings.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

mod decision;
mod tests;

pub use decision::{
    BackoffFailure, CredentialRevocationReason, FailureReportOutcome, MAX_CLAIM_BATCH,
    PresenceExpiryDecision, ReportAction, StopDecision, TerminalFailure, WorkerFailureInput,
    blocked_by_launch_id, claim_batch_limit, claim_state, claim_work_batch, cleanup_required,
    desired_running_requires_replacement, is_active_launch_state, presence_expiry_decision,
    report_action, stop_decision, worker_failure_outcome,
};

/// Desired worker state for one Environment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerDesiredState {
    /// A worker should be running for the Environment.
    Running,
    /// No worker should be running for the Environment.
    Stopped,
}

impl WorkerDesiredState {
    /// Stable wire representation.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Stopped => "stopped",
        }
    }

    /// Parses a wire value.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "running" => Some(Self::Running),
            "stopped" => Some(Self::Stopped),
            _ => None,
        }
    }
}

/// Lifecycle state of one concrete launch request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerLaunchState {
    /// Durable launch intent exists; no launcher owns it.
    Requested,
    /// Claimed by a launcher under a lease; worker not yet observed online.
    Provisioning,
    /// A launch-credential poll with a worker id was observed recently.
    Online,
    /// Launcher reported failure at the threshold, or the launch had reached it.
    Failed,
    /// Desired stopped, archived, or superseded; cleanup may still be pending.
    Stopped,
}

impl WorkerLaunchState {
    /// All launch states in lifecycle order.
    pub const ALL: [Self; 5] = [
        Self::Requested,
        Self::Provisioning,
        Self::Online,
        Self::Failed,
        Self::Stopped,
    ];

    /// Stable wire representation.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Requested => "requested",
            Self::Provisioning => "provisioning",
            Self::Online => "online",
            Self::Failed => "failed",
            Self::Stopped => "stopped",
        }
    }

    /// Parses a wire value.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "requested" => Some(Self::Requested),
            "provisioning" => Some(Self::Provisioning),
            "online" => Some(Self::Online),
            "failed" => Some(Self::Failed),
            "stopped" => Some(Self::Stopped),
            _ => None,
        }
    }

    /// Whether this state is terminal.
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Failed | Self::Stopped)
    }

    /// Whether this state occupies an active-worker slot.
    #[must_use]
    pub const fn occupies_slot(self) -> bool {
        matches!(self, Self::Requested | Self::Provisioning | Self::Online)
    }
}

/// Reason a launch reached a terminal state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LaunchTerminalReason {
    /// Replaced by a newer launch for a profile change or retry.
    Superseded,
    /// Desired state was set to stopped.
    DesiredStopped,
    /// The Environment was archived.
    EnvironmentArchived,
    /// The Workspace was archived.
    WorkspaceArchived,
    /// Server-evaluated consecutive failure threshold was reached.
    FailureThreshold,
    /// Launcher reported a terminal condition (for example `unknown_profile`).
    LauncherReported,
}

impl LaunchTerminalReason {
    /// Stable wire representation.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Superseded => "superseded",
            Self::DesiredStopped => "desired_stopped",
            Self::EnvironmentArchived => "environment_archived",
            Self::WorkspaceArchived => "workspace_archived",
            Self::FailureThreshold => "failure_threshold",
            Self::LauncherReported => "launcher_reported",
        }
    }

    /// Parses a wire value.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "superseded" => Some(Self::Superseded),
            "desired_stopped" => Some(Self::DesiredStopped),
            "environment_archived" => Some(Self::EnvironmentArchived),
            "workspace_archived" => Some(Self::WorkspaceArchived),
            "failure_threshold" => Some(Self::FailureThreshold),
            "launcher_reported" => Some(Self::LauncherReported),
            _ => None,
        }
    }
}

/// Launcher report event for a claimed launch lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LauncherReportEvent {
    /// The launcher started a worker process/container.
    WorkerStarted,
    /// The launcher adopted an existing live provider resource.
    Adopted,
    /// Lease renewal and optional attribution repair.
    Progress,
    /// Worker start/run failed.
    WorkerFailed,
    /// Graceful launcher shutdown; clears the lease without terminalizing.
    Release,
    /// Cleanup of a terminal launch completed.
    Stopped,
}

impl LauncherReportEvent {
    /// Stable wire representation.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WorkerStarted => "worker_started",
            Self::Adopted => "adopted",
            Self::Progress => "progress",
            Self::WorkerFailed => "worker_failed",
            Self::Release => "release",
            Self::Stopped => "stopped",
        }
    }

    /// Parses a wire value.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "worker_started" => Some(Self::WorkerStarted),
            "adopted" => Some(Self::Adopted),
            "progress" => Some(Self::Progress),
            "worker_failed" => Some(Self::WorkerFailed),
            "release" => Some(Self::Release),
            "stopped" => Some(Self::Stopped),
            _ => None,
        }
    }
}

/// Closed set of launch failure codes reported by a launcher.
pub const LAUNCH_ERROR_CODES: [&str; 5] = [
    "process_exit",
    "provider_error",
    "boot_failure",
    "presence_timeout",
    "unknown_profile",
];

/// Maximum byte length for launcher labels and identifiers.
pub const LABEL_MAX_BYTES: usize = 128;
/// Maximum byte length for a launcher-reported error code.
pub const ERROR_CODE_MAX_BYTES: usize = 64;
/// Maximum byte length for a launcher-reported error message.
pub const ERROR_MESSAGE_MAX_BYTES: usize = 512;

/// Missing, malformed, or unaccepted launcher bearer credential.
pub const LAUNCHER_UNAUTHORIZED: &str = "launcher_unauthorized";
/// Launcher plane disabled (`MA_WORKER_LAUNCH_ENABLED=false`).
pub const LAUNCH_DISABLED: &str = "launch_disabled";
/// Malformed body, missing JSON content type, or invalid report values.
pub const LAUNCH_EVENT_INVALID: &str = "launch_event_invalid";
/// Unknown `launch_request_id`.
pub const LAUNCH_NOT_FOUND: &str = "launch_not_found";
/// Missing, expired, or superseded launch lease.
pub const LAUNCH_LEASE_LOST: &str = "launch_lease_lost";
/// Operation rejected by the current launch state.
pub const LAUNCH_NOT_CLAIMABLE: &str = "launch_not_claimable";
/// Concurrent launch state or credential conflict.
pub const LAUNCH_STATE_CONFLICT: &str = "launch_state_conflict";

/// Provider label key for the Workspace id.
pub const LABEL_WORKSPACE_ID: &str = "runtide-workspace-id";
/// Provider label key for the Environment id.
pub const LABEL_ENVIRONMENT_ID: &str = "runtide-environment-id";
/// Provider label key for the launch request id.
pub const LABEL_LAUNCH_REQUEST_ID: &str = "runtide-launch-request-id";
/// Provider label key for the profile name.
pub const LABEL_PROFILE: &str = "runtide-profile";

/// Normalizes a launcher-reported error code into the closed set.
///
/// An unrecognized code becomes `provider_error`; `None` also becomes
/// `provider_error`.
#[must_use]
pub fn normalize_launch_error_code(code: Option<&str>) -> &'static str {
    match code {
        Some("process_exit") => "process_exit",
        Some("boot_failure") => "boot_failure",
        Some("presence_timeout") => "presence_timeout",
        Some("unknown_profile") => "unknown_profile",
        Some("provider_error") | Some(_) | None => "provider_error",
    }
}

/// Server-owned crash-loop backoff and failure threshold settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaunchBackoffConfig {
    /// First retry delay before jitter, in milliseconds.
    pub initial_ms: u64,
    /// Delay ceiling after doubling, in milliseconds.
    pub max_ms: u64,
    /// `consecutive_failures` at which the launch becomes `failed`.
    pub failure_threshold: i32,
}

impl LaunchBackoffConfig {
    /// Deterministic nominal delay before jitter:
    /// `min(max_ms, initial_ms * 2^(consecutive_failures - 1))`.
    ///
    /// Values below 1 behave like the first attempt.
    #[must_use]
    pub fn nominal_ms(&self, consecutive_failures: i32) -> u64 {
        if self.initial_ms == 0 {
            return 0;
        }
        let exponent = u32::try_from(consecutive_failures.max(1) - 1).unwrap_or(u32::MAX);
        let multiplier = 1_u128.checked_shl(exponent).unwrap_or(u128::MAX);
        let scaled = u128::from(self.initial_ms).saturating_mul(multiplier);
        let capped = scaled.min(u128::from(self.max_ms));
        u64::try_from(capped).unwrap_or(self.max_ms)
    }

    /// Deterministic bounded delay with hash jitter in `[0.5 * nominal, nominal)`.
    ///
    /// The jitter factor is `0.5 + 0.5 * (n mod 1000 / 1000)` where `n` is the
    /// first four bytes (big-endian) of the SHA-256 digest of
    /// `<launch_request_id>:<consecutive_failures>`, so replicas compute the
    /// same retry time without a random source.
    #[must_use]
    pub fn delay_ms(&self, launch_request_id: &str, consecutive_failures: i32) -> u64 {
        let nominal = self.nominal_ms(consecutive_failures);
        if nominal == 0 {
            return 0;
        }
        let mut hasher = Sha256::new();
        hasher.update(launch_request_id.as_bytes());
        hasher.update(b":");
        hasher.update(consecutive_failures.to_string().as_bytes());
        let digest = hasher.finalize();
        let n = u32::from_be_bytes([digest[0], digest[1], digest[2], digest[3]]);
        let factor_units = 1000_u64 + u64::from(n % 1000);
        let scaled = u128::from(nominal).saturating_mul(u128::from(factor_units)) / 2000;
        u64::try_from(scaled).unwrap_or(u64::MAX)
    }
}

/// Validates the daemon-owned opaque profile name:
/// `^[a-z0-9][a-z0-9._-]{0,63}$`.
#[must_use]
pub fn is_valid_profile_name(profile: &str) -> bool {
    let bytes = profile.as_bytes();
    if bytes.is_empty() || bytes.len() > 64 {
        return false;
    }
    let first = bytes[0];
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return false;
    }
    bytes[1..].iter().all(|byte| {
        byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'.' | b'_' | b'-')
    })
}

/// Derives the stable label-safe worker id for a launch request:
/// `ma-worker-launcher-<last 12 characters of launch_request_id>`.
///
/// The trailing characters are used because time-ordered identifiers
/// (UUIDv7) carry their creation timestamp in the leading characters;
/// truncating the front would give every launch created in the same
/// millisecond the same worker id.
#[must_use]
pub fn derived_worker_id(launch_request_id: &str) -> String {
    let suffix = launch_request_id
        .strip_prefix("launch_")
        .unwrap_or(launch_request_id);
    let start = suffix
        .char_indices()
        .rev()
        .nth(11)
        .map_or(0, |(index, _)| index);
    format!("ma-worker-launcher-{}", &suffix[start..])
}

/// Whether a value matches the shared launcher label/id bound:
/// `^[A-Za-z0-9._-]{1,128}$`, excluding `.` and `..`.
#[must_use]
pub fn is_label_safe(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.is_empty() || bytes.len() > LABEL_MAX_BYTES || value == "." || value == ".." {
        return false;
    }
    bytes
        .iter()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

/// Validates a launch request identifier for path, URL, and cursor safety.
#[must_use]
pub fn is_valid_launch_id(value: &str) -> bool {
    value.starts_with("launch_") && is_label_safe(value)
}

/// Truncates a UTF-8 string to at most `max_bytes` on a character boundary.
#[must_use]
pub fn truncate_utf8(value: &str, max_bytes: usize) -> &str {
    if value.len() <= max_bytes {
        return value;
    }
    let mut end = max_bytes;
    while end > 0 && !value.is_char_boundary(end) {
        end -= 1;
    }
    &value[..end]
}
