// SPDX-License-Identifier: Apache-2.0

//! Internal launcher API domain-typed request and response structs.
//!
//! Wire serialization and RFC 3339 timestamp parsing live in `ma-api::launcher`;
//! this module wraps plaintext secrets in [`SecretString`] and parses closed-set
//! state enums from `ma-domain`.

use std::collections::BTreeMap;
use std::fmt;

use ma_api::launcher::{
    ClaimBatchResponse, ClaimedLaunchWire, CredentialResponseWire, ReportResponseWire,
    SnapshotResponseWire, SnapshotRowWire,
};
use ma_domain::{LauncherReportEvent, WorkerDesiredState, WorkerLaunchState};
use secrecy::SecretString;
use time::OffsetDateTime;

pub use ma_api::launcher::parse_timestamp;
pub use ma_domain::LauncherReportEvent as ReportEvent;
pub use ma_domain::{WorkerDesiredState as DesiredState, WorkerLaunchState as LaunchState};

/// Request body for `POST /internal/launcher/claims`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimRequest {
    /// Requested claim batch size (1..=8).
    pub limit: i64,
    /// Stable launcher identity used as lease owner.
    pub lease_owner: String,
}

/// One claimed launch from the server.
#[derive(Clone)]
pub struct ClaimedLaunch {
    /// Launch request id.
    pub launch_request_id: String,
    /// Workspace id.
    pub workspace_id: String,
    /// Environment id.
    pub environment_id: String,
    /// Desired-state revision.
    pub revision: i64,
    /// Profile name.
    pub profile: String,
    /// Server launch state.
    pub state: WorkerLaunchState,
    /// Whether this claim is for cleanup-only confirmation.
    pub cleanup_only: bool,
    /// Worker id already recorded on the launch row.
    pub worker_id: Option<String>,
    /// Provider reference already recorded on the launch row.
    pub provider_ref: Option<String>,
    /// Lease token, kept only in memory.
    pub lease_token: SecretString,
    /// Lease owner recorded on the row.
    pub lease_owner: Option<String>,
    /// Monotonic lease generation.
    pub lease_generation: i64,
    /// Server-issued lease TTL in seconds.
    pub lease_ttl_seconds: i64,
    /// Lease expiry timestamp.
    pub lease_expires_at: Option<OffsetDateTime>,
    /// Server-computed next retry timestamp.
    pub next_attempt_at: Option<OffsetDateTime>,
    /// Cumulative attempt count.
    pub attempt_count: i32,
    /// Consecutive failure count.
    pub consecutive_failures: i32,
    /// Last failure code.
    pub last_error_code: Option<String>,
    /// Last failure message.
    pub last_error_message: Option<String>,
    /// Whether an active launch credential exists.
    pub credential_active: bool,
    /// Provider labels from the server row.
    pub labels: BTreeMap<String, String>,
}

impl fmt::Debug for ClaimedLaunch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ClaimedLaunch")
            .field("launch_request_id", &self.launch_request_id)
            .field("workspace_id", &self.workspace_id)
            .field("environment_id", &self.environment_id)
            .field("profile", &self.profile)
            .field("state", &self.state)
            .field("cleanup_only", &self.cleanup_only)
            .field("worker_id", &self.worker_id)
            .field("provider_ref", &self.provider_ref)
            .field("lease_token", &"<redacted>")
            .field("lease_generation", &self.lease_generation)
            .field("lease_ttl_seconds", &self.lease_ttl_seconds)
            .finish()
    }
}

impl TryFrom<ClaimedLaunchWire> for ClaimedLaunch {
    type Error = String;

    fn try_from(wire: ClaimedLaunchWire) -> Result<Self, Self::Error> {
        let state = parse_launch_state(&wire.state)?;
        Ok(Self {
            launch_request_id: wire.launch_request_id,
            workspace_id: wire.workspace_id,
            environment_id: wire.environment_id,
            revision: wire.revision,
            profile: wire.profile,
            state,
            cleanup_only: wire.cleanup_only,
            worker_id: wire.worker_id,
            provider_ref: wire.provider_ref,
            lease_token: SecretString::from(wire.lease_token),
            lease_owner: wire.lease_owner,
            lease_generation: wire.lease_generation,
            lease_ttl_seconds: wire.lease_ttl_seconds,
            lease_expires_at: wire.lease_expires_at,
            next_attempt_at: wire.next_attempt_at,
            attempt_count: wire.attempt_count,
            consecutive_failures: wire.consecutive_failures,
            last_error_code: wire.last_error_code,
            last_error_message: wire.last_error_message,
            credential_active: wire.credential_active,
            labels: wire.labels,
        })
    }
}

/// Response body for `POST /internal/launcher/claims`.
#[derive(Debug, Clone)]
pub struct ClaimBatch {
    /// Claimed launches in server order.
    pub launches: Vec<ClaimedLaunch>,
    /// Global requested queue depth.
    pub queue_depth: i64,
    /// Global active launch count.
    pub global_active: i64,
    /// Global active cap.
    pub global_cap: i64,
}

impl TryFrom<ClaimBatchResponse> for ClaimBatch {
    type Error = String;

    fn try_from(wire: ClaimBatchResponse) -> Result<Self, Self::Error> {
        let launches = wire
            .launches
            .into_iter()
            .map(ClaimedLaunch::try_from)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            launches,
            queue_depth: wire.queue_depth,
            global_active: wire.global_active,
            global_cap: wire.global_cap,
        })
    }
}

/// Request body for `POST .../reports`.
#[derive(Clone)]
pub struct ReportRequest {
    /// Lease token.
    pub lease_token: SecretString,
    /// Report event.
    pub event: LauncherReportEvent,
    /// Optional worker id.
    pub worker_id: Option<String>,
    /// Optional provider reference.
    pub provider_ref: Option<String>,
    /// Optional closed-set error code.
    pub error_code: Option<String>,
    /// Optional bounded error message.
    pub error_message: Option<String>,
}

impl fmt::Debug for ReportRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ReportRequest")
            .field("lease_token", &"<redacted>")
            .field("event", &self.event)
            .field("worker_id", &self.worker_id)
            .field("provider_ref", &self.provider_ref)
            .field("error_code", &self.error_code)
            .finish()
    }
}

/// Response body for `POST .../reports`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReportResponse {
    /// Current launch state.
    pub state: WorkerLaunchState,
    /// Cumulative attempt count.
    pub attempt_count: i32,
    /// Consecutive failure count.
    pub consecutive_failures: i32,
    /// Next retry timestamp.
    pub next_attempt_at: Option<OffsetDateTime>,
    /// Server-issued lease TTL in seconds.
    pub lease_ttl_seconds: i64,
    /// Lease expiry timestamp.
    pub lease_expires_at: Option<OffsetDateTime>,
    /// Lease generation after the report.
    pub lease_generation: i64,
    /// Whether provider cleanup is still required.
    pub cleanup_required: bool,
    /// Last failure code.
    pub last_error_code: Option<String>,
    /// Last failure message.
    pub last_error_message: Option<String>,
}

impl TryFrom<ReportResponseWire> for ReportResponse {
    type Error = String;

    fn try_from(wire: ReportResponseWire) -> Result<Self, Self::Error> {
        let state = parse_launch_state(&wire.state)?;
        Ok(Self {
            state,
            attempt_count: wire.attempt_count,
            consecutive_failures: wire.consecutive_failures,
            next_attempt_at: wire.next_attempt_at,
            lease_ttl_seconds: wire.lease_ttl_seconds,
            lease_expires_at: wire.lease_expires_at,
            lease_generation: wire.lease_generation,
            cleanup_required: wire.cleanup_required,
            last_error_code: wire.last_error_code,
            last_error_message: wire.last_error_message,
        })
    }
}

/// Request body for `POST .../credentials`.
#[derive(Clone)]
pub struct CredentialRequest {
    /// Lease token.
    pub lease_token: SecretString,
    /// Optional worker id.
    pub worker_id: Option<String>,
    /// Whether this request rotates an existing credential.
    pub rotate: bool,
}

impl fmt::Debug for CredentialRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CredentialRequest")
            .field("lease_token", &"<redacted>")
            .field("worker_id", &self.worker_id)
            .field("rotate", &self.rotate)
            .finish()
    }
}

/// Response body for `POST .../credentials`.
#[derive(Clone)]
pub struct IssuedCredential {
    /// Launch request id.
    pub launch_request_id: String,
    /// Credential id.
    pub credential_id: String,
    /// Plaintext worker credential, returned once.
    pub environment_key: SecretString,
    /// Environment id.
    pub environment_id: String,
    /// Revoked prior credential id, if any.
    pub revoked_credential_id: Option<String>,
    /// Issue timestamp.
    pub issued_at: OffsetDateTime,
}

impl fmt::Debug for IssuedCredential {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IssuedCredential")
            .field("launch_request_id", &self.launch_request_id)
            .field("credential_id", &self.credential_id)
            .field("environment_key", &"<redacted>")
            .field("environment_id", &self.environment_id)
            .field("revoked_credential_id", &self.revoked_credential_id)
            .field("issued_at", &self.issued_at)
            .finish()
    }
}

impl From<CredentialResponseWire> for IssuedCredential {
    fn from(wire: CredentialResponseWire) -> Self {
        Self {
            launch_request_id: wire.launch_request_id,
            credential_id: wire.credential_id,
            environment_key: SecretString::from(wire.environment_key),
            environment_id: wire.environment_id,
            revoked_credential_id: wire.revoked_credential_id,
            issued_at: wire.issued_at,
        }
    }
}

/// Query parameters for `GET /internal/launcher/snapshot`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotQuery {
    /// Page size clamped by the server to 1..=500.
    pub limit: i64,
    /// Opaque keyset cursor from a previous page.
    pub cursor: Option<String>,
}

/// One launch row from a snapshot page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotRow {
    /// Launch request id.
    pub launch_request_id: String,
    /// Workspace id.
    pub workspace_id: String,
    /// Environment id.
    pub environment_id: String,
    /// Desired-state revision.
    pub revision: i64,
    /// Profile name.
    pub profile: String,
    /// Launch state.
    pub state: WorkerLaunchState,
    /// Whether this is the current launch for the Environment.
    pub is_current: bool,
    /// Desired state.
    pub desired_state: WorkerDesiredState,
    /// Effective desired state after gates.
    pub effective_desired_state: WorkerDesiredState,
    /// Archive state gate.
    pub state_gate: String,
    /// Whether provider cleanup is pending.
    pub cleanup_required: bool,
    /// Blocking predecessor launch id.
    pub blocked_by_launch_id: Option<String>,
    /// Recorded worker id.
    pub worker_id: Option<String>,
    /// Recorded provider reference.
    pub provider_ref: Option<String>,
    /// Labels recorded on the row.
    pub labels: BTreeMap<String, String>,
    /// Next retry timestamp.
    pub next_attempt_at: Option<OffsetDateTime>,
    /// Lease expiry timestamp.
    pub lease_expires_at: Option<OffsetDateTime>,
    /// Whether an active launch credential exists.
    pub credential_active: bool,
    /// Latest launch-credential presence observation for the Environment.
    pub presence_last_seen_at: Option<OffsetDateTime>,
    /// Request timestamp.
    pub requested_at: OffsetDateTime,
    /// Last update timestamp.
    pub updated_at: OffsetDateTime,
}

impl TryFrom<SnapshotRowWire> for SnapshotRow {
    type Error = String;

    fn try_from(wire: SnapshotRowWire) -> Result<Self, Self::Error> {
        let state = parse_launch_state(&wire.state)?;
        let desired_state = parse_desired_state(&wire.desired_state)?;
        let effective_desired_state = parse_desired_state(&wire.effective_desired_state)?;
        Ok(Self {
            launch_request_id: wire.launch_request_id,
            workspace_id: wire.workspace_id,
            environment_id: wire.environment_id,
            revision: wire.revision,
            profile: wire.profile,
            state,
            is_current: wire.is_current,
            desired_state,
            effective_desired_state,
            state_gate: wire.state_gate,
            cleanup_required: wire.cleanup_required,
            blocked_by_launch_id: wire.blocked_by_launch_id,
            worker_id: wire.worker_id,
            provider_ref: wire.provider_ref,
            labels: wire.labels,
            next_attempt_at: wire.next_attempt_at,
            lease_expires_at: wire.lease_expires_at,
            credential_active: wire.credential_active,
            presence_last_seen_at: wire.presence_last_seen_at,
            requested_at: wire.requested_at,
            updated_at: wire.updated_at,
        })
    }
}

/// Response body for `GET /internal/launcher/snapshot`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
    /// Snapshot rows.
    pub launches: Vec<SnapshotRow>,
    /// Opaque cursor for the next page, if more rows exist.
    pub next_cursor: Option<String>,
    /// Server timestamp for the snapshot.
    pub server_time: OffsetDateTime,
}

impl TryFrom<SnapshotResponseWire> for Snapshot {
    type Error = String;

    fn try_from(wire: SnapshotResponseWire) -> Result<Self, Self::Error> {
        let launches = wire
            .launches
            .into_iter()
            .map(SnapshotRow::try_from)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            launches,
            next_cursor: wire.next_cursor,
            server_time: wire.server_time,
        })
    }
}

/// Formats a timestamp using the API wire format.
#[must_use]
pub fn wire_timestamp(value: OffsetDateTime) -> String {
    ma_api::format_timestamp(value)
}

fn parse_launch_state(value: &str) -> Result<WorkerLaunchState, String> {
    WorkerLaunchState::parse(value).ok_or_else(|| format!("unknown launch state {value:?}"))
}

fn parse_desired_state(value: &str) -> Result<WorkerDesiredState, String> {
    WorkerDesiredState::parse(value).ok_or_else(|| format!("unknown desired state {value:?}"))
}
