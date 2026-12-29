// SPDX-License-Identifier: Apache-2.0

//! Internal reconcile loop state and timer helpers.

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use ma_domain::{WorkerDesiredState, WorkerLaunchState};
use secrecy::SecretString;
use time::OffsetDateTime;

use crate::client::{ClaimedLaunch, ReportResponse, SnapshotRow};
use crate::provider::{ProviderResource, provider_labels};
use crate::work_root::ProviderFile;

/// Presence freshness window reused from the Environment work stats active window (§9.3).
pub(super) const PRESENCE_FRESH_SECONDS: i64 = 30;
/// Unknown work-root directory retention window mirroring the default history retention (§11.2).
pub(super) const UNKNOWN_DIR_RETENTION_DAYS: i64 = 30;

/// Local phase of one managed launch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ManagedPhase {
    /// Waiting for a server-computed retry deadline.
    Backoff {
        /// Next attempt timestamp.
        next_attempt_at: OffsetDateTime,
    },
    /// A provider resource is running and managed by this launcher.
    Running,
}

/// Locally managed launch lease and phase state.
#[derive(Clone)]
pub(super) struct ManagedLaunch {
    pub(super) launch_request_id: String,
    pub(super) workspace_id: String,
    pub(super) environment_id: String,
    pub(super) profile: String,
    pub(super) lease_token: SecretString,
    pub(super) lease_ttl_seconds: i64,
    pub(super) lease_generation: i64,
    pub(super) phase: ManagedPhase,
    pub(super) last_state: WorkerLaunchState,
    pub(super) renew_at: OffsetDateTime,
    pub(super) worker_id: Option<String>,
    pub(super) provider_ref: Option<String>,
    pub(super) adopted: bool,
    pub(super) observed_online: bool,
    pub(super) online_deadline: Option<OffsetDateTime>,
    pub(super) labels: BTreeMap<String, String>,
}

impl fmt::Debug for ManagedLaunch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ManagedLaunch")
            .field("launch_request_id", &self.launch_request_id)
            .field("profile", &self.profile)
            .field("phase", &self.phase)
            .field("last_state", &self.last_state)
            .field("lease_token", &"<redacted>")
            .field("lease_generation", &self.lease_generation)
            .field("lease_ttl_seconds", &self.lease_ttl_seconds)
            .field("worker_id", &self.worker_id)
            .field("provider_ref", &self.provider_ref)
            .field("adopted", &self.adopted)
            .field("observed_online", &self.observed_online)
            .finish()
    }
}

/// Lease renew cadence: `max(1s, lease_ttl_seconds / 3)` from the server-issued TTL.
#[must_use]
pub(super) fn renew_cadence(lease_ttl_seconds: i64) -> time::Duration {
    let seconds = (lease_ttl_seconds / 3).max(1);
    time::Duration::seconds(seconds)
}

/// Duration from `now` until `deadline`, clamped to zero for past deadlines.
#[must_use]
pub(super) fn duration_until(now: OffsetDateTime, deadline: OffsetDateTime) -> Duration {
    let delta = deadline - now;
    if delta.is_negative() {
        return Duration::ZERO;
    }
    let seconds = u64::try_from(delta.whole_seconds()).unwrap_or(0);
    let nanos = u32::try_from(delta.subsec_nanoseconds().max(0)).unwrap_or(0);
    Duration::new(seconds, nanos)
}

/// Whether a snapshot row is a live launch the reaper must not touch.
#[must_use]
pub(super) fn is_live_row(row: &SnapshotRow) -> bool {
    row.effective_desired_state == WorkerDesiredState::Running && row.state.occupies_slot()
}

/// Whether a snapshot row shows the launch is online or polled within the presence window.
#[must_use]
pub(super) fn presence_is_fresh(row: &SnapshotRow, now: OffsetDateTime) -> bool {
    row.state == WorkerLaunchState::Online
        || row
            .presence_last_seen_at
            .is_some_and(|seen| seen >= now - time::Duration::seconds(PRESENCE_FRESH_SECONDS))
}

impl ManagedLaunch {
    pub(super) fn from_claim(claim: &ClaimedLaunch, now: OffsetDateTime) -> Self {
        let ttl = claim.lease_ttl_seconds.max(1);
        Self {
            launch_request_id: claim.launch_request_id.clone(),
            workspace_id: claim.workspace_id.clone(),
            environment_id: claim.environment_id.clone(),
            profile: claim.profile.clone(),
            lease_token: claim.lease_token.clone(),
            lease_ttl_seconds: ttl,
            lease_generation: claim.lease_generation,
            phase: ManagedPhase::Backoff {
                next_attempt_at: now,
            },
            last_state: claim.state,
            renew_at: now + renew_cadence(ttl),
            worker_id: None,
            provider_ref: None,
            adopted: false,
            observed_online: claim.state == WorkerLaunchState::Online,
            online_deadline: None,
            labels: claim.labels.clone(),
        }
    }

    pub(super) fn renew_cadence(&self) -> time::Duration {
        renew_cadence(self.lease_ttl_seconds)
    }

    pub(super) fn update_lease_from_response(
        &mut self,
        response: &ReportResponse,
        now: OffsetDateTime,
    ) {
        self.lease_ttl_seconds = response.lease_ttl_seconds.max(1);
        self.lease_generation = response.lease_generation;
        self.last_state = response.state;
        self.renew_at = now + self.renew_cadence();
    }

    pub(super) fn provider_resource(&self) -> ProviderResource {
        let labels = if self.labels.is_empty() {
            provider_labels(
                &self.workspace_id,
                &self.environment_id,
                &self.launch_request_id,
                &self.profile,
            )
        } else {
            self.labels.clone()
        };
        ProviderResource {
            launch_request_id: self.launch_request_id.clone(),
            provider_ref: self.provider_ref.clone().unwrap_or_default(),
            workspace_id: Some(self.workspace_id.clone()),
            environment_id: Some(self.environment_id.clone()),
            worker_id: self.worker_id.clone(),
            labels,
        }
    }
}

pub(super) fn resource_from_claim(claim: &ClaimedLaunch) -> ProviderResource {
    let labels = if claim.labels.is_empty() {
        provider_labels(
            &claim.workspace_id,
            &claim.environment_id,
            &claim.launch_request_id,
            &claim.profile,
        )
    } else {
        claim.labels.clone()
    };
    ProviderResource {
        launch_request_id: claim.launch_request_id.clone(),
        provider_ref: claim.provider_ref.clone().unwrap_or_default(),
        workspace_id: Some(claim.workspace_id.clone()),
        environment_id: Some(claim.environment_id.clone()),
        worker_id: claim.worker_id.clone(),
        labels,
    }
}

pub(super) fn resource_from_file(file: &ProviderFile, entry: &ManagedLaunch) -> ProviderResource {
    ProviderResource {
        launch_request_id: entry.launch_request_id.clone(),
        provider_ref: file.provider_ref.clone(),
        workspace_id: Some(entry.workspace_id.clone()),
        environment_id: Some(entry.environment_id.clone()),
        worker_id: Some(file.worker_id.clone()),
        labels: file.labels.clone(),
    }
}
