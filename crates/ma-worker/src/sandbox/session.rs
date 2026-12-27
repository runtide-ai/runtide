// SPDX-License-Identifier: Apache-2.0

//! Session-scoped persistent container lifecycle seam (ADR 0040).
//!
//! These are the pure policy pieces used by the persistent container runtime: container identity labels,
//! per-container quotas, lifecycle defaults, fail-closed admission, and orphan-cleanup planning.
//! They make no daemon calls and run offline under fixtures.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use thiserror::Error;

use super::container::{
    DEFAULT_CONTAINER_CPUS, DEFAULT_CONTAINER_MEMORY_MB, DEFAULT_CONTAINER_PIDS_LIMIT,
    validate_container_cpus, validate_container_disk_mb, validate_container_memory_mb,
    validate_container_pids_limit,
};
use super::egress::EgressGatewayState;
use super::runtime::ContainerRuntimeAvailability;

/// Docker label marking a container managed by a Runtide worker.
pub const CONTAINER_LABEL_MANAGED: &str = "runtide.managed";
/// Docker label recording the owning worker id.
pub const CONTAINER_LABEL_WORKER_ID: &str = "runtide.worker_id";
/// Docker label recording the claimed work item id.
pub const CONTAINER_LABEL_WORK_ID: &str = "runtide.work_id";
/// Docker label recording the claim generation that owns the container.
pub const CONTAINER_LABEL_CLAIM_GENERATION: &str = "runtide.claim_generation";

/// Default disk quota for one session container in MiB.
pub const DEFAULT_SESSION_CONTAINER_DISK_MB: u64 = 1024;
/// Default maximum session containers hosted by one worker.
pub const DEFAULT_MAX_SESSION_CONTAINERS_PER_WORKER: usize = 8;
/// Default idle timeout before an unused session container is reclaimed.
pub const DEFAULT_SESSION_IDLE_TIMEOUT: Duration = Duration::from_secs(30 * 60);
/// Default bound for force-removing a session container.
pub const DEFAULT_SESSION_CLEANUP_TIMEOUT: Duration = Duration::from_secs(10);

/// Maximum session containers per worker accepted by validation.
const MAX_SESSION_CONTAINERS_PER_WORKER: usize = 1024;
/// Maximum label value length.
pub(crate) const MAX_LABEL_VALUE_LENGTH: usize = 256;

/// Validation error for session container labels.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum SessionLabelError {
    /// A required label is missing.
    #[error("session container label {field} is missing")]
    Missing {
        /// Missing label key.
        field: &'static str,
    },
    /// A label value is empty, too long, or contains whitespace/control characters.
    #[error("session container label {field} is invalid")]
    Invalid {
        /// Invalid label key.
        field: &'static str,
    },
    /// The container is not marked as managed by Runtide.
    #[error("session container is not marked as managed")]
    NotManaged,
    /// The claim generation label is not a decimal unsigned integer.
    #[error("session container claim generation label is invalid")]
    InvalidClaimGeneration,
}

/// Identity of one active work claim used for session container ownership.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionClaim {
    /// Owning worker process identity.
    pub worker_id: String,
    /// Bound session id for credential and proxy scoping.
    pub session_id: String,
    /// Claimed work item id.
    pub work_id: String,
    /// Claim generation that owns the container.
    pub claim_generation: u64,
}

/// Network metadata observed from the runtime during orphan reconciliation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ObservedNetwork {
    /// Network name used for removal.
    pub name: String,
    /// Network labels.
    pub labels: BTreeMap<String, String>,
}

/// Validated Docker labels identifying one session container owner and claim generation.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct SessionContainerLabels {
    worker_id: String,
    work_id: String,
    claim_generation: u64,
}

impl SessionContainerLabels {
    /// Creates validated labels for a worker, work item, and claim generation.
    pub fn new(
        worker_id: impl Into<String>,
        work_id: impl Into<String>,
        claim_generation: u64,
    ) -> Result<Self, SessionLabelError> {
        let worker_id = worker_id.into();
        let work_id = work_id.into();
        validate_label_value(CONTAINER_LABEL_WORKER_ID, &worker_id)?;
        validate_label_value(CONTAINER_LABEL_WORK_ID, &work_id)?;
        Ok(Self {
            worker_id,
            work_id,
            claim_generation,
        })
    }

    /// The owning worker id.
    #[must_use]
    pub fn worker_id(&self) -> &str {
        &self.worker_id
    }

    /// The claimed work item id.
    #[must_use]
    pub fn work_id(&self) -> &str {
        &self.work_id
    }

    /// The claim generation that owns the container.
    #[must_use]
    pub fn claim_generation(&self) -> u64 {
        self.claim_generation
    }

    /// Renders all labels, including the managed marker.
    #[must_use]
    pub fn to_labels(&self) -> BTreeMap<String, String> {
        BTreeMap::from([
            (CONTAINER_LABEL_MANAGED.to_owned(), "true".to_owned()),
            (CONTAINER_LABEL_WORKER_ID.to_owned(), self.worker_id.clone()),
            (CONTAINER_LABEL_WORK_ID.to_owned(), self.work_id.clone()),
            (
                CONTAINER_LABEL_CLAIM_GENERATION.to_owned(),
                self.claim_generation.to_string(),
            ),
        ])
    }

    /// Parses validated labels from container metadata.
    pub fn from_labels(labels: &BTreeMap<String, String>) -> Result<Self, SessionLabelError> {
        if labels.get(CONTAINER_LABEL_MANAGED).map(String::as_str) != Some("true") {
            return Err(SessionLabelError::NotManaged);
        }
        let worker_id = required_label(labels, CONTAINER_LABEL_WORKER_ID)?;
        let work_id = required_label(labels, CONTAINER_LABEL_WORK_ID)?;
        validate_label_value(CONTAINER_LABEL_WORKER_ID, &worker_id)?;
        validate_label_value(CONTAINER_LABEL_WORK_ID, &work_id)?;
        let raw_generation = required_label(labels, CONTAINER_LABEL_CLAIM_GENERATION)?;
        let claim_generation = raw_generation
            .parse::<u64>()
            .map_err(|_| SessionLabelError::InvalidClaimGeneration)?;
        Ok(Self {
            worker_id,
            work_id,
            claim_generation,
        })
    }
}

fn required_label(
    labels: &BTreeMap<String, String>,
    field: &'static str,
) -> Result<String, SessionLabelError> {
    labels
        .get(field)
        .cloned()
        .ok_or(SessionLabelError::Missing { field })
}

fn validate_label_value(field: &'static str, value: &str) -> Result<(), SessionLabelError> {
    if value.is_empty()
        || value.len() > MAX_LABEL_VALUE_LENGTH
        || value
            .chars()
            .any(|character| character.is_control() || character.is_whitespace())
    {
        return Err(SessionLabelError::Invalid { field });
    }
    Ok(())
}

/// Enforced resource quotas for one session container.
#[derive(Debug, Clone, PartialEq)]
pub struct SessionContainerQuotas {
    /// CPU limit in cores.
    pub cpus: f64,
    /// Memory limit in MiB.
    pub memory_mb: u64,
    /// Maximum process count.
    pub pids_limit: u64,
    /// Disk quota in MiB.
    pub disk_mb: u64,
}

impl Default for SessionContainerQuotas {
    fn default() -> Self {
        Self {
            cpus: DEFAULT_CONTAINER_CPUS,
            memory_mb: DEFAULT_CONTAINER_MEMORY_MB,
            pids_limit: DEFAULT_CONTAINER_PIDS_LIMIT,
            disk_mb: DEFAULT_SESSION_CONTAINER_DISK_MB,
        }
    }
}

impl SessionContainerQuotas {
    /// Validates all quotas against the bounded container limits.
    pub fn validate(&self) -> Result<(), String> {
        validate_container_cpus(self.cpus)?;
        validate_container_memory_mb(self.memory_mb)?;
        validate_container_pids_limit(self.pids_limit)?;
        validate_container_disk_mb(self.disk_mb)?;
        Ok(())
    }
}

/// Lifecycle policy for session containers and orphan cleanup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionLifecyclePolicy {
    /// Maximum session containers hosted concurrently by one worker.
    pub max_containers_per_worker: usize,
    /// Idle period before an unused session container is reclaimed.
    pub idle_timeout: Duration,
    /// Bound for force-removing a container during cleanup.
    pub cleanup_timeout: Duration,
}

impl Default for SessionLifecyclePolicy {
    fn default() -> Self {
        Self {
            max_containers_per_worker: DEFAULT_MAX_SESSION_CONTAINERS_PER_WORKER,
            idle_timeout: DEFAULT_SESSION_IDLE_TIMEOUT,
            cleanup_timeout: DEFAULT_SESSION_CLEANUP_TIMEOUT,
        }
    }
}

impl SessionLifecyclePolicy {
    /// Validates container counts and cleanup timeouts.
    pub fn validate(&self) -> Result<(), String> {
        if self.max_containers_per_worker == 0
            || self.max_containers_per_worker > MAX_SESSION_CONTAINERS_PER_WORKER
        {
            return Err(format!(
                "session max_containers_per_worker must be between 1 and {MAX_SESSION_CONTAINERS_PER_WORKER}"
            ));
        }
        if self.idle_timeout.is_zero() {
            return Err("session idle_timeout must be greater than zero".to_owned());
        }
        if self.cleanup_timeout.is_zero() {
            return Err("session cleanup_timeout must be greater than zero".to_owned());
        }
        Ok(())
    }

    /// Interval between idle reclamation sweeps: half the idle timeout, clamped to 10ms..60s.
    pub(super) fn reap_interval(&self) -> Duration {
        let half = self.idle_timeout / 2;
        half.clamp(Duration::from_millis(10), Duration::from_secs(60))
    }
}

/// Result of admission checks before creating or reusing a session container.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionContainerAdmission {
    /// Runtime, egress, and quota checks allow the container operation.
    Admit,
    /// The operation is refused; callers must fail closed and not bypass the limit.
    Reject(SessionContainerRejectReason),
}

/// Why session container admission was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionContainerRejectReason {
    /// The container runtime is unavailable.
    RuntimeUnavailable,
    /// Egress is required but the host-side egress proxy is unavailable.
    EgressProxyUnavailable,
    /// The worker's per-worker container quota is already reached.
    ContainerQuotaExceeded,
}

/// Decides whether a session container may be admitted under the fail-closed defaults.
///
/// A missing runtime always rejects. When `egress_required` is true, an unavailable proxy rejects
/// instead of allowing unproxied networking. Reaching `max_containers_per_worker` rejects.
#[must_use]
pub fn admit_session_container(
    runtime: ContainerRuntimeAvailability,
    egress_required: bool,
    gateway: EgressGatewayState,
    active_containers: usize,
    lifecycle: &SessionLifecyclePolicy,
) -> SessionContainerAdmission {
    if !runtime.is_available() {
        return SessionContainerAdmission::Reject(SessionContainerRejectReason::RuntimeUnavailable);
    }
    if egress_required && !gateway.is_available() {
        return SessionContainerAdmission::Reject(
            SessionContainerRejectReason::EgressProxyUnavailable,
        );
    }
    if active_containers >= lifecycle.max_containers_per_worker {
        return SessionContainerAdmission::Reject(
            SessionContainerRejectReason::ContainerQuotaExceeded,
        );
    }
    SessionContainerAdmission::Admit
}

/// One active work claim owned by the current worker during orphan reconciliation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveWorkClaim {
    /// Claimed work item id.
    pub work_id: String,
    /// Claim generation currently active for the work item.
    pub claim_generation: u64,
}

/// Container metadata observed from the runtime during orphan reconciliation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservedContainer {
    /// Container name used for removal.
    pub name: String,
    /// Container labels.
    pub labels: BTreeMap<String, String>,
}

/// Deterministic result of startup orphan reconciliation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrphanCleanupPlan {
    /// Containers owned by this worker whose claim is no longer active.
    pub remove: Vec<String>,
    /// Containers owned by this worker whose work id and claim generation are active.
    pub keep: Vec<String>,
    /// Containers owned by another worker or without valid managed labels; never touched.
    pub foreign: Vec<String>,
}

/// Plans orphan cleanup for containers observed at worker startup.
///
/// Only containers with valid managed labels naming this worker are candidates for removal.
/// A container is kept when its `(work_id, claim_generation)` matches an active claim; stale
/// generations, finished work, and leftovers are removed. Containers belonging to other workers
/// or lacking valid labels are reported as foreign and left untouched.
#[must_use]
pub fn plan_orphan_cleanup(
    worker_id: &str,
    active_claims: &[ActiveWorkClaim],
    containers: &[ObservedContainer],
) -> OrphanCleanupPlan {
    let active: BTreeSet<(&str, u64)> = active_claims
        .iter()
        .map(|claim| (claim.work_id.as_str(), claim.claim_generation))
        .collect();
    let mut remove = Vec::new();
    let mut keep = Vec::new();
    let mut foreign = Vec::new();
    for container in containers {
        let labels = match SessionContainerLabels::from_labels(&container.labels) {
            Ok(labels) => labels,
            Err(_) => {
                foreign.push(container.name.clone());
                continue;
            }
        };
        if labels.worker_id() != worker_id {
            foreign.push(container.name.clone());
        } else if active.contains(&(labels.work_id(), labels.claim_generation())) {
            keep.push(container.name.clone());
        } else {
            remove.push(container.name.clone());
        }
    }
    remove.sort();
    keep.sort();
    foreign.sort();
    OrphanCleanupPlan {
        remove,
        keep,
        foreign,
    }
}
