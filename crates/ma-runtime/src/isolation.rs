// SPDX-License-Identifier: Apache-2.0

//! Process-level isolation profile guard for readiness and request gating.
//!
//! Each server process owns one [`IsolationGuard`] through `AppState`. A
//! background heartbeat feeds marker observations into it; readiness probes and
//! protected human/Workspace-key requests read the latest cached observation.
//! The guard never fails open: a marker read failure is tolerated only within
//! the bounded grace window before protected traffic fails closed.

use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use ma_api::ApiError;
use ma_domain::ErrorCode;
use ma_domain::authorization::IsolationProfile;

/// Number of consecutive heartbeat read failures that trigger `Unavailable`.
pub const ISOLATION_FAILURE_THRESHOLD: u32 = 2;
/// Maximum time without a successful matching marker read before `Unavailable`.
pub const ISOLATION_GRACE_WINDOW: Duration = Duration::from_secs(15);

/// Cached runtime isolation state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IsolationGuardState {
    /// The last confirmed observation matched the database marker.
    Matched,
    /// The database marker is stricter than the local profile; fail closed.
    Stale,
    /// The marker cannot be confirmed or is weaker than the local profile.
    Unavailable,
}

/// One heartbeat observation supplied to [`IsolationGuard::observe`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IsolationObservation {
    /// A successful read confirmed `local == marker`.
    Matched,
    /// A successful read confirmed `local < marker`.
    Stale {
        /// Profile recorded in the database marker.
        db_marker: IsolationProfile,
    },
    /// A successful read confirmed `local > marker` (marker weaker than startup).
    MarkerWeaker {
        /// Profile recorded in the database marker.
        db_marker: IsolationProfile,
    },
    /// The marker read failed or timed out.
    ReadFailed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ObservationKind {
    Matched,
    Stale,
    MarkerWeaker,
    ReadFailed,
}

impl IsolationObservation {
    const fn kind(self) -> ObservationKind {
        match self {
            Self::Matched => ObservationKind::Matched,
            Self::Stale { .. } => ObservationKind::Stale,
            Self::MarkerWeaker { .. } => ObservationKind::MarkerWeaker,
            Self::ReadFailed => ObservationKind::ReadFailed,
        }
    }
}

/// Point-in-time copy of the guard state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IsolationGuardSnapshot {
    /// Local deployment profile configured for this process.
    pub local_profile: IsolationProfile,
    /// Cached guard state.
    pub state: IsolationGuardState,
    /// Consecutive marker read failures since the last successful read.
    pub consecutive_failures: u32,
    /// Last successful matching marker read.
    pub last_success_at: Option<Instant>,
    /// Last observation (successful or failed).
    pub last_observation_at: Option<Instant>,
}

#[derive(Debug)]
struct GuardInner {
    state: IsolationGuardState,
    consecutive_failures: u32,
    last_success_at: Option<Instant>,
    last_observation_at: Option<Instant>,
    last_observation: Option<ObservationKind>,
}

impl GuardInner {
    fn effective_state(&self, now: Instant) -> IsolationGuardState {
        let observation_expired = self
            .last_success_at
            .is_none_or(|at| now.saturating_duration_since(at) >= ISOLATION_GRACE_WINDOW);
        if self.state == IsolationGuardState::Matched && observation_expired {
            IsolationGuardState::Unavailable
        } else {
            self.state
        }
    }
}

/// Process-level isolation profile guard shared through `AppState`.
#[derive(Debug)]
pub struct IsolationGuard {
    local_profile: IsolationProfile,
    inner: Mutex<GuardInner>,
}

impl Default for IsolationGuard {
    fn default() -> Self {
        Self::new(IsolationProfile::WorkspaceShared)
    }
}

impl IsolationGuard {
    /// Creates a guard for `local_profile` starting in `Matched`.
    #[must_use]
    pub fn new(local_profile: IsolationProfile) -> Self {
        Self::matched(local_profile, Instant::now())
    }

    /// Creates a guard with an explicit initial matching observation time.
    #[must_use]
    pub fn matched(local_profile: IsolationProfile, now: Instant) -> Self {
        Self {
            local_profile,
            inner: Mutex::new(GuardInner {
                state: IsolationGuardState::Matched,
                consecutive_failures: 0,
                last_success_at: Some(now),
                last_observation_at: Some(now),
                last_observation: Some(ObservationKind::Matched),
            }),
        }
    }

    /// Returns the local deployment isolation profile.
    #[must_use]
    pub const fn local_profile(&self) -> IsolationProfile {
        self.local_profile
    }

    /// Returns the effective guard state at the current instant.
    ///
    /// A cached `Matched` state expires into `Unavailable` when no successful
    /// marker read has occurred within the grace window, so a dead heartbeat
    /// task cannot fail open.
    #[must_use]
    pub fn state(&self) -> IsolationGuardState {
        self.state_at(Instant::now())
    }

    /// Returns the effective guard state at an explicit instant.
    #[must_use]
    pub fn state_at(&self, now: Instant) -> IsolationGuardState {
        self.lock().effective_state(now)
    }

    /// Returns whether the effective state is a confirmed marker match.
    #[must_use]
    pub fn matches_marker(&self) -> bool {
        self.matches_marker_at(Instant::now())
    }

    /// Returns whether the effective state at an explicit instant is a confirmed match.
    #[must_use]
    pub fn matches_marker_at(&self, now: Instant) -> bool {
        self.state_at(now) == IsolationGuardState::Matched
    }

    /// Returns a consistent snapshot of the effective guard state.
    #[must_use]
    pub fn snapshot(&self) -> IsolationGuardSnapshot {
        self.snapshot_at(Instant::now())
    }

    /// Returns a consistent snapshot at an explicit instant.
    #[must_use]
    pub fn snapshot_at(&self, now: Instant) -> IsolationGuardSnapshot {
        let inner = self.lock();
        IsolationGuardSnapshot {
            local_profile: self.local_profile,
            state: inner.effective_state(now),
            consecutive_failures: inner.consecutive_failures,
            last_success_at: inner.last_success_at,
            last_observation_at: inner.last_observation_at,
        }
    }

    /// Classifies a successful marker read against the local profile.
    #[must_use]
    pub fn classify_marker(&self, db_marker: IsolationProfile) -> IsolationObservation {
        match self.local_profile.rank().cmp(&db_marker.rank()) {
            std::cmp::Ordering::Less => IsolationObservation::Stale { db_marker },
            std::cmp::Ordering::Greater => IsolationObservation::MarkerWeaker { db_marker },
            std::cmp::Ordering::Equal => IsolationObservation::Matched,
        }
    }

    /// Applies one heartbeat observation at `now`.
    pub fn observe(&self, observation: IsolationObservation, now: Instant) {
        let mut inner = self.lock();
        let previous_state = inner.effective_state(now);
        let kind = observation.kind();
        let first_of_kind = inner.last_observation != Some(kind);
        inner.last_observation_at = Some(now);
        match observation {
            IsolationObservation::Matched => self.apply_matched(&mut inner, now),
            IsolationObservation::Stale { db_marker } => {
                self.apply_stale(&mut inner, db_marker, first_of_kind, previous_state);
            }
            IsolationObservation::MarkerWeaker { db_marker } => {
                self.apply_marker_weaker(&mut inner, db_marker, first_of_kind, previous_state);
            }
            IsolationObservation::ReadFailed => self.apply_read_failed(&mut inner, now),
        }
        inner.last_observation = Some(kind);
        if inner.state == IsolationGuardState::Matched
            && previous_state != IsolationGuardState::Matched
        {
            tracing::info!(
                local_profile = %self.local_profile,
                previous_state = ?previous_state,
                "isolation profile heartbeat matched the database marker; protected requests resumed"
            );
        }
    }

    fn apply_matched(&self, inner: &mut GuardInner, now: Instant) {
        inner.state = IsolationGuardState::Matched;
        inner.consecutive_failures = 0;
        inner.last_success_at = Some(now);
    }

    fn apply_stale(
        &self,
        inner: &mut GuardInner,
        db_marker: IsolationProfile,
        first_of_kind: bool,
        previous_state: IsolationGuardState,
    ) {
        inner.state = IsolationGuardState::Stale;
        inner.consecutive_failures = 0;
        if first_of_kind || previous_state != IsolationGuardState::Stale {
            tracing::warn!(
                local_profile = %self.local_profile,
                db_marker = %db_marker,
                reason = "database_marker_stricter",
                "isolation profile is stale; readiness and protected requests fail closed"
            );
        }
    }

    fn apply_marker_weaker(
        &self,
        inner: &mut GuardInner,
        db_marker: IsolationProfile,
        first_of_kind: bool,
        previous_state: IsolationGuardState,
    ) {
        inner.state = IsolationGuardState::Unavailable;
        inner.consecutive_failures = 0;
        if first_of_kind || previous_state != IsolationGuardState::Unavailable {
            tracing::warn!(
                local_profile = %self.local_profile,
                db_marker = %db_marker,
                reason = "database_marker_weaker_than_startup",
                "isolation profile marker is weaker than the local profile; marking unavailable"
            );
        }
    }

    fn apply_read_failed(&self, inner: &mut GuardInner, now: Instant) {
        if inner.state != IsolationGuardState::Matched {
            return;
        }
        inner.consecutive_failures = inner.consecutive_failures.saturating_add(1);
        let since_success = inner
            .last_success_at
            .map(|at| now.saturating_duration_since(at));
        let exceeded_time = since_success.is_none_or(|elapsed| elapsed >= ISOLATION_GRACE_WINDOW);
        let exceeded_failures = inner.consecutive_failures >= ISOLATION_FAILURE_THRESHOLD;
        if exceeded_time || exceeded_failures {
            inner.state = IsolationGuardState::Unavailable;
            tracing::warn!(
                local_profile = %self.local_profile,
                consecutive_failures = inner.consecutive_failures,
                since_last_success_secs = since_success.map(|elapsed| elapsed.as_secs()),
                reason = "marker_read_failure_grace_exceeded",
                "isolation profile marker cannot be confirmed; failing protected requests closed"
            );
        } else {
            tracing::debug!(
                local_profile = %self.local_profile,
                consecutive_failures = inner.consecutive_failures,
                since_last_success_secs = since_success.map(|elapsed| elapsed.as_secs()),
                "isolation profile marker read failed within grace window"
            );
        }
    }

    /// Returns the fail-closed error for protected requests, when any.
    #[must_use]
    pub fn protected_request_error(&self) -> Option<ApiError> {
        self.protected_request_error_at(Instant::now())
    }

    /// Returns the fail-closed error for protected requests at an explicit instant.
    #[must_use]
    pub fn protected_request_error_at(&self, now: Instant) -> Option<ApiError> {
        match self.state_at(now) {
            IsolationGuardState::Matched => None,
            IsolationGuardState::Stale => Some(ApiError::unavailable_for_code(
                ErrorCode::IsolationProfileStale.as_str(),
                "isolation profile is stale; restart with a matching profile",
            )),
            IsolationGuardState::Unavailable => Some(ApiError::unavailable_for_code(
                ErrorCode::IsolationProfileUnavailable.as_str(),
                "isolation profile marker is unavailable; protected requests are disabled",
            )),
        }
    }

    /// Returns whether a credential principal is exempt from the extra
    /// stale/unavailable guard (worker environment keys and session tokens).
    #[must_use]
    pub fn principal_exempt(principal: &ma_domain::Principal) -> bool {
        matches!(
            principal,
            ma_domain::Principal::EnvironmentKey { .. } | ma_domain::Principal::SessionClaim { .. }
        )
    }

    fn lock(&self) -> MutexGuard<'_, GuardInner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
