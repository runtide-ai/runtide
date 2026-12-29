// SPDX-License-Identifier: Apache-2.0

use std::time::{Duration, Instant};

use ma_api::{ApiError, ErrorKind};
use ma_domain::authorization::IsolationProfile;

use crate::isolation::*;

const OWNER: IsolationProfile = IsolationProfile::OwnerScoped;
const STRICT: IsolationProfile = IsolationProfile::OwnerScopedStrict;

fn error_code(error: &ApiError) -> Option<String> {
    error
        .envelope()
        .error
        .details
        .map(|details| details.error_code)
}

#[test]
fn initial_guard_is_matched_and_classifies_marker_rank() {
    let base = Instant::now();
    let guard = IsolationGuard::matched(OWNER, base);
    assert_eq!(guard.local_profile(), OWNER);
    assert_eq!(guard.state(), IsolationGuardState::Matched);
    assert!(guard.matches_marker());
    assert!(guard.protected_request_error().is_none());
    let snapshot = guard.snapshot();
    assert_eq!(snapshot.consecutive_failures, 0);
    assert_eq!(snapshot.last_success_at, Some(base));
    assert_eq!(snapshot.last_observation_at, Some(base));

    assert_eq!(guard.classify_marker(OWNER), IsolationObservation::Matched);
    assert_eq!(
        guard.classify_marker(STRICT),
        IsolationObservation::Stale { db_marker: STRICT }
    );
    assert_eq!(
        guard.classify_marker(IsolationProfile::WorkspaceShared),
        IsolationObservation::MarkerWeaker {
            db_marker: IsolationProfile::WorkspaceShared
        }
    );
}

#[test]
fn confirmed_stale_marker_fails_closed_immediately() {
    let base = Instant::now();
    let guard = IsolationGuard::matched(OWNER, base);
    guard.observe(
        IsolationObservation::Stale { db_marker: STRICT },
        base + Duration::from_secs(1),
    );
    assert_eq!(guard.state(), IsolationGuardState::Stale);
    assert!(!guard.matches_marker());
    let error = guard.protected_request_error().expect("stale error");
    assert_eq!(error.status_code(), 503);
    assert_eq!(error.kind(), ErrorKind::Api);
    assert_eq!(
        error_code(&error).as_deref(),
        Some("isolation_profile_stale")
    );

    // A failed read must not clear a confirmed stale observation.
    guard.observe(
        IsolationObservation::ReadFailed,
        base + Duration::from_secs(60),
    );
    assert_eq!(guard.state(), IsolationGuardState::Stale);
}

#[test]
fn weaker_marker_fails_closed_immediately_as_unavailable() {
    let base = Instant::now();
    let guard = IsolationGuard::matched(STRICT, base);
    guard.observe(
        IsolationObservation::MarkerWeaker { db_marker: OWNER },
        base + Duration::from_secs(1),
    );
    assert_eq!(guard.state(), IsolationGuardState::Unavailable);
    let error = guard.protected_request_error().expect("unavailable error");
    assert_eq!(error.status_code(), 503);
    assert_eq!(
        error_code(&error).as_deref(),
        Some("isolation_profile_unavailable")
    );
}

#[test]
fn single_transient_read_failure_stays_matched_within_grace() {
    let base = Instant::now();
    let guard = IsolationGuard::matched(OWNER, base);
    guard.observe(
        IsolationObservation::ReadFailed,
        base + Duration::from_secs(2),
    );
    assert_eq!(guard.state(), IsolationGuardState::Matched);
    assert_eq!(guard.snapshot().consecutive_failures, 1);
    assert!(guard.protected_request_error().is_none());

    guard.observe(IsolationObservation::Matched, base + Duration::from_secs(3));
    assert_eq!(guard.state(), IsolationGuardState::Matched);
    assert_eq!(guard.snapshot().consecutive_failures, 0);
    assert_eq!(
        guard.snapshot().last_success_at,
        Some(base + Duration::from_secs(3))
    );
}

#[test]
fn two_consecutive_read_failures_become_unavailable_until_success() {
    let base = Instant::now();
    let guard = IsolationGuard::matched(OWNER, base);
    guard.observe(
        IsolationObservation::ReadFailed,
        base + Duration::from_secs(1),
    );
    assert_eq!(guard.state(), IsolationGuardState::Matched);
    guard.observe(
        IsolationObservation::ReadFailed,
        base + Duration::from_secs(2),
    );
    assert_eq!(guard.state(), IsolationGuardState::Unavailable);
    let error = guard.protected_request_error().expect("unavailable error");
    assert_eq!(error.status_code(), 503);
    assert_eq!(
        error_code(&error).as_deref(),
        Some("isolation_profile_unavailable")
    );

    guard.observe(
        IsolationObservation::ReadFailed,
        base + Duration::from_secs(3),
    );
    assert_eq!(guard.state(), IsolationGuardState::Unavailable);

    guard.observe(IsolationObservation::Matched, base + Duration::from_secs(4));
    assert_eq!(guard.state(), IsolationGuardState::Matched);
    assert!(guard.protected_request_error().is_none());
}

#[test]
fn fifteen_seconds_without_success_becomes_unavailable_on_first_failure() {
    let base = Instant::now();
    let guard = IsolationGuard::matched(OWNER, base);
    guard.observe(
        IsolationObservation::ReadFailed,
        base + Duration::from_secs(15),
    );
    assert_eq!(guard.snapshot().consecutive_failures, 1);
    assert_eq!(guard.state(), IsolationGuardState::Unavailable);
    assert_eq!(
        error_code(guard.protected_request_error().as_ref().expect("error")).as_deref(),
        Some("isolation_profile_unavailable")
    );

    guard.observe(
        IsolationObservation::Matched,
        base + Duration::from_secs(16),
    );
    assert_eq!(guard.state(), IsolationGuardState::Matched);
    assert_eq!(guard.snapshot().consecutive_failures, 0);
}

#[test]
fn successful_matching_read_recovers_from_stale_and_weak_marker_states() {
    let base = Instant::now();
    let stale_guard = IsolationGuard::matched(OWNER, base);
    stale_guard.observe(
        IsolationObservation::Stale { db_marker: STRICT },
        base + Duration::from_secs(1),
    );
    stale_guard.observe(IsolationObservation::Matched, base + Duration::from_secs(2));
    assert_eq!(stale_guard.state(), IsolationGuardState::Matched);
    assert_eq!(
        stale_guard.snapshot().last_success_at,
        Some(base + Duration::from_secs(2))
    );

    let weaker_guard = IsolationGuard::matched(STRICT, base);
    weaker_guard.observe(
        IsolationObservation::MarkerWeaker { db_marker: OWNER },
        base + Duration::from_secs(1),
    );
    assert_eq!(weaker_guard.state(), IsolationGuardState::Unavailable);
    weaker_guard.observe(IsolationObservation::Matched, base + Duration::from_secs(2));
    assert_eq!(weaker_guard.state(), IsolationGuardState::Matched);
}

#[test]
fn stale_observation_timeout_fails_closed_even_if_heartbeat_task_died() {
    let base = Instant::now();
    let guard = IsolationGuard::matched(OWNER, base);
    let before_grace = base + Duration::from_secs(14);
    assert_eq!(guard.state_at(before_grace), IsolationGuardState::Matched);
    assert!(guard.matches_marker_at(before_grace));
    assert!(guard.protected_request_error_at(before_grace).is_none());
    assert_eq!(
        guard.snapshot_at(before_grace).state,
        IsolationGuardState::Matched
    );

    let expired = base + Duration::from_secs(15);
    assert_eq!(guard.state_at(expired), IsolationGuardState::Unavailable);
    assert!(!guard.matches_marker_at(expired));
    let error = guard
        .protected_request_error_at(expired)
        .expect("expired observation fails closed");
    assert_eq!(error.status_code(), 503);
    assert_eq!(
        error_code(&error).as_deref(),
        Some("isolation_profile_unavailable")
    );
    assert_eq!(
        guard.snapshot_at(expired).state,
        IsolationGuardState::Unavailable
    );

    guard.observe(IsolationObservation::Matched, expired);
    assert_eq!(guard.state_at(expired), IsolationGuardState::Matched);
    assert!(guard.protected_request_error_at(expired).is_none());
}

#[test]
fn worker_and_session_principals_are_exempt_from_the_extra_guard() {
    let env_key = ma_domain::Principal::EnvironmentKey {
        id: "envkey_1".to_owned(),
    };
    let session = ma_domain::Principal::SessionClaim {
        work_id: "work_1".to_owned(),
    };
    let api_key = ma_domain::Principal::ApiKey {
        id: "key_1".to_owned(),
        principal_id: None,
        role: ma_domain::identity::Role::Developer,
    };
    let oidc = ma_domain::Principal::Oidc {
        id: "prin_1".to_owned(),
        identity_provider: "https://issuer.example".to_owned(),
        external_subject: "sub".to_owned(),
        role: ma_domain::identity::Role::Developer,
    };
    assert!(IsolationGuard::principal_exempt(&env_key));
    assert!(IsolationGuard::principal_exempt(&session));
    assert!(!IsolationGuard::principal_exempt(&api_key));
    assert!(!IsolationGuard::principal_exempt(&oidc));
}
