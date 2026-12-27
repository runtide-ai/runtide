// SPDX-License-Identifier: Apache-2.0

#![cfg(test)]

//! Table-driven tests for pure launch transition decisions.

use time::OffsetDateTime;

use super::*;

const LAUNCH_ID: &str = "launch_0123456789abcdef0123456789abcdef";

fn backoff(threshold: i32) -> LaunchBackoffConfig {
    LaunchBackoffConfig {
        initial_ms: 1000,
        max_ms: 600_000,
        failure_threshold: threshold,
    }
}

fn now() -> OffsetDateTime {
    OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(1000)
}

fn failure_input<'a>(backoff: &'a LaunchBackoffConfig) -> WorkerFailureInput<'a> {
    WorkerFailureInput {
        launch_request_id: LAUNCH_ID,
        attempt_count: 0,
        consecutive_failures: 0,
        current_worker_id: None,
        current_provider_ref: None,
        reported_worker_id: None,
        reported_provider_ref: None,
        error_code: Some("process_exit"),
        backoff,
        now: now(),
    }
}

#[test]
fn report_action_covers_every_state_and_event_pair() {
    let active_events = [
        (
            LauncherReportEvent::WorkerStarted,
            Some(ReportAction::Attribution { keep_claimed: true }),
        ),
        (
            LauncherReportEvent::Adopted,
            Some(ReportAction::Attribution {
                keep_claimed: false,
            }),
        ),
        (
            LauncherReportEvent::Progress,
            Some(ReportAction::Attribution {
                keep_claimed: false,
            }),
        ),
        (
            LauncherReportEvent::WorkerFailed,
            Some(ReportAction::WorkerFailed),
        ),
        (LauncherReportEvent::Release, Some(ReportAction::Release)),
    ];
    let all_events = [
        LauncherReportEvent::WorkerStarted,
        LauncherReportEvent::Adopted,
        LauncherReportEvent::Progress,
        LauncherReportEvent::WorkerFailed,
        LauncherReportEvent::Release,
        LauncherReportEvent::Stopped,
    ];
    for state in WorkerLaunchState::ALL {
        for cleanup in [false, true] {
            for event in all_events {
                let expected = if let Some((_, action)) = active_events
                    .iter()
                    .find(|(candidate, _)| *candidate == event)
                {
                    if is_active_launch_state(state) {
                        *action
                    } else {
                        None
                    }
                } else {
                    match state {
                        WorkerLaunchState::Stopped => Some(ReportAction::CleanupCompleted),
                        WorkerLaunchState::Failed if cleanup => {
                            Some(ReportAction::CleanupCompleted)
                        }
                        _ => None,
                    }
                };
                assert_eq!(
                    report_action(state, event, cleanup),
                    expected,
                    "state={state:?} event={event:?} cleanup={cleanup}"
                );
            }
        }
    }
}

#[test]
fn cleanup_required_tracks_attribution_fields() {
    for (worker_id, provider_ref, expected) in [
        (None, None, false),
        (Some("worker-1"), None, true),
        (None, Some("provider-1"), true),
        (Some("worker-1"), Some("provider-1"), true),
    ] {
        assert_eq!(cleanup_required(worker_id, provider_ref), expected);
    }
}

#[test]
fn worker_failure_outcome_threshold_and_terminal_boundaries() {
    let config = backoff(5);
    let base = failure_input(&config);

    let below = worker_failure_outcome(WorkerFailureInput {
        attempt_count: 3,
        consecutive_failures: 3,
        ..base
    });
    let FailureReportOutcome::Backoff(backoff_failure) = below else {
        panic!("4 failures must stay below threshold 5");
    };
    assert_eq!(backoff_failure.attempt_count, 4);
    assert_eq!(backoff_failure.consecutive_failures, 4);
    let delay = config.delay_ms(LAUNCH_ID, 4);
    assert_eq!(backoff_failure.delay_ms, delay);
    assert_eq!(
        backoff_failure.next_attempt_at,
        now() + time::Duration::milliseconds(delay as i64)
    );
    assert_eq!(below.backoff_ms(), Some(delay));

    let at_boundary = worker_failure_outcome(WorkerFailureInput {
        attempt_count: 4,
        consecutive_failures: 4,
        current_worker_id: Some("worker-1"),
        ..base
    });
    let FailureReportOutcome::Terminal(terminal) = at_boundary else {
        panic!("5 failures must reach threshold 5");
    };
    assert_eq!(terminal.attempt_count, 5);
    assert_eq!(terminal.consecutive_failures, 5);
    assert_eq!(
        terminal.terminal_reason,
        LaunchTerminalReason::FailureThreshold
    );
    assert!(terminal.cleanup_required);
    assert_eq!(
        terminal.revoke_reason,
        CredentialRevocationReason::FailureThreshold
    );
    assert!(!terminal.unknown_profile);
    assert_eq!(at_boundary.backoff_ms(), None);

    let immediate = worker_failure_outcome(WorkerFailureInput {
        backoff: &backoff(1),
        ..base
    });
    assert!(matches!(
        immediate,
        FailureReportOutcome::Terminal(TerminalFailure {
            terminal_reason: LaunchTerminalReason::FailureThreshold,
            ..
        })
    ));
}

#[test]
fn worker_failure_unknown_profile_overrides_threshold_and_backoff() {
    let config = backoff(5);
    let base = failure_input(&config);
    for consecutive_failures in [0, 4] {
        let outcome = worker_failure_outcome(WorkerFailureInput {
            consecutive_failures,
            error_code: Some("unknown_profile"),
            reported_provider_ref: Some("provider-1"),
            current_worker_id: None,
            current_provider_ref: None,
            ..base
        });
        let FailureReportOutcome::Terminal(terminal) = outcome else {
            panic!("unknown_profile must be terminal");
        };
        assert_eq!(
            terminal.terminal_reason,
            LaunchTerminalReason::LauncherReported
        );
        assert_eq!(
            terminal.revoke_reason,
            CredentialRevocationReason::UnknownProfile
        );
        assert!(terminal.unknown_profile);
        assert!(terminal.cleanup_required);
        assert_eq!(terminal.consecutive_failures, consecutive_failures + 1);
    }

    let unknown_code = worker_failure_outcome(WorkerFailureInput {
        error_code: Some("custom_failure"),
        ..base
    });
    assert!(matches!(
        unknown_code,
        FailureReportOutcome::Backoff(BackoffFailure {
            consecutive_failures: 1,
            ..
        })
    ));
}

#[test]
fn worker_failure_cleanup_required_merges_current_and_reported_resources() {
    let config = backoff(1);
    let base = failure_input(&config);
    for (current_worker, current_provider, reported_worker, reported_provider, expected) in [
        (None, None, None, None, false),
        (Some("old-worker"), None, None, None, true),
        (None, Some("old-provider"), None, None, true),
        (None, None, Some("new-worker"), None, true),
        (None, None, None, Some("new-provider"), true),
    ] {
        let outcome = worker_failure_outcome(WorkerFailureInput {
            current_worker_id: current_worker,
            current_provider_ref: current_provider,
            reported_worker_id: reported_worker,
            reported_provider_ref: reported_provider,
            ..base
        });
        let FailureReportOutcome::Terminal(terminal) = outcome else {
            panic!("threshold 1 must be terminal");
        };
        assert_eq!(
            terminal.cleanup_required, expected,
            "current_worker={current_worker:?} current_provider={current_provider:?} \
             reported_worker={reported_worker:?} reported_provider={reported_provider:?}"
        );
    }
}

#[test]
fn worker_failure_counters_saturate_and_zero_backoff_keeps_now() {
    let config = backoff(i32::MAX);
    let outcome = worker_failure_outcome(WorkerFailureInput {
        attempt_count: i32::MAX,
        consecutive_failures: i32::MAX - 1,
        ..failure_input(&config)
    });
    let FailureReportOutcome::Terminal(terminal) = outcome else {
        panic!("saturated failures must hit the threshold");
    };
    assert_eq!(terminal.attempt_count, i32::MAX);
    assert_eq!(terminal.consecutive_failures, i32::MAX);

    let zero = LaunchBackoffConfig {
        initial_ms: 0,
        max_ms: 0,
        failure_threshold: 5,
    };
    let outcome = worker_failure_outcome(failure_input(&zero));
    let FailureReportOutcome::Backoff(backoff_failure) = outcome else {
        panic!("zero backoff must still schedule a retry");
    };
    assert_eq!(backoff_failure.delay_ms, 0);
    assert_eq!(backoff_failure.next_attempt_at, now());
}

#[test]
fn stop_decision_covers_terminal_and_active_states() {
    for state in WorkerLaunchState::ALL {
        for (worker, provider, has_resource) in [
            (None, None, false),
            (Some("worker"), None, true),
            (None, Some("provider"), true),
        ] {
            let expected = if state.is_terminal() {
                StopDecision::AlreadyTerminal
            } else {
                StopDecision::Stop {
                    cleanup_required: has_resource,
                }
            };
            assert_eq!(
                stop_decision(state, worker, provider),
                expected,
                "state={state:?} worker={worker:?} provider={provider:?}"
            );
        }
    }
}

#[test]
fn presence_expiry_decision_threshold_and_cleanup_boundaries() {
    for failures in [0, 1, 4] {
        assert_eq!(
            presence_expiry_decision(failures, 5, false, false),
            PresenceExpiryDecision::Requeue,
            "failures={failures}"
        );
    }
    for failures in [5, 6, 100] {
        for current_cleanup in [false, true] {
            for has_resource in [false, true] {
                assert_eq!(
                    presence_expiry_decision(failures, 5, current_cleanup, has_resource),
                    PresenceExpiryDecision::Fail {
                        cleanup_required: current_cleanup || has_resource,
                    },
                    "failures={failures} current={current_cleanup} resource={has_resource}"
                );
            }
        }
    }
    assert_eq!(
        presence_expiry_decision(0, 1, false, false),
        PresenceExpiryDecision::Requeue
    );
    assert_eq!(
        presence_expiry_decision(1, 1, false, true),
        PresenceExpiryDecision::Fail {
            cleanup_required: true
        }
    );
}

#[test]
fn claim_batch_and_work_sizing_respect_reservations_and_global_cap() {
    for (requested, expected) in [
        (i64::MIN, 1),
        (0, 1),
        (1, 1),
        (4, 4),
        (MAX_CLAIM_BATCH, MAX_CLAIM_BATCH),
        (MAX_CLAIM_BATCH + 1, MAX_CLAIM_BATCH),
        (i64::MAX, MAX_CLAIM_BATCH),
    ] {
        assert_eq!(claim_batch_limit(requested), expected);
    }
    for (limit, cleanup, cap, active, expected) in [
        (4, 0, 32, 3, 4),
        (4, 2, 32, 3, 2),
        (4, 0, 3, 3, 0),
        (4, 0, 3, 5, 0),
        (4, 4, 32, 0, 0),
        (8, 3, 10, 9, 1),
        (8, 3, 10, 8, 2),
        (4, 5, 32, 0, 0),
    ] {
        assert_eq!(
            claim_work_batch(limit, cleanup, cap, active),
            expected,
            "limit={limit} cleanup={cleanup} cap={cap} active={active}"
        );
    }
}

#[test]
fn claim_state_and_blocked_predecessor_rules() {
    for state in WorkerLaunchState::ALL {
        let expected = if state == WorkerLaunchState::Requested {
            WorkerLaunchState::Provisioning
        } else {
            state
        };
        assert_eq!(claim_state(state), expected);
    }
    assert_eq!(blocked_by_launch_id("launch_old", true), Some("launch_old"));
    assert_eq!(blocked_by_launch_id("launch_old", false), None);
    assert_eq!(blocked_by_launch_id("launch_old", false), None);
}

#[test]
fn desired_running_replacement_requires_profile_or_state_change() {
    for (previous, previous_profile, profile, expected) in [
        (WorkerDesiredState::Stopped, "default", "default", true),
        (WorkerDesiredState::Running, "default", "default", false),
        (WorkerDesiredState::Running, "default", "other", true),
        (WorkerDesiredState::Stopped, "a", "a", true),
    ] {
        assert_eq!(
            desired_running_requires_replacement(previous, previous_profile, profile),
            expected
        );
    }
    for state in WorkerLaunchState::ALL {
        assert_eq!(
            is_active_launch_state(state),
            matches!(
                state,
                WorkerLaunchState::Provisioning | WorkerLaunchState::Online
            )
        );
    }
}

#[test]
fn credential_revocation_reason_strings_are_stable() {
    for (reason, expected) in [
        (
            CredentialRevocationReason::FailureThreshold,
            "failure_threshold",
        ),
        (
            CredentialRevocationReason::UnknownProfile,
            "unknown_profile",
        ),
        (CredentialRevocationReason::Superseded, "superseded"),
        (
            CredentialRevocationReason::DesiredStopped,
            "desired_stopped",
        ),
        (
            CredentialRevocationReason::EnvironmentArchived,
            "environment_archived",
        ),
        (
            CredentialRevocationReason::WorkspaceArchived,
            "workspace_archived",
        ),
        (
            CredentialRevocationReason::CredentialRotated,
            "credential_rotated",
        ),
    ] {
        assert_eq!(reason.as_str(), expected);
    }
}
