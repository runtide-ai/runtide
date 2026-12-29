// SPDX-License-Identifier: Apache-2.0

use ma_domain::worker_launch::*;

const LAUNCH_ID: &str = "launch_0123456789abcdef0123456789abcdef";

fn default_backoff() -> LaunchBackoffConfig {
    LaunchBackoffConfig {
        initial_ms: 1000,
        max_ms: 600_000,
        failure_threshold: 5,
    }
}

#[test]
fn desired_state_and_launch_state_round_trip_wire_values() {
    for state in [WorkerDesiredState::Running, WorkerDesiredState::Stopped] {
        assert_eq!(WorkerDesiredState::parse(state.as_str()), Some(state));
    }
    for state in WorkerLaunchState::ALL {
        assert_eq!(WorkerLaunchState::parse(state.as_str()), Some(state));
        assert_eq!(
            state.is_terminal(),
            matches!(
                state,
                WorkerLaunchState::Failed | WorkerLaunchState::Stopped
            )
        );
        assert_eq!(
            state.occupies_slot(),
            matches!(
                state,
                WorkerLaunchState::Requested
                    | WorkerLaunchState::Provisioning
                    | WorkerLaunchState::Online
            )
        );
    }
    assert_eq!(WorkerDesiredState::parse("paused"), None);
    assert_eq!(WorkerLaunchState::parse("unknown"), None);
}

#[test]
fn terminal_reason_and_report_event_round_trip() {
    for reason in [
        LaunchTerminalReason::Superseded,
        LaunchTerminalReason::DesiredStopped,
        LaunchTerminalReason::EnvironmentArchived,
        LaunchTerminalReason::WorkspaceArchived,
        LaunchTerminalReason::FailureThreshold,
        LaunchTerminalReason::LauncherReported,
    ] {
        assert_eq!(LaunchTerminalReason::parse(reason.as_str()), Some(reason));
    }
    for event in [
        LauncherReportEvent::WorkerStarted,
        LauncherReportEvent::Adopted,
        LauncherReportEvent::Progress,
        LauncherReportEvent::WorkerFailed,
        LauncherReportEvent::Release,
        LauncherReportEvent::Stopped,
    ] {
        assert_eq!(LauncherReportEvent::parse(event.as_str()), Some(event));
    }
    assert_eq!(LauncherReportEvent::parse("reclaimed"), None);
}

#[test]
fn launch_error_code_is_normalized_into_the_closed_set() {
    assert_eq!(
        normalize_launch_error_code(Some("process_exit")),
        "process_exit"
    );
    assert_eq!(
        normalize_launch_error_code(Some("unknown_profile")),
        "unknown_profile"
    );
    assert_eq!(
        normalize_launch_error_code(Some("custom_code")),
        "provider_error"
    );
    assert_eq!(normalize_launch_error_code(None), "provider_error");
    for code in LAUNCH_ERROR_CODES {
        assert_eq!(normalize_launch_error_code(Some(code)), code);
    }
}

#[test]
fn backoff_delay_matches_pinned_values_and_half_bound() {
    let backoff = default_backoff();
    for (failures, expected) in [(1, 811_u64), (2, 1264), (3, 3258), (4, 6164), (5, 9000)] {
        assert_eq!(
            backoff.delay_ms(LAUNCH_ID, failures),
            expected,
            "failure {failures}"
        );
    }
    assert_eq!(backoff.delay_ms("launch_a", 1), 886);
    assert_eq!(backoff.delay_ms("launch_foo", 2), 1049);
    let capped = LaunchBackoffConfig {
        initial_ms: 1000,
        max_ms: 5000,
        failure_threshold: 5,
    };
    assert_eq!(capped.nominal_ms(10), 5000);
    assert_eq!(capped.delay_ms(LAUNCH_ID, 10), 4680);
    assert_eq!(backoff.nominal_ms(0), backoff.nominal_ms(1));
    assert_eq!(backoff.nominal_ms(i32::MAX), backoff.max_ms);
}

#[test]
fn backoff_delay_is_always_within_the_jitter_band() {
    let backoff = default_backoff();
    for index in 0..200_u32 {
        let launch_id = format!("launch_{index:032x}");
        for failures in 1..=12 {
            let nominal = backoff.nominal_ms(failures);
            let delay = backoff.delay_ms(&launch_id, failures);
            assert!(
                delay >= nominal / 2 && delay < nominal,
                "{launch_id} failures={failures}: delay={delay} nominal={nominal}"
            );
        }
    }
    let zero = LaunchBackoffConfig {
        initial_ms: 0,
        max_ms: 0,
        failure_threshold: 1,
    };
    assert_eq!(zero.delay_ms(LAUNCH_ID, 1), 0);
}

#[test]
fn profile_names_and_derived_worker_ids_are_label_safe() {
    for valid in [
        "default",
        "docker-python",
        "k8s.minimal_1",
        "a",
        &"a".repeat(64),
    ] {
        assert!(is_valid_profile_name(valid), "{valid} must be valid");
    }
    for invalid in [
        "",
        "Default",
        "-leading",
        ".leading",
        "_leading",
        "has space",
        "slash/name",
        &"a".repeat(65),
    ] {
        assert!(
            !is_valid_profile_name(invalid),
            "{invalid} must be rejected"
        );
    }
    assert_eq!(
        derived_worker_id(LAUNCH_ID),
        "ma-worker-launcher-456789abcdef"
    );
    assert_eq!(
        derived_worker_id("launch_short"),
        "ma-worker-launcher-short"
    );
    let same_millisecond_a = "launch_0192000000007e000000000000000001";
    let same_millisecond_b = "launch_0192000000007e000000000000000002";
    assert_ne!(
        derived_worker_id(same_millisecond_a),
        derived_worker_id(same_millisecond_b)
    );
    assert!(is_label_safe(&derived_worker_id(same_millisecond_a)));
}

#[test]
fn label_safety_and_utf8_truncation_enforce_shared_invariants() {
    use ma_domain::worker_launch::{is_label_safe, is_valid_launch_id, truncate_utf8};

    assert!(is_label_safe("launch_01abc.def_ghi-1"));
    assert!(!is_label_safe(""));
    assert!(!is_label_safe("."));
    assert!(!is_label_safe(".."));
    assert!(!is_label_safe("a/b"));
    assert!(!is_label_safe("a b"));
    assert!(is_label_safe(&"a".repeat(128)));
    assert!(!is_label_safe(&"a".repeat(129)));

    assert!(is_valid_launch_id("launch_0123456789abcdef"));
    assert!(!is_valid_launch_id("env_0123456789abcdef"));
    assert!(!is_valid_launch_id("launch_../escape"));

    assert_eq!(truncate_utf8("hello", 10), "hello");
    assert_eq!(truncate_utf8("hello", 3), "hel");
    assert_eq!(truncate_utf8("aéé", 4), "aé");
    assert_eq!(truncate_utf8("aé", 2), "a");
    assert_eq!(truncate_utf8("é", 1), "");
}
