// SPDX-License-Identifier: Apache-2.0

//! Retention policy defaults, overrides, bounds, and fallback behavior.

use serde_json::json;

use super::*;

#[test]
fn policy_defaults_cover_session_audit_and_queue_windows() {
    let defaults = RetentionPolicy::from_overrides(&json!({}));
    assert_eq!(defaults.session_metadata_days, 90);
    assert_eq!(defaults.session_events_days, 30);
    assert_eq!(defaults.audit_log_days, 180);
    assert_eq!(defaults.environment_work_worker_days, 7);
    assert_eq!(defaults.session_token_days, 7);
    assert_eq!(defaults.environment_work_days, 30);
}

#[test]
fn policy_overrides_apply_all_windows() {
    let overridden = RetentionPolicy::from_overrides(&json!({
        "session_metadata_days": 120,
        "session_events_days": 45,
        "audit_log_days": 365,
        "environment_work_worker_days": 3,
        "session_token_days": 5,
        "environment_work_days": 14,
    }));
    assert_eq!(overridden.session_metadata_days, 120);
    assert_eq!(overridden.session_events_days, 45);
    assert_eq!(overridden.audit_log_days, 365);
    assert_eq!(overridden.environment_work_worker_days, 3);
    assert_eq!(overridden.session_token_days, 5);
    assert_eq!(overridden.environment_work_days, 14);
}

#[test]
fn invalid_or_out_of_range_overrides_fall_back_to_defaults() {
    let policy = RetentionPolicy::from_overrides(&json!({
        "session_metadata_days": 0,
        "session_events_days": -5,
        "audit_log_days": "long",
        "environment_work_worker_days": 0,
        "session_token_days": -1,
        "environment_work_days": 36_501,
    }));
    assert_eq!(policy, RetentionPolicy::default());
}

#[test]
fn upper_bound_override_is_accepted() {
    let policy = RetentionPolicy::from_overrides(&json!({
        "session_metadata_days": 36_500,
        "session_events_days": 36_500,
        "audit_log_days": 36_500,
        "environment_work_worker_days": 36_500,
        "session_token_days": 36_500,
        "environment_work_days": 36_500,
    }));
    assert_eq!(policy.session_metadata_days, 36_500);
    assert_eq!(policy.session_events_days, 36_500);
    assert_eq!(policy.audit_log_days, 36_500);
    assert_eq!(policy.environment_work_worker_days, 36_500);
    assert_eq!(policy.session_token_days, 36_500);
    assert_eq!(policy.environment_work_days, 36_500);
}
