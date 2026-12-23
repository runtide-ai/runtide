// SPDX-License-Identifier: Apache-2.0

use axum::http::{HeaderMap, HeaderValue};

use crate::middleware::human_auth::{archived, human_workspace_selection, not_accessible};

fn headers(pairs: &[(&'static str, &str)]) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for (name, value) in pairs {
        headers.insert(*name, HeaderValue::from_str(value).expect("header value"));
    }
    headers
}

#[test]
fn selector_overrides_claim_and_assertion_must_match_final_selection() {
    let both = headers(&[
        ("x-runtide-workspace-id", "ws_selector"),
        ("anthropic-workspace-id", "ws_selector"),
    ]);
    assert_eq!(
        human_workspace_selection(&both, Some("ws_claim")).expect("selection"),
        Some("ws_selector".to_owned())
    );
    let mismatch = headers(&[
        ("x-runtide-workspace-id", "ws_selector"),
        ("anthropic-workspace-id", "ws_other"),
    ]);
    let error = human_workspace_selection(&mismatch, Some("ws_claim")).expect_err("mismatch");
    assert_eq!(error.status_code(), 403);
    assert_eq!(
        error.envelope().error.details.expect("details").error_code,
        "workspace_not_accessible"
    );
    let claim = headers(&[("anthropic-workspace-id", "ws_claim")]);
    assert_eq!(
        human_workspace_selection(&claim, Some("ws_claim")).expect("claim"),
        Some("ws_claim".to_owned())
    );
}

#[test]
fn shared_workspace_error_helpers_keep_codes_status_and_messages() {
    let archived = archived();
    assert_eq!(archived.status_code(), 403);
    let archived_envelope = archived.envelope();
    assert_eq!(archived_envelope.error.message, "workspace is archived");
    assert_eq!(
        archived_envelope.error.details.expect("details").error_code,
        "workspace_archived"
    );

    let not_accessible = not_accessible();
    assert_eq!(not_accessible.status_code(), 403);
    let not_accessible_envelope = not_accessible.envelope();
    assert_eq!(
        not_accessible_envelope.error.message,
        "workspace is not accessible"
    );
    assert_eq!(
        not_accessible_envelope
            .error
            .details
            .expect("details")
            .error_code,
        "workspace_not_accessible"
    );
}

#[test]
fn missing_selection_and_assertion_only_do_not_create_selection() {
    let empty = headers(&[]);
    assert_eq!(human_workspace_selection(&empty, None).expect("none"), None);
    let assertion = headers(&[("anthropic-workspace-id", "ws_asserted")]);
    let error = human_workspace_selection(&assertion, None).expect_err("no selection");
    assert_eq!(error.status_code(), 400);
    assert_eq!(
        error.envelope().error.details.expect("details").error_code,
        "workspace_selection_required"
    );
    let blank_selector = headers(&[("x-runtide-workspace-id", "   ")]);
    assert_eq!(
        human_workspace_selection(&blank_selector, Some("ws_claim")).expect("fallback"),
        Some("ws_claim".to_owned())
    );
}
