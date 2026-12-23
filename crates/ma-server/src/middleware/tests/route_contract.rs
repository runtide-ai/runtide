// SPDX-License-Identifier: Apache-2.0

use axum::http::{HeaderMap, HeaderValue};
use ma_api::MANAGED_AGENTS_BETA;

use crate::middleware::auth::validate_headers;

fn headers(pairs: &[(&'static str, &str)]) -> HeaderMap {
    let mut map = HeaderMap::new();
    for (name, value) in pairs {
        map.insert(*name, HeaderValue::from_str(value).expect("header"));
    }
    map
}

const PLANNED_NON_ADMIN_RUNTIDE_ROUTES: [&str; 4] = [
    "/v1/runtide/workspaces",
    "/v1/runtide/context",
    "/v1/runtide/invitations/lookup",
    "/v1/runtide/invitations/accept",
];

#[test]
fn planned_non_admin_runtide_routes_require_managed_agents_beta() {
    for path in PLANNED_NON_ADMIN_RUNTIDE_ROUTES {
        assert!(
            validate_headers(&headers(&[]), path).is_err(),
            "{path} must require the Managed Agents beta"
        );
        assert!(
            validate_headers(&headers(&[("anthropic-beta", MANAGED_AGENTS_BETA)]), path).is_ok(),
            "{path} must accept the Managed Agents beta"
        );
    }
}

#[test]
fn admin_prefix_and_worker_git_credential_remain_header_exempt() {
    for path in [
        "/v1/runtide/admin/invitations",
        "/v1/runtide/admin/workspaces/archive",
        "/v1/runtide/session-resources/sesrsc_1/git-credential",
    ] {
        assert!(
            validate_headers(&headers(&[]), path).is_ok(),
            "{path} must stay exempt from beta validation"
        );
        assert!(
            validate_headers(
                &headers(&[
                    ("anthropic-version", "1999-01-01"),
                    ("anthropic-beta", "other"),
                ]),
                path
            )
            .is_ok(),
            "{path} must stay exempt from beta and version validation"
        );
    }
}

#[test]
fn planned_runtide_routes_validate_anthropic_version_only_when_present() {
    for path in PLANNED_NON_ADMIN_RUNTIDE_ROUTES {
        assert!(
            validate_headers(
                &headers(&[
                    ("anthropic-beta", MANAGED_AGENTS_BETA),
                    ("anthropic-version", "2023-06-01"),
                ]),
                path
            )
            .is_ok(),
            "{path} must accept the primary supported version"
        );
        assert!(
            validate_headers(
                &headers(&[
                    ("anthropic-beta", MANAGED_AGENTS_BETA),
                    ("anthropic-version", "2026-10-21"),
                ]),
                path
            )
            .is_ok(),
            "{path} must accept the pinned SDK version"
        );
        assert!(
            validate_headers(
                &headers(&[
                    ("anthropic-beta", MANAGED_AGENTS_BETA),
                    ("anthropic-version", "1999-01-01"),
                ]),
                path
            )
            .is_err(),
            "{path} must reject an unsupported version when present"
        );
    }
}
