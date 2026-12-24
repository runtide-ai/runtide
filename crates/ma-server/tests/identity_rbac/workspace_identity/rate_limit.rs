// SPDX-License-Identifier: Apache-2.0

use axum::http::StatusCode;

use crate::common::{Auth, send, send_with_headers};

use super::{OidcHarness, assert_coded};

#[tokio::test]
async fn user_level_rate_limit_is_per_global_user() {
    let harness = OidcHarness::new(true).await;
    let router = &harness.router;
    let token = harness.token("identity-rate", "Rate User");
    // The limiter refills at 2 tokens/second, so a heavily instrumented
    // (coverage) run can spend a few extra tokens while driving the burst.
    // Keep the invariant: at least the 120-token burst is allowed before the
    // first 429, and the 429 envelope is stable.
    let mut okay = 0usize;
    let mut limited = None;
    for index in 0..240 {
        let (status, headers, body) = send_with_headers(
            router,
            "GET",
            "/v1/runtide/workspaces",
            Auth::Bearer(&token),
            None,
            &[],
        )
        .await;
        if status == StatusCode::TOO_MANY_REQUESTS {
            limited = Some((status, headers, body));
            break;
        }
        assert_eq!(status, StatusCode::OK, "request {index}: {body}");
        okay += 1;
    }
    assert!(
        okay >= 120,
        "user-level limiter allowed only {okay} requests before throttling"
    );
    let (status, headers, body) = limited.expect("user-level limiter did not throttle");
    assert_coded(
        status,
        &body,
        StatusCode::TOO_MANY_REQUESTS,
        "user_rate_limited",
    );
    let retry_after = headers
        .get("retry-after")
        .and_then(|value| value.to_str().ok())
        .expect("Retry-After header");
    assert!(retry_after.parse::<u64>().expect("retry seconds") >= 1);
    let other_token = harness.token("identity-rate-other", "Other Rate User");
    let (status, body) = send(
        router,
        "GET",
        "/v1/runtide/workspaces",
        Auth::Bearer(&other_token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    harness.stop().await;
}
