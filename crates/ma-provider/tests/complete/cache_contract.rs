// SPDX-License-Identifier: Apache-2.0

//! Prompt-cache breakpoint and request-assembly contract against a local mock
//! Anthropic-compatible gateway (hermetic mock, not upstream evidence).

use serde_json::json;

use super::support::*;

const CACHE_CONTROL_REJECTION: &str =
    "messages.0.content.0.cache_control: Extra inputs are not permitted";

#[tokio::test]
async fn retries_once_without_cache_markers_when_gateway_rejects_cache_control() {
    let mock = MockProvider::start(vec![
        MockResponse::provider_error(
            axum::http::StatusCode::BAD_REQUEST,
            "invalid_request_error",
            CACHE_CONTROL_REJECTION,
        ),
        MockResponse::sse(basic_stream()),
    ])
    .await;
    let route = resolve_route(&router_at(&mock.base_url())).await;

    let response = stream_response(&route, cached_request())
        .await
        .expect("downgraded retry succeeds");
    assert_eq!(response.message.text(), "Mocked response");

    let requests = mock.requests();
    assert_eq!(requests.len(), 1 + 1, "exactly one downgraded retry");
    assert_eq!(
        count_cache_markers(&requests[0].body),
        3,
        "the first attempt carries system + tools + message markers: {}",
        requests[0].body
    );
    assert_eq!(
        count_cache_markers(&requests[1].body),
        0,
        "the retry must be marker-free: {}",
        requests[1].body
    );
    for request in &requests {
        assert_eq!(request.path, "/v1/messages");
        assert_eq!(request.api_key.as_deref(), Some(TEST_API_KEY));
        assert_eq!(request.body["model"], "claude-sonnet-4-6");
    }
}

#[tokio::test]
async fn does_not_retry_unrelated_bad_request() {
    let mock = MockProvider::start(vec![MockResponse::provider_error(
        axum::http::StatusCode::BAD_REQUEST,
        "invalid_request_error",
        "messages: expected array, got string",
    )])
    .await;
    let route = resolve_route(&router_at(&mock.base_url())).await;

    let error = stream_response(&route, cached_request())
        .await
        .expect_err("unrelated rejection is terminal");
    assert!(!error.retryable);
    assert_eq!(error.error_type, "model_request_failed_error");
    assert_eq!(mock.request_count(), 1, "no retry for an unrelated 400");
    assert_no_leaks(&error.message, &mock);
}

#[tokio::test]
async fn does_not_retry_cache_control_rejection_without_breakpoints() {
    let mock = MockProvider::start(vec![
        MockResponse::provider_error(
            axum::http::StatusCode::BAD_REQUEST,
            "invalid_request_error",
            CACHE_CONTROL_REJECTION,
        ),
        MockResponse::sse(basic_stream()),
    ])
    .await;
    let route = resolve_route(&router_at(&mock.base_url())).await;

    let error = stream_response(&route, plain_request())
        .await
        .expect_err("marker-free request has nothing to downgrade");
    assert!(!error.retryable);
    assert_eq!(
        mock.request_count(),
        1,
        "a request without breakpoints cannot be downgraded"
    );
}

#[tokio::test]
async fn does_not_retry_cache_control_rejection_when_prompt_cache_disabled() {
    let mock = MockProvider::start(vec![MockResponse::provider_error(
        axum::http::StatusCode::BAD_REQUEST,
        "invalid_request_error",
        CACHE_CONTROL_REJECTION,
    )])
    .await;
    let route = resolve_route(&router_with_prompt_cache(&mock.base_url(), false)).await;

    let error = stream_response(&route, cached_request())
        .await
        .expect_err("prompt caching already disabled");
    assert!(!error.retryable);
    assert_eq!(
        count_cache_markers(&mock.requests()[0].body),
        0,
        "disabled prompt cache never emits markers"
    );
    assert_eq!(mock.request_count(), 1);
}

#[tokio::test]
async fn surfaces_failure_when_the_downgraded_retry_is_rejected_too() {
    let mock = MockProvider::start(vec![
        MockResponse::provider_error(
            axum::http::StatusCode::BAD_REQUEST,
            "invalid_request_error",
            CACHE_CONTROL_REJECTION,
        ),
        MockResponse::provider_error(
            axum::http::StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "system: expected string",
        ),
    ])
    .await;
    let route = resolve_route(&router_at(&mock.base_url())).await;

    let error = stream_response(&route, cached_request())
        .await
        .expect_err("second rejection propagates");
    assert!(!error.retryable);
    assert_eq!(mock.request_count(), 2, "the fallback is attempted once");
    assert_eq!(count_cache_markers(&mock.requests()[1].body), 0);
    assert_no_leaks(&error.message, &mock);
}

#[tokio::test]
async fn rate_limit_rejection_naming_cache_control_stays_retryable() {
    let mock = MockProvider::start(vec![
        MockResponse::provider_error(
            axum::http::StatusCode::TOO_MANY_REQUESTS,
            "rate_limit_error",
            "rate limit exceeded while writing cache_control breakpoints",
        )
        .with_header("retry-after", "2"),
    ])
    .await;
    let route = resolve_route(&router_at(&mock.base_url())).await;

    let error = stream_response(&route, cached_request())
        .await
        .expect_err("rate limit is retryable, not a cache downgrade");
    assert!(error.retryable);
    assert_eq!(error.error_type, "model_rate_limited_error");
    assert_eq!(
        mock.request_count(),
        1,
        "only invalid-request rejections trigger the marker downgrade"
    );
}

#[tokio::test]
async fn part_level_ephemeral_hint_keeps_wire_ttl() {
    let mock = MockProvider::start(vec![
        MockResponse::sse(basic_stream()),
        MockResponse::sse(basic_stream()),
    ])
    .await;
    let route = resolve_route(&router_at(&mock.base_url())).await;

    stream_response(
        &route,
        request_with_part_cache(json!({"type": "ephemeral"})),
    )
    .await
    .expect("stream");
    stream_response(
        &route,
        request_with_part_cache(json!({"type": "ephemeral", "ttl": "1h"})),
    )
    .await
    .expect("stream");

    let requests = mock.requests();
    assert_eq!(requests.len(), 2);
    let markers = cache_markers(&requests[0].body);
    assert_eq!(
        markers,
        vec![json!({"type": "ephemeral"})],
        "{}",
        requests[0].body
    );
    let marked_ttl = cache_markers(&requests[1].body);
    assert_eq!(
        marked_ttl,
        vec![json!({"type": "ephemeral", "ttl": "1h"})],
        "the extended-TTL hint is forwarded verbatim: {}",
        requests[1].body
    );
}

#[tokio::test]
async fn non_ephemeral_and_unparsable_hints_are_dropped() {
    let mock = MockProvider::start(vec![
        MockResponse::sse(basic_stream()),
        MockResponse::sse(basic_stream()),
        MockResponse::sse(basic_stream()),
    ])
    .await;
    let route = resolve_route(&router_at(&mock.base_url())).await;

    for hint in [
        json!({"type": "persistent"}),
        json!({"ttl": "1h"}),
        json!({"type": "ephemeral", "ttl": "nonsense"}),
    ] {
        stream_response(&route, request_with_part_cache(hint.clone()))
            .await
            .unwrap_or_else(|failure| panic!("stream with hint {hint}: {failure}"));
    }

    for request in mock.requests() {
        assert_eq!(
            count_cache_markers(&request.body),
            0,
            "only ephemeral hints reach the wire: {}",
            request.body
        );
    }
}

#[tokio::test]
async fn forwards_output_cap_and_keeps_session_affinity_off_the_wire() {
    let mock = MockProvider::start(vec![
        MockResponse::sse(basic_stream()),
        MockResponse::sse(basic_stream()),
    ])
    .await;
    let route = resolve_route(&router_at(&mock.base_url())).await;

    let mut request = cached_request();
    request.cache = Default::default();
    request.max_tokens = Some(99);
    stream_response(&route, request).await.expect("stream");

    let mut unset = plain_request();
    unset.max_tokens = None;
    stream_response(&route, unset).await.expect("stream");

    let requests = mock.requests();
    assert_eq!(requests[0].body["max_tokens"], 99);
    assert!(
        !requests[0].body.to_string().contains("sess_affinity_key"),
        "session affinity is only sent to providers that accept it: {}",
        requests[0].body
    );
    assert!(
        requests[0].body.get("prompt_cache_key").is_none(),
        "prompt caching is suppressed while the harness owns breakpoints: {}",
        requests[0].body
    );
    // Anthropic requires an output cap, so an unset harness cap falls back to the
    // SDK's provider default rather than the harness value or a missing field.
    let fallback_cap = requests[1].body["max_tokens"]
        .as_u64()
        .unwrap_or_else(|| panic!("output cap is always sent: {}", requests[1].body));
    assert_ne!(fallback_cap, 99);
}
