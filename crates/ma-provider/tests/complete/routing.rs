// SPDX-License-Identifier: Apache-2.0

//! Model-route resolution and outbound base URL policy (documented in
//! `docs/architecture.md`: https is required outside loopback, credentials, query
//! strings, and fragments are rejected, redirects are never followed).

use serde_json::{Value, json};

use super::support::*;

/// Resolution failure produced by configuring `base_url` as the provider endpoint.
fn base_url_error(base_url: &str) -> ma_harness::provider::ProviderFailure {
    router_at(base_url)
        .resolve(&json!("claude-sonnet-4-6"))
        .err()
        .unwrap_or_else(|| panic!("{base_url} must be rejected"))
}

fn resolve_error(model: Value) -> ma_harness::provider::ProviderFailure {
    router_at("https://provider.example.test")
        .resolve(&model)
        .err()
        .expect("resolution must fail")
}

#[tokio::test]
async fn resolves_model_object_and_reports_route_identity() {
    let mock = MockProvider::start(Vec::new()).await;
    let router = router_at(&mock.base_url());
    let route = router
        .resolve(&json!({"id": "anthropic/claude-opus-4-8", "temperature": 0.2}))
        .expect("model object resolves through its id field");

    assert_eq!(route.provider_id(), "anthropic");
    assert_eq!(route.wire_model(), "claude-opus-4-8");
    assert_eq!(route.route(), format!("{}/v1", mock.base_url()));
    let router_debug = format!("{router:?}");
    assert!(router_debug.contains("<redacted>"), "{router_debug}");
    assert!(!router_debug.contains(TEST_API_KEY), "{router_debug}");
}

#[tokio::test]
async fn rejects_model_values_without_a_usable_id_without_calling_upstream() {
    let mock = MockProvider::start(Vec::new()).await;
    let router = router_at(&mock.base_url());
    for model in [
        json!(""),
        json!("   "),
        json!(null),
        json!(42),
        json!([]),
        json!({}),
        json!({"id": 42}),
        json!({"id": null}),
        json!({"id": "   "}),
        json!({"model": "claude-sonnet-4-6"}),
        json!("anthropic/"),
        json!("anthropic/   "),
    ] {
        let error = router
            .resolve(&model)
            .err()
            .unwrap_or_else(|| panic!("{model} has no usable model id"));
        assert_eq!(error.message, "agent model is not configured", "{model}");
        assert!(!error.retryable);
        assert_eq!(error.error_type, "model_request_failed_error");
        assert_no_leaks(&error.message, &mock);
    }
    assert_eq!(mock.request_count(), 0, "configuration fails before egress");
}

#[test]
fn rejects_disabled_provider_prefixes() {
    for model in [
        "openai/gpt-5",
        "google/gemini-3-pro",
        "openai-compatible/claude-sonnet-4-6",
    ] {
        let error = resolve_error(json!(model));
        assert!(
            error.message.contains("is not enabled") && error.message.contains("anthropic"),
            "{error:?}"
        );
        assert!(!error.retryable);
        assert!(!error.message.contains(TEST_API_KEY), "{error:?}");
    }
}

#[test]
fn keeps_unknown_provider_prefixes_in_the_model_name() {
    // Only recognized provider namespaces split; anything else is the model name.
    let route = router_at(ma_provider::DEFAULT_ANTHROPIC_BASE_URL)
        .resolve(&json!("vercel/claude-sonnet-4-6"))
        .expect("unknown prefix is treated as a model name");
    assert_eq!(route.provider_id(), "anthropic");
    assert_eq!(route.wire_model(), "vercel/claude-sonnet-4-6");
    assert_eq!(route.route(), "https://api.anthropic.com/v1");
}

#[tokio::test]
async fn normalizes_the_messages_base_url_prefix_and_slashes() {
    let mock = MockProvider::start(Vec::new()).await;
    let cases = [
        (mock.base_url(), format!("{}/v1", mock.base_url())),
        (
            format!("{}/", mock.base_url()),
            format!("{}/v1", mock.base_url()),
        ),
        (
            format!("{}//", mock.base_url()),
            format!("{}/v1", mock.base_url()),
        ),
        (
            format!("{}/v1", mock.base_url()),
            format!("{}/v1", mock.base_url()),
        ),
        (
            format!("{}/v1/", mock.base_url()),
            format!("{}/v1", mock.base_url()),
        ),
        (
            format!("{}/gateway", mock.base_url()),
            format!("{}/gateway/v1", mock.base_url()),
        ),
        (
            format!("{}/gateway/v1", mock.base_url()),
            format!("{}/gateway/v1", mock.base_url()),
        ),
        (
            format!("  {}/v1  ", mock.base_url()),
            format!("{}/v1", mock.base_url()),
        ),
    ];
    for (configured, expected) in cases {
        let router = router_at(&configured);
        let route = router
            .resolve(&json!("claude-sonnet-4-6"))
            .expect("loopback base URL is accepted");
        assert_eq!(route.route(), expected, "configured {configured:?}");
    }
}

#[tokio::test]
async fn appends_the_gateway_subpath_once_on_the_wire() {
    let mock = MockProvider::start(vec![MockResponse::sse(basic_stream())]).await;
    let router = router_at(&format!("{}/gateway/", mock.base_url()));
    let route = resolve_route(&router).await;

    stream_response(&route, plain_request())
        .await
        .expect("stream over a gateway subpath");
    let requests = mock.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].path, "/gateway/v1/messages");
    assert_eq!(requests[0].method, "POST");
    assert_eq!(requests[0].api_key.as_deref(), Some(TEST_API_KEY));
    assert_eq!(
        requests[0].anthropic_version.as_deref(),
        Some("2023-06-01"),
        "the pinned Messages API version is sent on every call"
    );
}

#[test]
fn rejects_out_of_policy_base_urls_with_actionable_messages() {
    for (configured, expected) in [
        ("http://provider.example.test", "must use https"),
        ("  http://provider.example.test  ", "must use https"),
        ("http://metadata.google.internal", "must use https"),
        ("http://169.254.169.254", "must use https"),
        ("ftp://127.0.0.1:8080", "must use http or https"),
        ("file:///etc/passwd", "must use http or https"),
        ("https://", "not a valid URL"),
        ("not a url", "not a valid URL"),
        (
            "https://user:pass@provider.example.test",
            "must not contain credentials",
        ),
        (
            "https://provider.example.test?model=claude",
            "must not contain a query string",
        ),
        (
            "https://provider.example.test#fragment",
            "must not contain a fragment",
        ),
    ] {
        let error = base_url_error(configured);
        assert!(!error.retryable, "{configured}");
        assert_eq!(error.error_type, "model_request_failed_error");
        assert!(
            error.message.contains(expected),
            "{configured}: expected {expected:?}, got {error:?}"
        );
        assert!(!error.message.contains(TEST_API_KEY), "{configured}");
    }
}

#[test]
fn reports_a_missing_key_before_the_base_url_check() {
    let router = ma_provider::ProviderRouter::new(ma_provider::ProviderConfig::new(
        None,
        None,
        Some("http://provider.example.test".to_owned()),
    ));
    let error = router
        .resolve(&json!("claude-sonnet-4-6"))
        .err()
        .expect("no credentials configured");
    assert!(error.message.contains("MA_ANTHROPIC_API_KEY"), "{error:?}");
    assert!(
        !error.message.contains("provider.example.test"),
        "configuration errors do not echo the endpoint: {error:?}"
    );
}

#[test]
fn accepts_loopback_http_and_canonical_https() {
    for configured in [
        "http://localhost:8080",
        "http://LOCALHOST:8080",
        "http://127.0.0.1:8080",
        "http://[::1]:8080",
        "https://127.0.0.1:8443",
        "  https://api.anthropic.com  ",
        "https://gateway.internal.example/v1",
    ] {
        let router = ma_provider::ProviderRouter::new(ma_provider::ProviderConfig::new(
            None,
            Some(TEST_API_KEY.to_owned()),
            Some(configured.to_owned()),
        ));
        assert!(
            router.resolve(&json!("claude-sonnet-4-6")).is_ok(),
            "{configured} must be accepted"
        );
    }
}

#[test]
fn default_provider_prefix_and_default_route_match_the_pinned_default() {
    let route = router_at("https://api.anthropic.com")
        .resolve(&json!("claude-sonnet-4-6"))
        .expect("default provider accepts a bare model name");
    assert_eq!(route.provider_id(), ma_provider::DEFAULT_PROVIDER);
    assert_eq!(route.wire_model(), "claude-sonnet-4-6");
    assert_eq!(
        route.route(),
        format!("{}/v1", ma_provider::DEFAULT_ANTHROPIC_BASE_URL)
    );
}
