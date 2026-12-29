// SPDX-License-Identifier: Apache-2.0

//! Router behavior tests.

use super::*;
use axum::body::Body;
use axum::http::StatusCode;

use crate::test_state;
use axum::http::Request;
use tower::ServiceExt;

mod handlers;

fn test_router() -> Router {
    let store = ma_store::Store::connect_lazy("postgres://runtide:runtide@localhost:5432/runtide")
        .expect("lazy store");
    build_router(test_state(store))
}

async fn body_json(response: Response) -> serde_json::Value {
    let bytes = axum::body::to_bytes(response.into_body(), 64 * 1024)
        .await
        .expect("read body");
    serde_json::from_slice(&bytes).expect("json body")
}

#[tokio::test]
async fn healthz_reports_ok() {
    let response = test_router()
        .oneshot(
            Request::builder()
                .uri("/healthz")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        body_json(response).await,
        serde_json::json!({"status": "ok"})
    );
}

#[tokio::test]
async fn unknown_route_returns_error_envelope() {
    let response = test_router()
        .oneshot(
            Request::builder()
                .uri("/does-not-exist")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        body_json(response).await,
        serde_json::json!({
            "type": "error",
            "error": {"type": "not_found_error", "message": "route not found"},
        })
    );
}

#[tokio::test]
async fn api_route_without_beta_header_returns_400() {
    let response = test_router()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/agents")
                .header("content-type", "application/json")
                .body(Body::from("{}"))
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = body_json(response).await;
    assert_eq!(body["error"]["type"], "invalid_request_error");
}

#[tokio::test]
async fn api_route_without_credentials_returns_401() {
    let response = test_router()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/v1/agents")
                .header("anthropic-beta", ma_api::MANAGED_AGENTS_BETA)
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let body = body_json(response).await;
    assert_eq!(body["error"]["type"], "authentication_error");
}

#[tokio::test]
async fn wrong_method_returns_error_envelope() {
    let response = test_router()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/healthz")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(
        body_json(response).await,
        serde_json::json!({
            "type": "error",
            "error": {
                "type": "invalid_request_error",
                "message": "method not allowed for this route",
            },
        })
    );
}

#[tokio::test]
async fn readyz_returns_503_when_shutdown_is_triggered_before_database_access() {
    let store = ma_store::Store::connect_lazy("postgres://runtide:runtide@127.0.0.1:1/runtide")
        .expect("lazy store");
    let (tx, rx) = tokio::sync::watch::channel(true);
    let router = build_router_with_shutdown(test_state(store), rx);
    let response = router
        .oneshot(
            Request::builder()
                .uri("/readyz")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        response
            .headers()
            .get(axum::http::header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok()),
        Some("5")
    );
    assert_eq!(
        body_json(response).await,
        serde_json::json!({
            "type": "error",
            "error": {"type": "api_error", "message": "shutting down"},
        })
    );
    drop(tx);
}

#[tokio::test]
async fn readyz_returns_503_when_database_is_unreachable() {
    let store = ma_store::Store::connect_lazy("postgres://runtide:runtide@127.0.0.1:1/runtide")
        .expect("lazy store");
    let response = build_router(test_state(store))
        .oneshot(
            Request::builder()
                .uri("/readyz")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        body_json(response).await,
        serde_json::json!({
            "type": "error",
            "error": {"type": "api_error", "message": "database unavailable"},
        })
    );
}

#[test]
fn error_response_maps_status_and_envelope() {
    let response = error::error_response(&ApiError::Conflict("stale revision".to_owned()));
    assert_eq!(response.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn malformed_credentials_skip_database_and_api_responses_disable_caching() {
    let store = ma_store::Store::connect_lazy("postgres://runtide:runtide@127.0.0.1:1/runtide")
        .expect("lazy store");
    let mut state = test_state(store);
    state.auth_limiter = std::sync::Arc::new(crate::PreAuthLimiter::new(1, 1));
    let router = build_router(state);
    let request = || {
        Request::builder()
            .uri("/v1/agents")
            .header("anthropic-beta", ma_api::MANAGED_AGENTS_BETA)
            .header("x-api-key", "ma_key_short")
            .body(Body::empty())
            .expect("request")
    };

    let first = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        router.clone().oneshot(request()),
    )
    .await
    .expect("malformed credential must not wait on the database")
    .expect("response");
    assert_eq!(first.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        first
            .headers()
            .get("cache-control")
            .and_then(|value| value.to_str().ok()),
        Some("no-store")
    );
    assert_eq!(
        first
            .headers()
            .get("pragma")
            .and_then(|value| value.to_str().ok()),
        Some("no-cache")
    );

    let second = router.oneshot(request()).await.expect("response");
    assert_eq!(second.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(second.headers().contains_key("retry-after"));
    assert_eq!(
        second
            .headers()
            .get("cache-control")
            .and_then(|value| value.to_str().ok()),
        Some("no-store")
    );
}

#[tokio::test]
async fn public_enrollment_routes_skip_api_auth_and_disable_caching() {
    let store = ma_store::Store::connect_lazy("postgres://runtide:runtide@127.0.0.1:1/runtide")
        .expect("lazy store");
    let router = build_router(test_state(store));
    for (method, uri) in [
        ("GET", "/user-profiles/enrollment/not-a-token"),
        ("POST", "/user-profiles/enrollment/not-a-token/complete"),
        ("GET", "/user-profiles/enrollment/%FF"),
        ("POST", "/user-profiles/enrollment/%FF/complete"),
    ] {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{method} {uri}");
        assert_eq!(
            response
                .headers()
                .get("cache-control")
                .and_then(|value| value.to_str().ok()),
            Some("no-store")
        );
        assert_eq!(
            response
                .headers()
                .get("pragma")
                .and_then(|value| value.to_str().ok()),
            Some("no-cache")
        );
        let body = body_json(response).await;
        assert_eq!(body["type"], "error");
        assert_eq!(body["error"]["type"], "not_found_error");
        assert_eq!(body["error"]["message"], "resource not found");
    }
}

#[tokio::test]
async fn public_enrollment_routes_use_preauth_rate_limit() {
    let store = ma_store::Store::connect_lazy("postgres://runtide:runtide@127.0.0.1:1/runtide")
        .expect("lazy store");
    let mut state = test_state(store);
    state.auth_limiter = std::sync::Arc::new(crate::PreAuthLimiter::new(1, 1));
    let router = build_router(state);
    let request = || {
        Request::builder()
            .uri("/user-profiles/enrollment/not-a-token")
            .body(Body::empty())
            .expect("request")
    };
    let first = router.clone().oneshot(request()).await.expect("first");
    assert_eq!(first.status(), StatusCode::NOT_FOUND);
    let limited = router.oneshot(request()).await.expect("limited");
    assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(limited.headers().contains_key("retry-after"));
    assert_eq!(
        limited
            .headers()
            .get("cache-control")
            .and_then(|value| value.to_str().ok()),
        Some("no-store")
    );
}

#[test]
fn enrollment_tokens_are_redacted_from_request_trace_paths() {
    let token_uri: axum::http::Uri = "/user-profiles/enrollment/secret-token-value/complete"
        .parse()
        .expect("uri");
    let redacted = redact_enrollment_path(&token_uri);
    assert_eq!(redacted, "/user-profiles/enrollment/<redacted>");
    assert!(!redacted.contains("secret-token-value"));
    let other: axum::http::Uri = "/user-profiles/enrollmentx/other?x=1".parse().expect("uri");
    assert_eq!(
        redact_enrollment_path(&other),
        "/user-profiles/enrollmentx/other?x=1"
    );
}

#[tokio::test]
async fn probes_and_metrics_are_exempt_from_preauth_rate_limit() {
    let store = ma_store::Store::connect_lazy("postgres://runtide:runtide@127.0.0.1:1/runtide")
        .expect("lazy store");
    let mut state = test_state(store);
    state.auth_limiter = std::sync::Arc::new(crate::PreAuthLimiter::new(1, 1));
    let router = build_router(state);

    let api_request = || {
        Request::builder()
            .uri("/v1/agents")
            .header("anthropic-beta", ma_api::MANAGED_AGENTS_BETA)
            .header("x-api-key", "ma_key_short")
            .body(Body::empty())
            .expect("request")
    };
    let first = router.clone().oneshot(api_request()).await.expect("first");
    assert_eq!(first.status(), StatusCode::UNAUTHORIZED);
    let limited = router
        .clone()
        .oneshot(api_request())
        .await
        .expect("limited");
    assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);

    // Even with the `/v1` peer bucket exhausted, probes and metrics must not 429.
    for _ in 0..3 {
        let health = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/healthz")
                    .body(Body::empty())
                    .expect("healthz"),
            )
            .await
            .expect("healthz");
        assert_eq!(health.status(), StatusCode::OK);
    }
    let ready = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/readyz")
                .body(Body::empty())
                .expect("readyz"),
        )
        .await
        .expect("readyz");
    assert_eq!(ready.status(), StatusCode::SERVICE_UNAVAILABLE);

    let metrics = router
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .expect("metrics"),
        )
        .await
        .expect("metrics");
    assert_ne!(metrics.status(), StatusCode::TOO_MANY_REQUESTS);
}

#[tokio::test]
async fn method_not_allowed_responses_include_allow_header() {
    let router = test_router();
    for (method, uri, expected_allow) in [
        ("POST", "/healthz", "GET,HEAD"),
        ("PUT", "/user-profiles/enrollment/not-a-token", "GET,HEAD"),
        (
            "GET",
            "/user-profiles/enrollment/not-a-token/complete",
            "POST",
        ),
    ] {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
        let allow = response
            .headers()
            .get("allow")
            .and_then(|value| value.to_str().ok());
        assert_eq!(allow, Some(expected_allow), "{method} {uri}");
        let body = body_json(response).await;
        assert_eq!(body["error"]["type"], "invalid_request_error", "{body}");
    }
}

fn metric_counter(text: &str, name: &str, operation: &str, outcome: &str) -> u64 {
    let needle = format!("{name}{{operation=\"{operation}\",outcome=\"{outcome}\"}} ");
    text.lines()
        .find_map(|line| line.strip_prefix(&needle))
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(0)
}

#[tokio::test]
async fn launcher_body_failures_use_error_envelope_and_operation_ledger() {
    use bytes::Bytes;
    use tokio_stream::wrappers::ReceiverStream;

    let store = ma_store::Store::connect_lazy("postgres://runtide:runtide@127.0.0.1:1/runtide")
        .expect("lazy store");
    let token = format!("ma_lau_{}", "A".repeat(43));
    let mut state = test_state(store);
    state.max_body_bytes = 32;
    state.worker_launch.enabled = true;
    state
        .worker_launch
        .add_launcher_credential(&token)
        .expect("launcher token");
    let router = build_router(state);
    let metrics_before = crate::metrics::global().render_prometheus();
    let before = metric_counter(
        &metrics_before,
        "runtide_launcher_operations_total",
        "claims",
        "request_too_large",
    );

    let oversized = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/internal/launcher/claims")
                .header("authorization", format!("Bearer {token}"))
                .header("content-type", "application/json")
                .body(Body::from(r#"{"limit":4}"#.repeat(8)))
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(oversized.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        oversized
            .headers()
            .get("cache-control")
            .and_then(|value| value.to_str().ok()),
        Some("no-store")
    );
    let body = body_json(oversized).await;
    assert_eq!(body["type"], "error", "{body}");
    assert_eq!(body["error"]["type"], "request_too_large", "{body}");

    let (body_tx, body_rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(2);
    body_tx
        .try_send(Ok(Bytes::from_static(b"{")))
        .expect("first chunk");
    body_tx
        .try_send(Err(std::io::Error::other("connection reset")))
        .expect("stream failure");
    let aborted = router
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/internal/launcher/claims")
                .header("authorization", format!("Bearer {token}"))
                .header("content-type", "application/json")
                .body(Body::from_stream(ReceiverStream::new(body_rx)))
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(aborted.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let body = body_json(aborted).await;
    assert_eq!(body["type"], "error", "{body}");
    assert_eq!(body["error"]["type"], "request_too_large", "{body}");

    let metrics_after = crate::metrics::global().render_prometheus();
    let after = metric_counter(
        &metrics_after,
        "runtide_launcher_operations_total",
        "claims",
        "request_too_large",
    );
    assert!(
        after >= before + 2,
        "launcher body failures must increment the operation ledger: {before} -> {after}"
    );
}
