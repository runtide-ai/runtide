// SPDX-License-Identifier: Apache-2.0

//! Readiness against a real database. `MA_DATABASE_URL` is required; CI sets it.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

mod common;

use std::sync::Arc;

use axum::body::Body;
use axum::http::{HeaderMap, Request, StatusCode};
use ma_server::session_fanout::SessionEventFanout;
use ma_server::{AppState, build_router};
use ma_store::blob::LocalBlobStore;
use ma_store::kms::LocalKms;
use tower::ServiceExt;

fn app_state(store: ma_store::Store) -> AppState {
    let fanout = Arc::new(SessionEventFanout::new(store.clone()));
    AppState {
        store,
        blob: Arc::new(LocalBlobStore::new(
            std::env::temp_dir().join("runtide-readyz-blobs"),
        )),
        kms: Arc::new(LocalKms::new("test-master-key")),
        max_body_bytes: 1024 * 1024,
        request_body_timeout: std::time::Duration::from_secs(60),
        enrollment_base_url: "http://127.0.0.1:8080".to_owned(),
        session_fanout: fanout,
        models: ma_server::default_models_client(),
        auth_limiter: Arc::new(ma_server::PreAuthLimiter::default()),
        oidc_issuer: None,
        oauth_runtime: ma_server::mcp_oauth::OAuthRuntimeConfig::default(),
        harnesses: Arc::new(ma_harness::registry::HarnessRegistry::new()),
        runtime_settings_defaults: ma_server::runtime_settings::RuntimeSettings::default(),
        isolation_guard: Arc::new(ma_runtime::isolation::IsolationGuard::default()),
        worker_launch: ma_server::config::WorkerLaunchConfig::default(),
        extensions: ma_server::config::ExtensionsConfig::default(),
    }
}

async fn send(
    store: ma_store::Store,
    method: &str,
    uri: &str,
    headers: &[(&str, &str)],
) -> (StatusCode, HeaderMap, serde_json::Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    let response = build_router(app_state(store))
        .oneshot(builder.body(Body::empty()).expect("request"))
        .await
        .expect("response");
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = axum::body::to_bytes(response.into_body(), 1024)
        .await
        .expect("body");
    (
        status,
        headers,
        serde_json::from_slice(&bytes).expect("json body"),
    )
}

#[tokio::test]
async fn readyz_returns_200_after_migrations() {
    let store = common::connect_store().await;
    let (status, headers, body) = send(store, "GET", "/readyz", &[]).await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        headers
            .get("content-type")
            .and_then(|value| value.to_str().ok()),
        Some("application/json"),
        "{headers:?}"
    );
    assert_eq!(
        body,
        serde_json::json!({"status": "ready", "isolation_profile": "workspace_shared"})
    );
}

#[tokio::test]
async fn healthz_answers_without_a_credential_or_a_database_round_trip() {
    let store = common::connect_store().await;
    let (status, headers, body) = send(store.clone(), "GET", "/healthz", &[]).await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, serde_json::json!({"status": "ok"}));
    assert_eq!(
        headers
            .get("content-type")
            .and_then(|value| value.to_str().ok()),
        Some("application/json"),
        "{headers:?}"
    );
    // Liveness must stay answerable when the credential store is unavailable, so
    // it is served from the pre-auth router: an unknown key changes nothing.
    let (guarded_status, _, guarded) = send(
        store,
        "GET",
        "/healthz",
        &[("x-api-key", "runtide-invalid")],
    )
    .await;
    assert_eq!(guarded_status, StatusCode::OK, "{guarded}");
    assert_eq!(guarded, body);
}

#[tokio::test]
async fn health_probes_stay_answerable_and_unknown_routes_report_an_envelope() {
    let store = common::connect_store().await;
    // Repeated liveness probes never turn into a throttle response.
    for _ in 0..12 {
        let (status, _, body) = send(store.clone(), "GET", "/healthz", &[]).await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    // An unknown non-API route is a routing answer, not an authentication
    // failure: no credential is demanded and no secret material is echoed.
    let (status, _, body) = send(store.clone(), "GET", "/no-such-route", &[]).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["type"], "error", "{body}");
    assert_eq!(body["error"]["type"], "not_found_error", "{body}");
    assert_eq!(body["error"]["message"], "route not found", "{body}");
    // Unknown `/v1` paths report the beta precondition first, then credentials,
    // so a typo never looks like an existing resource.
    let (status, _, body) = send(store.clone(), "GET", "/v1/no-such-route", &[]).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"]["type"], "invalid_request_error", "{body}");
    let (status, _, body) = send(
        store,
        "GET",
        "/v1/no-such-route",
        &[("anthropic-beta", ma_api::MANAGED_AGENTS_BETA)],
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
    assert_eq!(body["error"]["type"], "authentication_error", "{body}");
}

#[tokio::test]
async fn health_probes_reject_unsupported_methods_with_an_error_envelope() {
    let store = common::connect_store().await;
    for uri in ["/healthz", "/readyz"] {
        let (status, _, body) = send(store.clone(), "POST", uri, &[]).await;
        assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{uri}: {body}");
        assert_eq!(body["type"], "error", "{body}");
        assert_eq!(body["error"]["type"], "invalid_request_error", "{body}");
        assert_eq!(
            body["error"]["message"], "method not allowed for this route",
            "{body}"
        );
    }
}
