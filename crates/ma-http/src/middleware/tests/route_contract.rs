// SPDX-License-Identifier: Apache-2.0

use axum::body::{Body, to_bytes};
use axum::http::header::CONTENT_TYPE;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::Response;
use ma_api::MANAGED_AGENTS_BETA;
use serde_json::{Value, json};

use super::validate_headers;
use crate::middleware::idempotency::{buffer_json_response, storable_headers, stored_response};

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
fn client_request_id_is_echoed_but_audit_correlation_is_server_minted() {
    let sent = headers(&[("x-request-id", " production-us-west-2 rollout-42 ")]);
    let ids = super::super::request_ids(&sent);
    assert_eq!(
        ids.client_request_id.as_deref(),
        Some("production-us-west-2 rollout-42")
    );
    assert_eq!(ids.response_header, "production-us-west-2 rollout-42");
    assert!(ids.persisted.starts_with("req_"));
    assert_eq!(ids.persisted.len(), "req_".len() + 32);
    assert_ne!(ids.persisted, ids.response_header);

    let overlong = "x".repeat(129);
    let ids = super::super::request_ids(&headers(&[("x-request-id", &overlong)]));
    assert!(ids.client_request_id.is_none());
    assert_eq!(ids.response_header, ids.persisted);

    let ids = super::super::request_ids(&headers(&[("x-request-id", "   ")]));
    assert!(ids.client_request_id.is_none());
    assert_eq!(ids.response_header, ids.persisted);
}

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

#[tokio::test]
async fn idempotency_stores_and_replays_no_content_responses() {
    let response = Response::builder()
        .status(StatusCode::NO_CONTENT)
        .body(Body::empty())
        .expect("response");
    let buffered = buffer_json_response(response)
        .await
        .expect("204 response must be storable");
    assert_eq!(buffered.parts.status, StatusCode::NO_CONTENT);
    assert_eq!(buffered.json, Value::Null);
    assert!(buffered.bytes.is_empty());

    let replay = stored_response(204, &buffered.json, &json!({}));
    assert_eq!(replay.status(), StatusCode::NO_CONTENT);
    assert!(replay.headers().get(CONTENT_TYPE).is_none());
    let body = to_bytes(replay.into_body(), 1024)
        .await
        .expect("replay body");
    assert!(body.is_empty());
}

#[tokio::test]
async fn idempotency_rejects_non_empty_non_json_bodies() {
    let response = Response::builder()
        .status(StatusCode::OK)
        .body(Body::from("not json"))
        .expect("response");
    let result = buffer_json_response(response).await;
    assert!(
        matches!(result, Err(ma_api::ApiError::Api(_))),
        "non-JSON body must not be stored"
    );

    let empty_ok = Response::builder()
        .status(StatusCode::OK)
        .body(Body::empty())
        .expect("response");
    assert!(
        buffer_json_response(empty_ok).await.is_err(),
        "empty non-no-content responses keep the JSON contract"
    );
}

#[tokio::test]
async fn idempotency_replays_json_responses_unchanged() {
    let response = Response::builder()
        .status(StatusCode::CREATED)
        .header(CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"id":"mem_1"}"#))
        .expect("response");
    let buffered = buffer_json_response(response).await.expect("buffered");
    assert_eq!(buffered.json, json!({"id": "mem_1"}));
    let replay = stored_response(201, &buffered.json, &json!({}));
    assert_eq!(replay.status(), StatusCode::CREATED);
    assert_eq!(replay.headers()[CONTENT_TYPE], "application/json");
    let body = to_bytes(replay.into_body(), 1024).await.expect("body");
    assert_eq!(&body[..], br#"{"id":"mem_1"}"#);
}

#[tokio::test]
async fn idempotency_replays_allowlisted_headers_and_drops_pipeline_headers() {
    let response = Response::builder()
        .status(StatusCode::TOO_MANY_REQUESTS)
        .header(CONTENT_TYPE, "application/json")
        .header("retry-after", "17")
        .header("x-request-id", "req-first")
        .header("cache-control", "no-store")
        .body(Body::from(
            r#"{"type":"error","error":{"type":"rate_limit_error","message":"limited"}}"#,
        ))
        .expect("response");
    let buffered = buffer_json_response(response).await.expect("buffered");
    let stored = storable_headers(&buffered.parts.headers);
    assert_eq!(stored["retry-after"], "17");
    assert!(stored.get("x-request-id").is_none());
    assert!(stored.get("cache-control").is_none());

    let replay = stored_response(429, &buffered.json, &stored);
    assert_eq!(replay.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        replay
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok()),
        Some("17")
    );
    assert!(replay.headers().get("x-request-id").is_none());
}
