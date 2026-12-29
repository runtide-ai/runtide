// SPDX-License-Identifier: Apache-2.0

#![cfg(test)]

use axum::body::Body;
use axum::extract::{MatchedPath, Request};
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use tower::ServiceExt;

use super::*;

fn path_for(spec: &LauncherOperationSpec, launch_request_id: &str) -> String {
    spec.path_pattern
        .replace("{launch_request_id}", launch_request_id)
}

#[test]
fn closed_set_matches_only_known_method_and_path_pairs() {
    let cases = [
        ("POST", "/internal/launcher/claims", "claims", None),
        (
            "POST",
            "/internal/launcher/launches/launch_1/reports",
            "reports",
            Some("launch_1"),
        ),
        (
            "POST",
            "/internal/launcher/launches/launch_1/credentials",
            "credentials",
            Some("launch_1"),
        ),
        ("GET", "/internal/launcher/snapshot", "snapshot", None),
    ];
    assert_eq!(LAUNCHER_OPERATIONS.len(), cases.len());
    for (method, path, label, launch_request_id) in cases {
        let matched = match_launcher_operation(method, path).expect("matched operation");
        assert_eq!(matched.operation.as_str(), label);
        assert_eq!(matched.launch_request_id, launch_request_id);
    }
}

#[test]
fn rejects_wrong_methods_and_unknown_paths() {
    for (method, path) in [
        ("GET", "/internal/launcher/claims"),
        ("POST", "/internal/launcher/snapshot"),
        ("PATCH", "/internal/launcher/snapshot"),
        ("DELETE", "/internal/launcher/claims"),
        ("GET", "/internal/launcher/launches/launch_1/reports"),
        ("GET", "/internal/launcher/launches/launch_1/credentials"),
        ("POST", "/internal/launcher/desired-state"),
        ("POST", "/internal/launcher/unknown"),
        ("GET", "/internal/launcher"),
        ("GET", "/internal/launcher/"),
        ("GET", "/internal/launcherX/snapshot"),
        ("GET", "/v1/internal/launcher/snapshot"),
    ] {
        assert!(
            match_launcher_operation(method, path).is_none(),
            "{method} {path}"
        );
    }
}

#[test]
fn rejects_wrong_segment_count_and_empty_launch_request_id() {
    for path in [
        "/internal/launcher/claims/",
        "/internal/launcher/claims/extra",
        "/internal/launcher/launches//reports",
        "/internal/launcher/launches//credentials",
        "/internal/launcher/launches/launch_1",
        "/internal/launcher/launches/launch_1/reports/extra",
        "/internal/launcher/launches/launch_1/reports/",
        "/internal/launcher/launches/launch_1/credentials/extra",
        "/internal/launcher/launches/launch_1/other",
    ] {
        assert!(
            match_launcher_operation("POST", path).is_none(),
            "POST {path}"
        );
    }
    for path in [
        "/internal/launcher/snapshot/",
        "/internal/launcher/snapshot/a",
    ] {
        assert!(
            match_launcher_operation("GET", path).is_none(),
            "GET {path}"
        );
    }
}

#[test]
fn operation_labels_and_json_flags_come_from_the_table() {
    for spec in &LAUNCHER_OPERATIONS {
        let path = if spec.path_pattern.contains("{launch_request_id}") {
            path_for(spec, "launch_1")
        } else {
            spec.path_pattern.to_owned()
        };
        let operation = match_launcher_operation(spec.method, &path)
            .expect("table entry must match its own pattern")
            .operation;
        assert_eq!(operation.as_str(), spec.label);
        assert_eq!(operation.requires_json(), spec.requires_json);
    }
    assert!(
        match_launcher_operation("POST", "/internal/launcher/claims")
            .expect("claims")
            .operation
            .requires_json()
    );
    assert!(
        !match_launcher_operation("GET", "/internal/launcher/snapshot")
            .expect("snapshot")
            .operation
            .requires_json()
    );
}

async fn probe_matched_path(request: Request, _next: Next) -> Response {
    let matched = request
        .extensions()
        .get::<MatchedPath>()
        .map(|path| path.as_str().to_owned())
        .unwrap_or_default();
    (StatusCode::OK, matched).into_response()
}

#[tokio::test]
async fn route_registration_matches_the_operation_table() {
    let store = ma_store::Store::connect_lazy("postgres://runtide:runtide@127.0.0.1:1/runtide")
        .expect("lazy store");
    let router = register_launcher_routes(Router::new())
        .route_layer(axum::middleware::from_fn(probe_matched_path))
        .with_state(crate::test_state(store));

    for spec in &LAUNCHER_OPERATIONS {
        let path = path_for(spec, "launch_1");
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri(&path)
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::OK, "{}", spec.path_pattern);
        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .expect("body");
        assert_eq!(std::str::from_utf8(&body).expect("utf8"), spec.path_pattern);
    }

    let response = router
        .oneshot(
            Request::builder()
                .uri("/internal/launcher/unknown")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}
