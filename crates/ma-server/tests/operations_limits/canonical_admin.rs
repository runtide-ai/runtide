// SPDX-License-Identifier: Apache-2.0

//! Canonical Admin model-price, limits, and removed-alias contract tests.

use axum::http::StatusCode;
use serde_json::json;

use crate::common::{Auth, SetupOptions, TestServer, send};

#[tokio::test]
async fn canonical_model_price_and_removed_alias_contract() {
    let server = TestServer::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let router = &server.router;
    let admin_key = &server.admin_key;
    let workspace_id = &server.workspace_id;
    let item_path = "/v1/runtide/admin/model_prices/mock/mock-model";

    let (status, price) = send(
        router,
        "PUT",
        item_path,
        Auth::ApiKey(admin_key),
        Some(json!({
            "input_micros_per_million": 1_000_000,
            "output_micros_per_million": 2_000_000,
            "cache_read_micros_per_million": 100_000,
            "cache_creation_micros_per_million": 1_250_000
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{price}");
    assert_eq!(price["provider_id"], "mock");
    assert_eq!(price["model"], "mock-model");
    assert_eq!(price["input_micros_per_million"], 1_000_000);

    let (status, defaulted) = send(
        router,
        "PUT",
        item_path,
        Auth::ApiKey(admin_key),
        Some(json!({"input_micros_per_million": 3_000_000})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{defaulted}");
    assert_eq!(defaulted["provider_id"], "mock");
    assert_eq!(defaulted["model"], "mock-model");
    assert_eq!(defaulted["input_micros_per_million"], 3_000_000);
    assert_eq!(defaulted["output_micros_per_million"], 0);
    assert_eq!(defaulted["cache_read_micros_per_million"], 0);
    assert_eq!(defaulted["cache_creation_micros_per_million"], 0);

    for body in [
        Some(json!({
            "provider_id": "mock",
            "model": "mock-model",
            "input_micros_per_million": 1
        })),
        Some(json!({"input_micros_per_million": 1, "unknown_field": true})),
        Some(json!({"input_micros_per_million": -1})),
        None,
    ] {
        let (status, error) =
            send(router, "PUT", item_path, Auth::ApiKey(admin_key), body, &[]).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
        assert_eq!(error["error"]["type"], "invalid_request_error");
    }

    for method in ["POST", "PUT"] {
        let (status, error) = send(
            router,
            method,
            "/v1/runtide/admin/model_prices",
            Auth::ApiKey(admin_key),
            Some(json!({})),
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{error}");
    }

    for (method, path, expected) in [
        (
            "GET",
            "/v1/runtide/admin/usage/cost".to_owned(),
            StatusCode::NOT_FOUND,
        ),
        (
            "PATCH",
            "/v1/runtide/admin/limits".to_owned(),
            StatusCode::METHOD_NOT_ALLOWED,
        ),
        (
            "GET",
            format!("/v1/runtide/admin/workspaces/{workspace_id}/limits"),
            StatusCode::NOT_FOUND,
        ),
    ] {
        let (status, error) = send(router, method, &path, Auth::ApiKey(admin_key), None, &[]).await;
        assert_eq!(status, expected, "{method} {path}: {error}");
    }
}
