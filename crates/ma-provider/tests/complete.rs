// SPDX-License-Identifier: Apache-2.0

//! Provider adapter integration suite: legacy completion proxy, Models API
//! semantics, model routing and outbound base URL policy, prompt-cache contract,
//! and recorded upstream fixtures against a local mock provider.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

#[path = "complete/cache_contract.rs"]
mod cache_contract;
#[path = "complete/models_api.rs"]
mod models_api;
#[path = "complete/models_catalog.rs"]
mod models_catalog;
#[path = "complete/models_providers.rs"]
mod models_providers;
#[path = "complete/routing.rs"]
mod routing;
#[path = "complete/support.rs"]
mod support;
#[path = "complete/upstream_fixtures.rs"]
mod upstream_fixtures;

use ma_provider::{ModelsError, ProviderConfig};
use serde_json::{Value, json};

use support::{MockProvider, MockResponse, TEST_API_KEY, assert_no_leaks, models_client_at};

fn completion_body() -> Value {
    json!({
        "completion": " Hello!",
        "id": "compl_1",
        "model": "claude-2.1",
        "stop_reason": "stop_sequence",
        "type": "completion"
    })
}

fn completion_payload() -> Value {
    json!({
        "model": "claude-2.1",
        "prompt": "\n\nHuman: hi\n\nAssistant:",
        "max_tokens_to_sample": 16
    })
}

#[tokio::test]
async fn complete_posts_payload_to_provider_with_auth_headers() {
    let mock = MockProvider::start(vec![MockResponse::json(
        axum::http::StatusCode::OK,
        completion_body(),
    )])
    .await;
    let payload = completion_payload();

    let response = models_client_at(&mock.base_url())
        .complete(&payload)
        .await
        .expect("complete");
    assert_eq!(response, completion_body());

    let requests = mock.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "POST");
    assert_eq!(requests[0].path, "/v1/complete");
    assert_eq!(requests[0].api_key.as_deref(), Some(TEST_API_KEY));
    assert_eq!(requests[0].anthropic_version.as_deref(), Some("2023-06-01"));
    assert_eq!(requests[0].body, payload);
}

#[tokio::test]
async fn complete_accepts_null_stop_reason_and_forwards_v1_base_url() {
    let body = json!({
        "completion": "done",
        "id": "compl_2",
        "model": "claude-2.1",
        "stop_reason": null,
        "type": "completion"
    });
    let mock = MockProvider::start(vec![MockResponse::json(
        axum::http::StatusCode::OK,
        body.clone(),
    )])
    .await;
    let client = models_client_at(&format!("{}/v1", mock.base_url()));

    let response = client
        .complete(&json!({"model": "m", "prompt": "p", "max_tokens_to_sample": 1}))
        .await
        .expect("complete");
    assert_eq!(response, body);
    assert_eq!(mock.requests()[0].path, "/v1/complete");
}

#[tokio::test]
async fn complete_rejects_invalid_response_shape() {
    let mock = MockProvider::start(vec![MockResponse::json(
        axum::http::StatusCode::OK,
        json!({"completion": "x", "id": "compl", "model": "m", "type": "completion"}),
    )])
    .await;
    let error = models_client_at(&mock.base_url())
        .complete(&json!({"model": "m", "prompt": "p", "max_tokens_to_sample": 1}))
        .await
        .expect_err("missing stop_reason");
    assert_eq!(
        error,
        ModelsError::Api("model provider returned an invalid response".to_owned())
    );

    let wrong_type = MockProvider::start(vec![MockResponse::json(
        axum::http::StatusCode::OK,
        json!({
            "completion": "x",
            "id": "compl",
            "model": "m",
            "stop_reason": 0,
            "type": "text"
        }),
    )])
    .await;
    let error = models_client_at(&wrong_type.base_url())
        .complete(&json!({"model": "m", "prompt": "p", "max_tokens_to_sample": 1}))
        .await
        .expect_err("wrong stop_reason/type");
    assert_eq!(
        error,
        ModelsError::Api("model provider returned an invalid response".to_owned())
    );
}

#[tokio::test]
async fn complete_maps_upstream_statuses_to_provider_errors() {
    let cases: [(u16, ModelsError); 10] = [
        (
            400,
            ModelsError::InvalidRequest("model provider rejected the request".to_owned()),
        ),
        (
            422,
            ModelsError::InvalidRequest("model provider rejected the request".to_owned()),
        ),
        (
            401,
            ModelsError::Authentication("model provider authentication failed".to_owned()),
        ),
        (
            403,
            ModelsError::Permission("model provider denied access".to_owned()),
        ),
        (404, ModelsError::NotFound("model not found".to_owned())),
        (
            429,
            ModelsError::RateLimit("model provider rate limit exceeded".to_owned(), None),
        ),
        (
            529,
            ModelsError::Overloaded("model provider is overloaded".to_owned(), None),
        ),
        (
            500,
            ModelsError::Api("model provider returned an error".to_owned()),
        ),
        (
            503,
            ModelsError::Api("model provider returned an error".to_owned()),
        ),
        (
            302,
            ModelsError::Api("model provider returned an unexpected response".to_owned()),
        ),
    ];
    let expected_requests = cases.len();
    let script = cases
        .iter()
        .map(|(status, _)| {
            MockResponse::provider_error(
                axum::http::StatusCode::from_u16(*status).expect("status"),
                "invalid_request_error",
                "upstream detail acct_secret_123",
            )
            .with_header("location", "http://other-origin.example.test/v1/complete")
        })
        .collect();
    let mock = MockProvider::start(script).await;
    let client = models_client_at(&mock.base_url());

    for (status, expected) in cases {
        let error = client
            .complete(&json!({"model": "m", "prompt": "p", "max_tokens_to_sample": 1}))
            .await
            .expect_err("status error");
        assert_eq!(error, expected, "status {status}");
        let message = error.to_string();
        assert!(!message.contains("acct_secret_123"), "{message}");
        assert_no_leaks(&message, &mock);
    }
    assert_eq!(
        mock.request_count(),
        expected_requests,
        "one request per failure: redirects are never followed"
    );
}

#[tokio::test]
async fn complete_rejects_non_json_success_bodies() {
    let mock = MockProvider::start(vec![MockResponse::raw(
        axum::http::StatusCode::OK,
        "text/html",
        "<html><body>completed</body></html>",
    )])
    .await;
    let error = models_client_at(&mock.base_url())
        .complete(&completion_payload())
        .await
        .expect_err("success body is not JSON");
    assert_eq!(
        error,
        ModelsError::Api("model provider returned an invalid response".to_owned())
    );
}

#[tokio::test]
async fn complete_rejects_oversized_success_bodies() {
    let oversized_body = format!(
        "{{\"completion\":\"{}\",\"id\":\"compl\",\"model\":\"m\",\"stop_reason\":null,\"type\":\"completion\"}}",
        "x".repeat(2 * 1024 * 1024 + 16)
    );
    let mock = MockProvider::start(vec![MockResponse::raw(
        axum::http::StatusCode::OK,
        "application/json",
        &oversized_body,
    )])
    .await;
    let error = models_client_at(&mock.base_url())
        .complete(&completion_payload())
        .await
        .expect_err("success body exceeds the 2 MiB cap");
    assert_eq!(
        error,
        ModelsError::Api("model provider returned an oversized response".to_owned())
    );
    assert_eq!(mock.request_count(), 1);
}

#[tokio::test]
async fn complete_requires_configured_provider() {
    let unconfigured = ma_provider::ModelsClient::new(ProviderConfig::new(
        None,
        None,
        Some("https://provider.example.test".to_owned()),
    ));
    let error = unconfigured
        .complete(&completion_payload())
        .await
        .expect_err("missing key");
    assert_eq!(
        error,
        ModelsError::Api("model provider is not configured".to_owned())
    );

    let invalid = ma_provider::ModelsClient::new(ProviderConfig::new(
        None,
        Some(TEST_API_KEY.to_owned()),
        Some("http://provider.example.test".to_owned()),
    ));
    let error = invalid
        .complete(&completion_payload())
        .await
        .expect_err("invalid base URL");
    assert_eq!(
        error,
        ModelsError::Api("model provider is not configured".to_owned())
    );
    assert!(!error.to_string().contains(TEST_API_KEY));
    assert!(
        !error.to_string().contains("provider.example.test"),
        "configuration failures do not echo the endpoint"
    );
}
