// SPDX-License-Identifier: Apache-2.0

//! Models API endpoint semantics: the same upstream status means different things
//! per route, and no failure leaks upstream bodies, credentials, or endpoints.

use ma_provider::{
    MAX_MODEL_CURSOR_BYTES, MAX_MODEL_LIST_LIMIT, ModelListQuery, ModelsClient, ModelsError,
    ProviderConfig,
};
use serde_json::{Value, json};

use super::support::*;

/// Models API surface exercised against one scripted upstream status. The legacy
/// completion route keeps its own status suite in the crate-root test file.
#[derive(Clone, Copy, Debug)]
enum Endpoint {
    List,
    Get,
}

impl Endpoint {
    fn path(&self) -> &'static str {
        match self {
            Self::List => "/v1/models",
            Self::Get => "/v1/models/claude-sonnet-4-6",
        }
    }
}

async fn call_endpoint(client: &ModelsClient, endpoint: Endpoint) -> Result<Value, ModelsError> {
    match endpoint {
        Endpoint::List => client.list_models(&ModelListQuery::default()).await,
        Endpoint::Get => client.get_model("claude-sonnet-4-6", false).await,
    }
}

/// Upstream status to safe client-facing message, shared by every Models route.
const STATUS_CASES: [(u16, &str); 10] = [
    (400, "model provider rejected the request"),
    (401, "model provider authentication failed"),
    (403, "model provider denied access"),
    (408, "model provider is unavailable"),
    (422, "model provider rejected the request"),
    (429, "model provider rate limit exceeded"),
    (302, "model provider returned an unexpected response"),
    (500, "model provider is unavailable"),
    (503, "model provider is unavailable"),
    (529, "model provider is overloaded"),
];

#[tokio::test]
async fn classifies_upstream_statuses_consistently_across_models_endpoints() {
    for endpoint in [Endpoint::List, Endpoint::Get] {
        let script = STATUS_CASES
            .iter()
            .map(|(status, _)| {
                MockResponse::provider_error(
                    axum::http::StatusCode::from_u16(*status).expect("status"),
                    "invalid_request_error",
                    "upstream detail acct_secret_123",
                )
                .with_header("location", "http://other-origin.example.test/v1")
            })
            .collect();
        let mock = MockProvider::start(script).await;
        let client = models_client_at(&mock.base_url());
        for (status, expected) in STATUS_CASES {
            let error = call_endpoint(&client, endpoint)
                .await
                .expect_err("{status} must fail");
            assert_eq!(error.to_string(), expected, "{endpoint:?} status {status}");
            assert!(
                !error.to_string().contains("acct_secret_123"),
                "{endpoint:?} status {status}: upstream body leaked"
            );
            assert_no_leaks(&error.to_string(), &mock);
        }
        assert_eq!(
            mock.request_count(),
            STATUS_CASES.len(),
            "{endpoint:?} makes exactly one request per failure"
        );
        for request in mock.requests() {
            assert_eq!(request.method, "GET");
            assert_eq!(request.path, endpoint.path());
            assert_eq!(request.api_key.as_deref(), Some(TEST_API_KEY));
        }
    }
}

#[tokio::test]
async fn missing_model_get_does_not_mark_provider_catalog_unsupported() {
    for status in [
        axum::http::StatusCode::NOT_FOUND,
        axum::http::StatusCode::METHOD_NOT_ALLOWED,
        axum::http::StatusCode::NOT_IMPLEMENTED,
    ] {
        let mock = MockProvider::start(vec![
            MockResponse::provider_error(
                status,
                "not_found_error",
                "no such model for account acct_secret_123",
            ),
            MockResponse::json(axum::http::StatusCode::OK, list_body()),
            MockResponse::json(
                axum::http::StatusCode::OK,
                json!({"id": "claude-sonnet-4-6"}),
            ),
        ])
        .await;
        let client = models_client_at(&mock.base_url());

        let missing = client
            .get_model("claude-removed", false)
            .await
            .expect_err("single-resource route reports the missing model");
        assert_eq!(missing, ModelsError::NotFound("model not found".to_owned()));
        assert!(!missing.to_string().contains("acct_secret_123"));

        let listing = client
            .list_models(&ModelListQuery::default())
            .await
            .expect("a missing model must not poison the catalog listing");
        assert_eq!(listing["data"][0]["id"], "claude-sonnet-4-6");
        let found = client
            .get_model("claude-sonnet-4-6", false)
            .await
            .expect("later get still probes upstream");
        assert_eq!(found["id"], "claude-sonnet-4-6");

        let requests = mock.requests();
        assert_eq!(requests.len(), 3, "{status}");
        assert_eq!(requests[0].path, "/v1/models/claude-removed");
        assert_eq!(requests[1].path, "/v1/models");
        assert_eq!(requests[2].path, "/v1/models/claude-sonnet-4-6");
        assert_no_leaks(&missing.to_string(), &mock);
        assert_no_leaks(&listing.to_string(), &mock);
    }
}

#[tokio::test]
async fn rejects_blank_model_ids_before_contacting_the_provider() {
    let mock = MockProvider::start(Vec::new()).await;
    let client = models_client_at(&mock.base_url());
    for model_id in ["", "   ", "\t\n"] {
        let error = client
            .get_model(model_id, false)
            .await
            .expect_err("blank model id {model_id:?}");
        assert_eq!(
            error,
            ModelsError::InvalidRequest("model_id must not be empty".to_owned())
        );
    }
    assert_eq!(mock.request_count(), 0, "no egress for invalid input");
}

#[tokio::test]
async fn rejects_out_of_policy_page_sizes_before_contacting_the_provider() {
    let mock = MockProvider::start(Vec::new()).await;
    let client = models_client_at(&mock.base_url());
    for limit in [0, MAX_MODEL_LIST_LIMIT + 1] {
        let error = client
            .list_models(&ModelListQuery {
                limit,
                ..ModelListQuery::default()
            })
            .await
            .expect_err("limit {limit}");
        assert_eq!(
            error,
            ModelsError::InvalidRequest("limit must be between 1 and 1000".to_owned())
        );
    }
    assert_eq!(mock.request_count(), 0);
}

#[tokio::test]
async fn rejects_empty_and_oversized_cursors_before_contacting_the_provider() {
    let mock = MockProvider::start(Vec::new()).await;
    let client = models_client_at(&mock.base_url());
    for (before_id, after_id) in [
        (Some(String::new()), None),
        (None, Some(String::new())),
        (Some("a".repeat(MAX_MODEL_CURSOR_BYTES + 1)), None),
        (None, Some("a".repeat(MAX_MODEL_CURSOR_BYTES + 1))),
    ] {
        let error = client
            .list_models(&ModelListQuery {
                before_id,
                after_id,
                ..ModelListQuery::default()
            })
            .await
            .expect_err("cursor out of bounds");
        assert_eq!(
            error,
            ModelsError::InvalidRequest("cursor must be 1-256 characters".to_owned())
        );
    }
    assert_eq!(mock.request_count(), 0);
}

#[tokio::test]
async fn accepts_minimal_and_unknown_field_model_payloads() {
    let mock = MockProvider::start(vec![
        MockResponse::json(
            axum::http::StatusCode::OK,
            json!({"id": "claude-sonnet-4-6", "type": "model", "display_name": "Claude Sonnet 4.6"}),
        ),
        MockResponse::json(
            axum::http::StatusCode::OK,
            json!({
                "id": "claude-sonnet-4-6",
                "vendor": "Anthropic",
                "supported_billing_types": ["token"],
                "future_field": {"nested": [1, 2]}
            }),
        ),
    ])
    .await;
    let client = models_client_at(&mock.base_url());

    let minimal = client
        .get_model("claude-sonnet-4-6", false)
        .await
        .expect("minimal payload");
    assert_eq!(minimal["id"], "claude-sonnet-4-6");
    let extended = client
        .get_model("claude-sonnet-4-6", true)
        .await
        .expect("unknown fields are tolerated");
    assert_eq!(extended["vendor"], "Anthropic");

    let requests = mock.requests();
    assert_eq!(requests[0].query.as_deref(), None);
    assert_eq!(requests[1].query.as_deref(), Some("beta=true"));
}

#[tokio::test]
async fn rejects_invalid_single_resource_payload_shapes() {
    for body in [
        json!({"type": "model"}),
        json!({"id": 42}),
        json!({"id": null}),
        json!([]),
        json!("model"),
        json!(null),
    ] {
        let mock = MockProvider::start(vec![MockResponse::json(
            axum::http::StatusCode::OK,
            body.clone(),
        )])
        .await;
        let error = models_client_at(&mock.base_url())
            .get_model("claude-sonnet-4-6", false)
            .await
            .expect_err("payload {body} has no string id");
        assert_eq!(
            error,
            ModelsError::Api("model provider returned an invalid response".to_owned())
        );
        assert_no_leaks(&error.to_string(), &mock);
    }

    let mock = MockProvider::start(vec![MockResponse::raw(
        axum::http::StatusCode::OK,
        "text/html",
        "<html><body>ok</body></html>",
    )])
    .await;
    let error = models_client_at(&mock.base_url())
        .get_model("claude-sonnet-4-6", false)
        .await
        .expect_err("non-JSON success body");
    assert_eq!(
        error,
        ModelsError::Api("model provider returned an invalid response".to_owned())
    );
}

#[tokio::test]
async fn rejects_credentials_that_cannot_be_sent_as_headers() {
    let mock = MockProvider::start(Vec::new()).await;
    let client = ModelsClient::new(ProviderConfig::new(
        None,
        Some("bad\nkey".to_owned()),
        Some(mock.base_url()),
    ));

    let list = client
        .list_models(&ModelListQuery::default())
        .await
        .expect_err("credential is not a valid header value");
    let get = client
        .get_model("claude-sonnet-4-6", false)
        .await
        .expect_err("credential is not a valid header value");
    let complete = client
        .complete(&json!({"model": "m", "prompt": "p", "max_tokens_to_sample": 1}))
        .await
        .expect_err("credential is not a valid header value");
    for error in [list, get, complete] {
        assert_eq!(
            error,
            ModelsError::Api("model provider is not configured".to_owned())
        );
        assert!(!error.to_string().contains("bad"), "{error}");
    }
    assert_eq!(mock.request_count(), 0, "no egress with an unusable key");
}

fn list_body() -> Value {
    json!({
        "data": [{"id": "claude-sonnet-4-6", "type": "model"}],
        "first_id": "claude-sonnet-4-6",
        "last_id": "claude-sonnet-4-6",
        "has_more": false
    })
}

#[tokio::test]
async fn builds_models_paths_under_a_gateway_subpath() {
    let mock = MockProvider::start(vec![
        MockResponse::json(axum::http::StatusCode::OK, list_body()),
        MockResponse::json(
            axum::http::StatusCode::OK,
            json!({"id": "claude-sonnet-4-6"}),
        ),
        MockResponse::json(
            axum::http::StatusCode::OK,
            json!({
                "completion": " Hello!",
                "id": "compl_1",
                "model": "claude-2.1",
                "stop_reason": null,
                "type": "completion"
            }),
        ),
    ])
    .await;
    let client = models_client_at(&format!("{}/gateway/", mock.base_url()));

    client
        .list_models(&ModelListQuery::default())
        .await
        .expect("list under subpath");
    client
        .get_model("claude sonnet/4.6", false)
        .await
        .expect("get under subpath");
    client
        .complete(&json!({"model": "claude-2.1", "prompt": "p", "max_tokens_to_sample": 1}))
        .await
        .expect("complete under subpath");

    let requests = mock.requests();
    assert_eq!(requests[0].path, "/gateway/v1/models");
    assert_eq!(requests[1].path, "/gateway/v1/models/claude%20sonnet%2F4.6");
    assert_eq!(requests[2].path, "/gateway/v1/complete");
}
