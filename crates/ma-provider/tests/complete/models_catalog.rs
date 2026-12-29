// SPDX-License-Identifier: Apache-2.0

//! Catalog discovery override behavior: cross-protocol discovery, candidate fallback,
//! explicit path/key overrides, map normalization, and explicit fallback boundaries.

use axum::http::StatusCode;
use ma_provider::{
    CatalogConfig, ModelListQuery, ModelProviderProfile, ModelsClient, ModelsError, ProviderConfig,
    ProviderProtocol, ProviderRouter,
};
use secrecy::SecretString;
use serde_json::{Value, json};

use super::support::*;

fn ids(body: &Value) -> Vec<String> {
    body["data"]
        .as_array()
        .expect("data array")
        .iter()
        .map(|model| model["id"].as_str().expect("id").to_owned())
        .collect()
}

fn profile(
    id: &str,
    protocol: ProviderProtocol,
    base_url: &str,
    api_key: Option<&str>,
    list_models: bool,
    models: &[&str],
    catalog: Option<CatalogConfig>,
) -> ModelProviderProfile {
    ModelProviderProfile {
        id: id.to_owned(),
        protocol,
        base_url: base_url.to_owned(),
        api_key: api_key.map(SecretString::from),
        list_models,
        models: models.iter().map(|model| (*model).to_owned()).collect(),
        catalog,
    }
}

fn openai_catalog(protocol: ProviderProtocol, base_url: &str) -> CatalogConfig {
    CatalogConfig {
        protocol,
        base_url: base_url.to_owned(),
        api_key: Some(SecretString::from("catalog-secret")),
        list_models: true,
        path: None,
    }
}

fn query(provider: Option<&str>) -> ModelListQuery {
    ModelListQuery {
        provider: provider.map(str::to_owned),
        ..ModelListQuery::default()
    }
}

#[tokio::test]
async fn anthropic_profile_uses_openai_catalog_override_without_changing_inference_route() {
    let mock = MockProvider::start(vec![MockResponse::json(
        StatusCode::OK,
        json!({"data": [
            {"id": "model-b", "display_name": "Model B"},
            {"id": "model-a"}
        ]}),
    )])
    .await;
    let profile = profile(
        "gateway",
        ProviderProtocol::Anthropic,
        "https://inference.example.test",
        Some("profile-secret"),
        true,
        &["fallback"],
        Some(openai_catalog(
            ProviderProtocol::OpenAiCompatible,
            &format!("{}/v1", mock.base_url()),
        )),
    );
    let config = ProviderConfig::from_profiles("gateway".to_owned(), vec![profile]);
    let router = ProviderRouter::new(config.clone());
    let route = router.resolve(&json!("gateway/model-a")).expect("route");
    assert_eq!(route.route(), "https://inference.example.test/v1");
    let client = ModelsClient::new(config);

    let body = client
        .list_models(&query(None))
        .await
        .expect("catalog list");
    assert_eq!(ids(&body), vec!["model-a", "model-b"]);
    assert_eq!(body["data"][0]["display_name"], "model-a");
    assert_eq!(body["data"][1]["display_name"], "Model B");
    assert!(body["data"][0]["max_input_tokens"].is_null());
    assert!(body["data"][0]["max_tokens"].is_null());
    assert!(body["data"][0]["capabilities"].is_null());
    assert_eq!(body["data"][0]["created_at"], "1970-01-01T00:00:00Z");

    let requests = mock.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].path, "/v1/models");
    assert_eq!(requests[0].api_key, None);
    assert_eq!(
        requests[0].authorization.as_deref(),
        Some("Bearer catalog-secret")
    );

    let found = client
        .get_model_for_provider("model-b", true, None)
        .await
        .expect("normalized get");
    assert_eq!(found["id"], "model-b");
    assert_eq!(found["display_name"], "Model B");
    assert!(found["allowed_fallback_models"].is_null());
    assert_eq!(mock.request_count(), 1, "get reuses the cached catalog");
}

#[tokio::test]
async fn catalog_api_key_and_path_override_the_profile_values() {
    let mock = MockProvider::start(vec![MockResponse::json(
        StatusCode::OK,
        json!({"data": [{"id": "model-a"}]}),
    )])
    .await;
    let catalog = CatalogConfig {
        protocol: ProviderProtocol::OpenAiCompatible,
        base_url: mock.base_url(),
        api_key: Some(SecretString::from("catalog-secret")),
        list_models: true,
        path: Some("/custom/models".to_owned()),
    };
    let client = models_client_from(
        "gateway",
        vec![profile(
            "gateway",
            ProviderProtocol::OpenAiCompatible,
            &mock.base_url(),
            Some("profile-secret"),
            true,
            &[],
            Some(catalog),
        )],
    );
    let body = client.list_models(&query(None)).await.expect("list");
    assert_eq!(ids(&body), vec!["model-a"]);
    let requests = mock.requests();
    assert_eq!(requests[0].path, "/custom/models");
    assert_eq!(
        requests[0].authorization.as_deref(),
        Some("Bearer catalog-secret")
    );
}

#[tokio::test]
async fn openai_catalog_continues_to_next_candidate_only_on_unsupported_statuses() {
    for status in [
        StatusCode::NOT_FOUND,
        StatusCode::METHOD_NOT_ALLOWED,
        StatusCode::NOT_IMPLEMENTED,
    ] {
        let mock = MockProvider::start(vec![
            MockResponse::provider_error(status, "error", "missing endpoint"),
            MockResponse::json(StatusCode::OK, json!({"data": [{"id": "model-a"}]})),
        ])
        .await;
        let client = models_client_from(
            "gateway",
            vec![profile(
                "gateway",
                ProviderProtocol::OpenAiCompatible,
                &mock.base_url(),
                Some(TEST_API_KEY),
                true,
                &[],
                None,
            )],
        );
        let body = client
            .list_models(&query(None))
            .await
            .expect("fallback candidate");
        assert_eq!(ids(&body), vec!["model-a"]);
        let requests = mock.requests();
        assert_eq!(requests.len(), 2, "{status}");
        assert_eq!(requests[0].path, "/v1/models");
        assert_eq!(requests[1].path, "/models");
        for request in requests {
            assert_eq!(
                request.authorization.as_deref(),
                Some("Bearer provider-secret-test-key")
            );
        }
    }
}

#[tokio::test]
async fn unsupported_candidates_are_negatively_cached_for_explicit_fallback() {
    let mock = MockProvider::start(vec![
        MockResponse::provider_error(StatusCode::NOT_FOUND, "not_found_error", "missing"),
        MockResponse::provider_error(StatusCode::NOT_FOUND, "not_found_error", "missing"),
    ])
    .await;
    let client = models_client_from(
        "gateway",
        vec![profile(
            "gateway",
            ProviderProtocol::OpenAiCompatible,
            &mock.base_url(),
            Some(TEST_API_KEY),
            true,
            &["fallback-b", "fallback-a"],
            None,
        )],
    );
    let first = client
        .list_models(&query(None))
        .await
        .expect("explicit fallback");
    assert_eq!(ids(&first), vec!["fallback-a", "fallback-b"]);
    assert_eq!(mock.request_count(), 2);
    let second = client
        .list_models(&query(None))
        .await
        .expect("negative cache serves fallback");
    assert_eq!(ids(&second), vec!["fallback-a", "fallback-b"]);
    let found = client
        .get_model_for_provider("fallback-a", false, None)
        .await
        .expect("explicit get");
    assert_eq!(found["id"], "fallback-a");
    assert_eq!(mock.request_count(), 2, "unsupported TTL skips upstream");
}

#[tokio::test]
async fn unsupported_candidates_without_explicit_models_return_not_found_without_retry() {
    let mock = MockProvider::start(vec![
        MockResponse::provider_error(StatusCode::NOT_FOUND, "not_found_error", "missing"),
        MockResponse::provider_error(StatusCode::NOT_FOUND, "not_found_error", "missing"),
    ])
    .await;
    let client = models_client_from(
        "gateway",
        vec![profile(
            "gateway",
            ProviderProtocol::OpenAiCompatible,
            &mock.base_url(),
            Some(TEST_API_KEY),
            true,
            &[],
            None,
        )],
    );
    let expected_list =
        ModelsError::NotFound("model provider does not support listing models".to_owned());
    for _ in 0..2 {
        let error = client
            .list_models(&query(None))
            .await
            .expect_err("unsupported list");
        assert_eq!(error, expected_list);
    }
    let error = client
        .get_model_for_provider("model-a", false, None)
        .await
        .expect_err("unsupported get");
    assert_eq!(error, ModelsError::NotFound("model not found".to_owned()));
    assert_eq!(mock.request_count(), 2);
}

#[tokio::test]
async fn anthropic_unsupported_listing_is_negatively_cached() {
    for status in [
        StatusCode::NOT_FOUND,
        StatusCode::METHOD_NOT_ALLOWED,
        StatusCode::NOT_IMPLEMENTED,
    ] {
        let mock = MockProvider::start(vec![MockResponse::provider_error(
            status,
            "not_found_error",
            "unsupported",
        )])
        .await;
        let client = models_client_from(
            "gateway",
            vec![profile(
                "gateway",
                ProviderProtocol::Anthropic,
                &mock.base_url(),
                Some(TEST_API_KEY),
                true,
                &["fallback"],
                None,
            )],
        );
        let first = client
            .list_models(&query(None))
            .await
            .expect("explicit fallback");
        assert_eq!(ids(&first), vec!["fallback"]);
        let second = client
            .list_models(&query(None))
            .await
            .expect("negative cache serves fallback");
        assert_eq!(ids(&second), vec!["fallback"]);
        let found = client
            .get_model_for_provider("fallback", false, None)
            .await
            .expect("explicit get");
        assert_eq!(found["id"], "fallback");
        assert_eq!(mock.request_count(), 1, "{status}");
        let requests = mock.requests();
        assert_eq!(requests[0].path, "/v1/models");
    }
}

#[tokio::test]
async fn anthropic_get_404_with_explicit_fallback_does_not_poison_listing() {
    let mock = MockProvider::start(vec![
        MockResponse::provider_error(StatusCode::NOT_FOUND, "not_found_error", "missing"),
        MockResponse::json(
            StatusCode::OK,
            json!({
                "data": [{"id": "native-model", "type": "model"}],
                "first_id": "native-model",
                "last_id": "native-model",
                "has_more": false
            }),
        ),
    ])
    .await;
    let client = models_client_from(
        "gateway",
        vec![profile(
            "gateway",
            ProviderProtocol::Anthropic,
            &mock.base_url(),
            Some(TEST_API_KEY),
            true,
            &["fallback"],
            None,
        )],
    );
    let found = client
        .get_model_for_provider("fallback", false, None)
        .await
        .expect("explicit retrieve fallback");
    assert_eq!(found["id"], "fallback");
    let body = client
        .list_models(&query(None))
        .await
        .expect("native list still probes upstream");
    assert_eq!(ids(&body), vec!["native-model"]);
    let requests = mock.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].path, "/v1/models/fallback");
    assert_eq!(requests[1].path, "/v1/models");
}

#[tokio::test]
async fn openai_get_probe_does_not_set_provider_negative_cache_for_later_list() {
    for status in [
        StatusCode::NOT_FOUND,
        StatusCode::METHOD_NOT_ALLOWED,
        StatusCode::NOT_IMPLEMENTED,
    ] {
        let mock = MockProvider::start(vec![
            MockResponse::provider_error(status, "not_found_error", "missing"),
            MockResponse::provider_error(status, "not_found_error", "missing"),
            MockResponse::json(StatusCode::OK, json!({"data": [{"id": "model-a"}]})),
        ])
        .await;
        let client = models_client_from(
            "gateway",
            vec![profile(
                "gateway",
                ProviderProtocol::OpenAiCompatible,
                &mock.base_url(),
                Some(TEST_API_KEY),
                true,
                &[],
                None,
            )],
        );
        let error = client
            .get_model_for_provider("model-a", false, None)
            .await
            .expect_err("retrieve probes the catalog candidates");
        assert_eq!(error, ModelsError::NotFound("model not found".to_owned()));
        let body = client
            .list_models(&query(None))
            .await
            .expect("retrieve must not poison list discovery");
        assert_eq!(ids(&body), vec!["model-a"]);
        let requests = mock.requests();
        assert_eq!(requests.len(), 3, "{status}");
        assert_eq!(requests[0].path, "/v1/models");
        assert_eq!(requests[1].path, "/models");
        assert_eq!(requests[2].path, "/v1/models");
    }
}

#[tokio::test]
async fn anthropic_unsupported_without_explicit_models_returns_not_found_without_retry() {
    let mock = MockProvider::start(vec![MockResponse::provider_error(
        StatusCode::NOT_IMPLEMENTED,
        "not_found_error",
        "unsupported",
    )])
    .await;
    let client = models_client_from(
        "gateway",
        vec![profile(
            "gateway",
            ProviderProtocol::Anthropic,
            &mock.base_url(),
            Some(TEST_API_KEY),
            true,
            &[],
            None,
        )],
    );
    let expected_list =
        ModelsError::NotFound("model provider does not support listing models".to_owned());
    for _ in 0..2 {
        let error = client
            .list_models(&query(None))
            .await
            .expect_err("unsupported list");
        assert_eq!(error, expected_list);
    }
    let error = client
        .get_model_for_provider("model-a", false, None)
        .await
        .expect_err("unsupported get");
    assert_eq!(error, ModelsError::NotFound("model not found".to_owned()));
    assert_eq!(mock.request_count(), 1);
}

#[tokio::test]
async fn provider_failures_never_set_negative_catalog_cache() {
    for status in [
        StatusCode::UNAUTHORIZED,
        StatusCode::FORBIDDEN,
        StatusCode::TOO_MANY_REQUESTS,
        StatusCode::INTERNAL_SERVER_ERROR,
        StatusCode::SERVICE_UNAVAILABLE,
    ] {
        let mock = MockProvider::start(vec![
            MockResponse::provider_error(status, "error", "failure"),
            MockResponse::json(StatusCode::OK, json!({"data": [{"id": "model-a"}]})),
        ])
        .await;
        let client = models_client_from(
            "gateway",
            vec![profile(
                "gateway",
                ProviderProtocol::OpenAiCompatible,
                &mock.base_url(),
                Some(TEST_API_KEY),
                true,
                &["fallback"],
                None,
            )],
        );
        let error = client
            .list_models(&query(None))
            .await
            .expect_err("upstream failure");
        assert!(
            matches!(
                error,
                ModelsError::Authentication(_)
                    | ModelsError::Permission(_)
                    | ModelsError::RateLimit(_, _)
                    | ModelsError::Unavailable(_, _)
                    | ModelsError::Api(_)
            ),
            "{status}: {error:?}"
        );
        let body = client
            .list_models(&query(None))
            .await
            .expect("recovered upstream");
        assert_eq!(ids(&body), vec!["model-a"]);
        assert_eq!(mock.request_count(), 2, "{status}");
    }
}

#[tokio::test]
async fn unsupported_candidate_followed_by_failure_does_not_set_negative_cache() {
    let mock = MockProvider::start(vec![
        MockResponse::provider_error(StatusCode::NOT_FOUND, "not_found_error", "missing"),
        MockResponse::provider_error(StatusCode::INTERNAL_SERVER_ERROR, "error", "failure"),
        MockResponse::json(StatusCode::OK, json!({"data": [{"id": "model-a"}]})),
    ])
    .await;
    let client = models_client_from(
        "gateway",
        vec![profile(
            "gateway",
            ProviderProtocol::OpenAiCompatible,
            &mock.base_url(),
            Some(TEST_API_KEY),
            true,
            &["fallback"],
            None,
        )],
    );
    let error = client
        .list_models(&query(None))
        .await
        .expect_err("second candidate failed");
    assert_eq!(
        error,
        ModelsError::Unavailable("model provider is unavailable".to_owned(), None)
    );
    let body = client
        .list_models(&query(None))
        .await
        .expect("failure is not negatively cached");
    assert_eq!(ids(&body), vec!["model-a"]);
    let requests = mock.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].path, "/v1/models");
    assert_eq!(requests[1].path, "/models");
    assert_eq!(requests[2].path, "/v1/models");
}

#[tokio::test]
async fn auth_failure_stops_candidate_discovery_and_never_falls_back_explicitly() {
    let mock = MockProvider::start(vec![MockResponse::provider_error(
        StatusCode::UNAUTHORIZED,
        "authentication_error",
        "upstream detail",
    )])
    .await;
    let client = models_client_from(
        "gateway",
        vec![profile(
            "gateway",
            ProviderProtocol::OpenAiCompatible,
            &mock.base_url(),
            Some(TEST_API_KEY),
            true,
            &["fallback"],
            None,
        )],
    );
    let error = client
        .list_models(&query(None))
        .await
        .expect_err("auth error");
    assert_eq!(
        error,
        ModelsError::Authentication("model provider authentication failed".to_owned())
    );
    assert_no_leaks(&error.to_string(), &mock);
    let requests = mock.requests();
    assert_eq!(requests.len(), 1, "must not try /models or explicit models");
    assert_eq!(requests[0].path, "/v1/models");
}

#[tokio::test]
async fn catalog_list_models_false_serves_explicit_fallback_without_upstream() {
    let mock = MockProvider::start(Vec::new()).await;
    let catalog = CatalogConfig {
        protocol: ProviderProtocol::OpenAiCompatible,
        base_url: mock.base_url(),
        api_key: None,
        list_models: false,
        path: None,
    };
    let client = models_client_from(
        "gateway",
        vec![profile(
            "gateway",
            ProviderProtocol::Anthropic,
            "https://inference.example.test",
            Some(TEST_API_KEY),
            true,
            &["model-b", "model-a"],
            Some(catalog),
        )],
    );
    let body = client.list_models(&query(None)).await.expect("explicit");
    assert_eq!(ids(&body), vec!["model-a", "model-b"]);
    let found = client
        .get_model_for_provider("model-b", false, None)
        .await
        .expect("explicit get");
    assert_eq!(found["id"], "model-b");
    assert_eq!(mock.request_count(), 0);
}

#[tokio::test]
async fn openai_models_map_accepts_string_object_and_null_values() {
    let mock = MockProvider::start(vec![MockResponse::json(
        StatusCode::OK,
        json!({"models": {
            "m-string": "String Model",
            "m-object": {"display_name": "Object Model", "created_at": "not-a-date"},
            "m-null": null,
            "m-blank": "   "
        }}),
    )])
    .await;
    let client = models_client_from(
        "gateway",
        vec![profile(
            "gateway",
            ProviderProtocol::OpenAiCompatible,
            &mock.base_url(),
            None,
            true,
            &[],
            None,
        )],
    );
    let body = client.list_models(&query(None)).await.expect("map list");
    assert_eq!(
        ids(&body),
        vec!["m-blank", "m-null", "m-object", "m-string"]
    );
    assert_eq!(body["data"][0]["display_name"], "m-blank");
    assert_eq!(body["data"][1]["display_name"], "m-null");
    assert_eq!(body["data"][2]["display_name"], "Object Model");
    assert_eq!(body["data"][3]["display_name"], "String Model");
    assert_eq!(body["data"][2]["created_at"], "1970-01-01T00:00:00Z");
}

#[tokio::test]
async fn anthropic_catalog_override_keeps_native_passthrough_for_openai_profile() {
    let upstream = json!({
        "data": [{"id": "model-a", "type": "model", "display_name": "Model A"}],
        "first_id": "model-a",
        "last_id": "model-a",
        "has_more": false
    });
    let mock =
        MockProvider::start(vec![MockResponse::json(StatusCode::OK, upstream.clone())]).await;
    let catalog = CatalogConfig {
        protocol: ProviderProtocol::Anthropic,
        base_url: mock.base_url(),
        api_key: Some(SecretString::from("catalog-secret")),
        list_models: true,
        path: None,
    };
    let client = models_client_from(
        "gateway",
        vec![profile(
            "gateway",
            ProviderProtocol::OpenAiCompatible,
            "https://api.openai.com/v1",
            Some("profile-secret"),
            true,
            &[],
            Some(catalog),
        )],
    );
    let body = client
        .list_models(&ModelListQuery {
            beta: true,
            ..ModelListQuery::default()
        })
        .await
        .expect("passthrough list");
    assert_eq!(body, upstream);
    let requests = mock.requests();
    assert_eq!(requests[0].path, "/v1/models");
    assert_eq!(requests[0].api_key.as_deref(), Some("catalog-secret"));
    assert_eq!(requests[0].anthropic_version.as_deref(), Some("2023-06-01"));
    let query_text = requests[0].query.as_deref().unwrap_or("");
    assert!(query_text.contains("limit=20"), "{query_text}");
    assert!(query_text.contains("beta=true"), "{query_text}");
}
