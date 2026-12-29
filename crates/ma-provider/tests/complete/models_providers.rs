// SPDX-License-Identifier: Apache-2.0

//! Multi-provider Models API behavior: OpenAI-compatible normalization, explicit
//! fallbacks, local pagination, provider selection, caching, and security bounds.

use axum::http::StatusCode;
use ma_provider::{ModelListQuery, ModelProviderProfile, ModelsError, ProviderProtocol};
use serde_json::{Value, json};

use super::support::*;

fn openai_profile(
    id: &str,
    base_url: &str,
    api_key: Option<&str>,
    list_models: bool,
    models: &[&str],
) -> ModelProviderProfile {
    ModelProviderProfile {
        id: id.to_owned(),
        protocol: ProviderProtocol::OpenAiCompatible,
        base_url: base_url.to_owned(),
        api_key: api_key.map(secrecy::SecretString::from),
        list_models,
        models: models.iter().map(|model| (*model).to_owned()).collect(),
        catalog: None,
    }
}

fn anthropic_profile(
    id: &str,
    base_url: &str,
    api_key: Option<&str>,
    list_models: bool,
    models: &[&str],
) -> ModelProviderProfile {
    ModelProviderProfile {
        id: id.to_owned(),
        protocol: ProviderProtocol::Anthropic,
        base_url: base_url.to_owned(),
        api_key: api_key.map(secrecy::SecretString::from),
        list_models,
        models: models.iter().map(|model| (*model).to_owned()).collect(),
        catalog: None,
    }
}

fn query(provider: Option<&str>) -> ModelListQuery {
    ModelListQuery {
        provider: provider.map(str::to_owned),
        ..ModelListQuery::default()
    }
}

fn data_ids(body: &Value) -> Vec<String> {
    body["data"]
        .as_array()
        .expect("data array")
        .iter()
        .map(|model| model["id"].as_str().expect("id").to_owned())
        .collect()
}

fn assert_model_info_shape(model: &Value, beta: bool) {
    let map = model.as_object().expect("model object");
    for field in [
        "id",
        "type",
        "display_name",
        "created_at",
        "max_input_tokens",
        "max_tokens",
        "capabilities",
    ] {
        assert!(map.contains_key(field), "missing {field}: {model}");
    }
    assert_eq!(model["type"], "model");
    assert!(model["max_input_tokens"].is_null());
    assert!(model["max_tokens"].is_null());
    assert!(model["capabilities"].is_null());
    assert_eq!(map.contains_key("allowed_fallback_models"), beta);
    if beta {
        assert!(model["allowed_fallback_models"].is_null());
    }
}

#[tokio::test]
async fn openai_data_list_normalizes_sorts_dedupes_and_paginates_locally() {
    let body = json!({
        "object": "list",
        "data": [
            {"id": "gpt-4.1", "display_name": "GPT 4.1", "created": 1700000000, "object": "model"},
            {"id": "gpt-5", "name": "GPT 5", "created_at": "2026-01-02T03:04:05+00:00"},
            {"id": "gpt-4.1", "display_name": "Duplicate"}
        ]
    });
    let mock = MockProvider::start(vec![MockResponse::json(StatusCode::OK, body)]).await;
    let client = models_client_from(
        "openai",
        vec![openai_profile(
            "openai",
            &mock.base_url(),
            Some("openai-secret"),
            true,
            &[],
        )],
    );

    let first = client.list_models(&query(None)).await.expect("list");
    assert_eq!(data_ids(&first), vec!["gpt-4.1", "gpt-5"]);
    assert_eq!(first["first_id"], "gpt-4.1");
    assert_eq!(first["last_id"], "gpt-5");
    assert_eq!(first["has_more"], false);
    for model in first["data"].as_array().expect("data") {
        assert_model_info_shape(model, false);
    }
    assert_eq!(first["data"][0]["display_name"], "GPT 4.1");
    assert_eq!(first["data"][0]["created_at"], "2023-11-14T22:13:20Z");
    assert_eq!(first["data"][1]["display_name"], "GPT 5");
    assert_eq!(first["data"][1]["created_at"], "2026-01-02T03:04:05+00:00");

    let requests = mock.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "GET");
    assert_eq!(requests[0].path, "/v1/models");
    assert_eq!(requests[0].query.as_deref(), None);
    assert_eq!(
        requests[0].authorization.as_deref(),
        Some("Bearer openai-secret")
    );
    assert_eq!(requests[0].api_key, None);

    // Cache hit: pagination and beta shaping stay local without another request.
    let paged = client
        .list_models(&ModelListQuery {
            after_id: Some("gpt-4.1".to_owned()),
            limit: 1,
            beta: true,
            ..ModelListQuery::default()
        })
        .await
        .expect("after page");
    assert_eq!(data_ids(&paged), vec!["gpt-5"]);
    assert_eq!(paged["has_more"], false);
    assert_model_info_shape(&paged["data"][0], true);

    let first_page = client
        .list_models(&ModelListQuery {
            limit: 1,
            ..ModelListQuery::default()
        })
        .await
        .expect("limit page");
    assert_eq!(data_ids(&first_page), vec!["gpt-4.1"]);
    assert_eq!(first_page["has_more"], true);

    let before_page = client
        .list_models(&ModelListQuery {
            before_id: Some("gpt-5".to_owned()),
            limit: 1,
            ..ModelListQuery::default()
        })
        .await
        .expect("before page");
    assert_eq!(data_ids(&before_page), vec!["gpt-4.1"]);
    assert_eq!(before_page["has_more"], false);

    let empty_page = client
        .list_models(&ModelListQuery {
            before_id: Some("gpt-4.1".to_owned()),
            ..ModelListQuery::default()
        })
        .await
        .expect("empty page");
    assert_eq!(data_ids(&empty_page), Vec::<String>::new());
    assert!(empty_page["first_id"].is_null());
    assert!(empty_page["last_id"].is_null());
    assert_eq!(empty_page["has_more"], false);

    for (query, expected) in [
        (
            ModelListQuery {
                before_id: Some("missing".to_owned()),
                ..ModelListQuery::default()
            },
            "before_id cursor not found",
        ),
        (
            ModelListQuery {
                after_id: Some("missing".to_owned()),
                ..ModelListQuery::default()
            },
            "after_id cursor not found",
        ),
    ] {
        let error = client
            .list_models(&query)
            .await
            .expect_err("unknown cursor");
        assert_eq!(error, ModelsError::InvalidRequest(expected.to_owned()));
    }
    assert_eq!(mock.request_count(), 1, "cached catalog served every page");
}

#[tokio::test]
async fn openai_accepts_models_array_and_map_shapes() {
    let array_mock = MockProvider::start(vec![MockResponse::json(
        StatusCode::OK,
        json!({"models": [
            {"id": "zeta", "display_name": "Zeta"},
            {"id": "alpha", "name": "Alpha"}
        ]}),
    )])
    .await;
    let array_client = models_client_from(
        "openai",
        vec![openai_profile(
            "openai",
            &array_mock.base_url(),
            None,
            true,
            &[],
        )],
    );
    let body = array_client
        .list_models(&query(None))
        .await
        .expect("array list");
    assert_eq!(data_ids(&body), vec!["alpha", "zeta"]);
    assert_eq!(body["data"][0]["display_name"], "Alpha");
    assert_eq!(body["data"][1]["display_name"], "Zeta");
    assert_eq!(body["data"][0]["created_at"], "1970-01-01T00:00:00Z");

    let map_mock = MockProvider::start(vec![MockResponse::json(
        StatusCode::OK,
        json!({"models": {
            "m2": {"display_name": "M2", "created_at": "not-a-date"},
            "m1": null
        }}),
    )])
    .await;
    let map_client = models_client_from(
        "openai",
        vec![openai_profile(
            "openai",
            &map_mock.base_url(),
            None,
            true,
            &[],
        )],
    );
    let body = map_client
        .list_models(&query(None))
        .await
        .expect("map list");
    assert_eq!(data_ids(&body), vec!["m1", "m2"]);
    assert_eq!(body["data"][0]["display_name"], "m1");
    assert_eq!(body["data"][1]["display_name"], "M2");
    assert_eq!(body["data"][1]["created_at"], "1970-01-01T00:00:00Z");
    assert_eq!(array_mock.requests()[0].authorization, None);
}

#[tokio::test]
async fn openai_base_url_normalization_appends_v1_models_once() {
    for (suffix, expected_path) in [
        ("", "/v1/models"),
        ("/v1", "/v1/models"),
        ("/v1/", "/v1/models"),
        ("/gateway/", "/gateway/v1/models"),
        ("/gateway/v1/", "/gateway/v1/models"),
    ] {
        let mock = MockProvider::start(vec![MockResponse::json(
            StatusCode::OK,
            json!({"data": [{"id": "m"}]}),
        )])
        .await;
        let base = format!("{}{suffix}", mock.base_url());
        let client = models_client_from(
            "openai",
            vec![openai_profile("openai", &base, None, true, &[])],
        );
        client.list_models(&query(None)).await.expect("list");
        assert_eq!(mock.requests()[0].path, expected_path, "{base}");
    }
}

#[tokio::test]
async fn openai_rejects_invalid_model_lists_and_bad_json() {
    for body in [
        json!({"data": [{"id": ""}]}),
        json!({"data": [{"id": "org/model"}]}),
        json!({"data": [{"name": "missing id"}]}),
        json!({"data": [{"id": 42}]}),
        json!({"data": "not-an-array"}),
        json!({"models": [null]}),
        json!({"models": {"ok": 42}}),
        json!({}),
    ] {
        let mock = MockProvider::start(vec![MockResponse::json(StatusCode::OK, body)]).await;
        let client = models_client_from(
            "openai",
            vec![openai_profile(
                "openai",
                &mock.base_url(),
                Some(TEST_API_KEY),
                true,
                &["fallback"],
            )],
        );
        let error = client
            .list_models(&query(None))
            .await
            .expect_err("invalid list");
        assert_eq!(
            error,
            ModelsError::Api("model provider returned an invalid model list".to_owned())
        );
        assert_no_leaks(&error.to_string(), &mock);
        assert_eq!(mock.request_count(), 1);
    }

    let bad_json = MockProvider::start(vec![MockResponse::raw(
        StatusCode::OK,
        "application/json",
        "{not json",
    )])
    .await;
    let client = models_client_from(
        "openai",
        vec![openai_profile(
            "openai",
            &bad_json.base_url(),
            None,
            true,
            &[],
        )],
    );
    let error = client
        .list_models(&query(None))
        .await
        .expect_err("bad json");
    assert_eq!(
        error,
        ModelsError::Api("model provider returned an invalid response".to_owned())
    );
}

#[tokio::test]
async fn explicit_models_serve_anonymous_catalogs_and_404_405_501_fallbacks() {
    // list_models=false never calls upstream.
    let mock = MockProvider::start(Vec::new()).await;
    let client = models_client_from(
        "openai",
        vec![openai_profile(
            "openai",
            &mock.base_url(),
            None,
            false,
            &["zeta", "alpha", "zeta"],
        )],
    );
    let body = client
        .list_models(&ModelListQuery {
            beta: true,
            ..ModelListQuery::default()
        })
        .await
        .expect("explicit list");
    assert_eq!(data_ids(&body), vec!["alpha", "zeta"]);
    assert_model_info_shape(&body["data"][0], true);
    assert_eq!(body["data"][0]["created_at"], "1970-01-01T00:00:00Z");
    let found = client
        .get_model_for_provider("zeta", false, None)
        .await
        .expect("explicit get");
    assert_model_info_shape(&found, false);
    assert_eq!(found["id"], "zeta");
    let missing = client
        .get_model_for_provider("missing", false, None)
        .await
        .expect_err("missing explicit model");
    assert_eq!(missing, ModelsError::NotFound("model not found".to_owned()));
    assert_eq!(mock.request_count(), 0);

    // 404/405/501 fall back to explicit models when native listing is unavailable.
    for status in [
        StatusCode::NOT_FOUND,
        StatusCode::METHOD_NOT_ALLOWED,
        StatusCode::NOT_IMPLEMENTED,
    ] {
        let mock = MockProvider::start(vec![
            MockResponse::provider_error(status, "not_found_error", "upstream detail"),
            MockResponse::provider_error(status, "not_found_error", "upstream detail"),
        ])
        .await;
        let client = models_client_from(
            "openai",
            vec![openai_profile(
                "openai",
                &mock.base_url(),
                Some(TEST_API_KEY),
                true,
                &["fallback-b", "fallback-a"],
            )],
        );
        let body = client
            .list_models(&query(None))
            .await
            .expect("fallback list");
        assert_eq!(data_ids(&body), vec!["fallback-a", "fallback-b"]);
        assert_eq!(mock.request_count(), 2);
    }

    // Without explicit models, unsupported native listing stays route-specific.
    for status in [
        StatusCode::NOT_FOUND,
        StatusCode::METHOD_NOT_ALLOWED,
        StatusCode::NOT_IMPLEMENTED,
    ] {
        let not_found = MockProvider::start(vec![
            MockResponse::provider_error(status, "not_found_error", "no listing"),
            MockResponse::provider_error(status, "not_found_error", "no listing"),
            MockResponse::provider_error(status, "not_found_error", "no listing"),
            MockResponse::provider_error(status, "not_found_error", "no listing"),
        ])
        .await;
        let client = models_client_from(
            "openai",
            vec![openai_profile(
                "openai",
                &not_found.base_url(),
                None,
                true,
                &[],
            )],
        );
        let error = client
            .list_models(&query(None))
            .await
            .expect_err("no models");
        assert_eq!(
            error,
            ModelsError::NotFound("model provider does not support listing models".to_owned())
        );
        assert_no_leaks(&error.to_string(), &not_found);
        let missing = client
            .get_model_for_provider("gpt-5", false, None)
            .await
            .expect_err("no explicit model");
        assert_eq!(missing, ModelsError::NotFound("model not found".to_owned()));
        assert_no_leaks(&missing.to_string(), &not_found);
        // List tries both candidates then marks unsupported; get reuses the marker.
        assert_eq!(not_found.request_count(), 2);
    }
}

#[tokio::test]
async fn openai_failures_never_fall_back_or_fabricate_empty_lists() {
    for (status, expected) in [
        (
            StatusCode::UNAUTHORIZED,
            ModelsError::Authentication("model provider authentication failed".to_owned()),
        ),
        (
            StatusCode::FORBIDDEN,
            ModelsError::Permission("model provider denied access".to_owned()),
        ),
        (
            StatusCode::TOO_MANY_REQUESTS,
            ModelsError::RateLimit("model provider rate limit exceeded".to_owned(), None),
        ),
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            ModelsError::Unavailable("model provider is unavailable".to_owned(), None),
        ),
        (
            StatusCode::SERVICE_UNAVAILABLE,
            ModelsError::Unavailable("model provider is unavailable".to_owned(), None),
        ),
        (
            StatusCode::BAD_REQUEST,
            ModelsError::InvalidRequest("model provider rejected the request".to_owned()),
        ),
    ] {
        let mock = MockProvider::start(vec![MockResponse::provider_error(
            status,
            "error",
            "leaky detail acct_secret_123",
        )])
        .await;
        let client = models_client_from(
            "openai",
            vec![openai_profile(
                "openai",
                &mock.base_url(),
                Some(TEST_API_KEY),
                true,
                &["fallback"],
            )],
        );
        let error = client.list_models(&query(None)).await.expect_err("failure");
        assert_eq!(error, expected);
        assert!(!error.to_string().contains("acct_secret_123"));
        assert_no_leaks(&error.to_string(), &mock);
        assert_eq!(mock.request_count(), 1);
    }

    let redirect = MockProvider::start(vec![
        MockResponse::json(StatusCode::FOUND, json!({}))
            .with_header("location", "http://other.example.test/v1/models"),
    ])
    .await;
    let client = models_client_from(
        "openai",
        vec![openai_profile(
            "openai",
            &redirect.base_url(),
            Some(TEST_API_KEY),
            true,
            &["fallback"],
        )],
    );
    let error = client
        .list_models(&query(None))
        .await
        .expect_err("redirect");
    assert_eq!(
        error,
        ModelsError::Api("model provider returned an unexpected response".to_owned())
    );
    assert_eq!(redirect.request_count(), 1, "redirects are never followed");

    let oversized_body = format!(
        "{{\"data\":[{{\"id\":\"big\",\"display_name\":\"{}\"}}]}}",
        "x".repeat(2 * 1024 * 1024 + 16)
    );
    let oversized = MockProvider::start(vec![MockResponse::raw(
        StatusCode::OK,
        "application/json",
        &oversized_body,
    )])
    .await;
    let client = models_client_from(
        "openai",
        vec![openai_profile(
            "openai",
            &oversized.base_url(),
            None,
            true,
            &["fallback"],
        )],
    );
    let error = client
        .list_models(&query(None))
        .await
        .expect_err("oversized");
    assert_eq!(
        error,
        ModelsError::Api("model provider returned an oversized response".to_owned())
    );
    assert_eq!(oversized.request_count(), 1);
}

#[tokio::test]
async fn anthropic_explicit_fallbacks_and_native_errors() {
    // list_models=false serves explicit models without contacting upstream.
    let mock = MockProvider::start(Vec::new()).await;
    let client = models_client_from(
        "anthropic",
        vec![anthropic_profile(
            "anthropic",
            &mock.base_url(),
            Some(TEST_API_KEY),
            false,
            &["claude-b", "claude-a"],
        )],
    );
    let body = client.list_models(&query(None)).await.expect("explicit");
    assert_eq!(data_ids(&body), vec!["claude-a", "claude-b"]);
    let get = client
        .get_model_for_provider("claude-b", true, None)
        .await
        .expect("explicit get");
    assert_model_info_shape(&get, true);
    assert_eq!(mock.request_count(), 0);

    for status in [
        StatusCode::NOT_FOUND,
        StatusCode::METHOD_NOT_ALLOWED,
        StatusCode::NOT_IMPLEMENTED,
    ] {
        let mock = MockProvider::start(vec![
            MockResponse::provider_error(status, "error", "detail"),
            MockResponse::provider_error(status, "error", "detail"),
            MockResponse::provider_error(status, "error", "detail"),
        ])
        .await;
        let client = models_client_from(
            "anthropic",
            vec![anthropic_profile(
                "anthropic",
                &mock.base_url(),
                Some(TEST_API_KEY),
                true,
                &["claude-fallback"],
            )],
        );
        let list = client
            .list_models(&query(None))
            .await
            .expect("list fallback");
        assert_eq!(data_ids(&list), vec!["claude-fallback"]);
        let get = client
            .get_model_for_provider("claude-fallback", false, None)
            .await
            .expect("get fallback");
        assert_eq!(get["id"], "claude-fallback");
        let missing = client
            .get_model_for_provider("missing", false, None)
            .await
            .expect_err("missing");
        assert_eq!(missing, ModelsError::NotFound("model not found".to_owned()));
    }

    let unauthorized = MockProvider::start(vec![MockResponse::provider_error(
        StatusCode::UNAUTHORIZED,
        "authentication_error",
        "secret detail",
    )])
    .await;
    let client = models_client_from(
        "anthropic",
        vec![anthropic_profile(
            "anthropic",
            &unauthorized.base_url(),
            Some(TEST_API_KEY),
            true,
            &["claude-fallback"],
        )],
    );
    let error = client.list_models(&query(None)).await.expect_err("401");
    assert_eq!(
        error,
        ModelsError::Authentication("model provider authentication failed".to_owned())
    );
    assert_eq!(unauthorized.request_count(), 1);
}

#[tokio::test]
async fn provider_query_selects_profiles_and_caches_partitioned_catalogs() {
    let anthropic_mock = MockProvider::start(vec![MockResponse::json(
        StatusCode::OK,
        json!({
            "data": [{"id": "claude-1", "type": "model"}],
            "first_id": "claude-1",
            "last_id": "claude-1",
            "has_more": false
        }),
    )])
    .await;
    let openai_mock = MockProvider::start(vec![
        MockResponse::json(StatusCode::OK, json!({"data": [{"id": "gpt-1"}]})),
        MockResponse::json(StatusCode::OK, json!({"data": [{"id": "local-1"}]})),
    ])
    .await;
    let client = models_client_from(
        "anthropic",
        vec![
            anthropic_profile(
                "anthropic",
                &anthropic_mock.base_url(),
                Some("anthropic-secret"),
                true,
                &[],
            ),
            openai_profile(
                "openai",
                &openai_mock.base_url(),
                Some("openai-secret"),
                true,
                &[],
            ),
            openai_profile("local", &openai_mock.base_url(), None, true, &[]),
        ],
    );

    let default_body = client.list_models(&query(None)).await.expect("default");
    assert_eq!(data_ids(&default_body), vec!["claude-1"]);
    assert_eq!(
        anthropic_mock.requests()[0].api_key.as_deref(),
        Some("anthropic-secret")
    );

    let selected = client
        .list_models(&query(Some("openai")))
        .await
        .expect("provider query");
    assert_eq!(data_ids(&selected), vec!["gpt-1"]);
    assert_eq!(
        openai_mock.requests()[0].authorization.as_deref(),
        Some("Bearer openai-secret")
    );

    let local = client
        .list_models(&query(Some("local")))
        .await
        .expect("local");
    assert_eq!(data_ids(&local), vec!["local-1"]);
    assert_eq!(openai_mock.requests()[1].authorization, None);

    // openai profile cached after first success; local is separate and also cached.
    let cached = client
        .list_models(&query(Some("openai")))
        .await
        .expect("cached");
    assert_eq!(data_ids(&cached), vec!["gpt-1"]);
    assert_eq!(openai_mock.request_count(), 2);
    assert_eq!(anthropic_mock.request_count(), 1);

    let normalized_get = client
        .get_model_for_provider("gpt-1", true, Some("openai"))
        .await
        .expect("normalized get");
    assert_model_info_shape(&normalized_get, true);
    assert_eq!(openai_mock.request_count(), 2);

    let unknown = client
        .list_models(&query(Some("missing")))
        .await
        .expect_err("unknown provider");
    assert_eq!(
        unknown,
        ModelsError::NotFound("model provider not found".to_owned())
    );
    let empty = client
        .list_models(&query(Some("  ")))
        .await
        .expect_err("empty provider");
    assert_eq!(
        empty,
        ModelsError::InvalidRequest("provider must not be empty".to_owned())
    );
    let missing_get = client
        .get_model_for_provider("gpt-missing", false, Some("openai"))
        .await
        .expect_err("normalized missing");
    assert_eq!(
        missing_get,
        ModelsError::NotFound("model not found".to_owned())
    );
}

#[tokio::test]
async fn openai_anonymous_profile_and_invalid_bearer_header_are_safe() {
    let mock = MockProvider::start(vec![MockResponse::json(
        StatusCode::OK,
        json!({"data": [{"id": "m"}]}),
    )])
    .await;
    let client = models_client_from(
        "openai",
        vec![openai_profile("openai", &mock.base_url(), None, true, &[])],
    );
    client
        .list_models(&query(None))
        .await
        .expect("anonymous list");
    assert_eq!(mock.requests()[0].authorization, None);

    let invalid = models_client_from(
        "openai",
        vec![openai_profile(
            "openai",
            &mock.base_url(),
            Some("bad\nkey"),
            true,
            &["fallback"],
        )],
    );
    let error = invalid
        .list_models(&query(None))
        .await
        .expect_err("bad key");
    assert_eq!(
        error,
        ModelsError::Api("model provider is not configured".to_owned())
    );
    assert!(!error.to_string().contains("bad"));
    assert_eq!(mock.request_count(), 1);
}
