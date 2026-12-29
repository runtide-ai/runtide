// SPDX-License-Identifier: Apache-2.0

//! Provider configuration, routing, and base URL policy unit tests.

use std::sync::Arc;

use secrecy::{ExposeSecret, SecretString};
use serde_json::json;

use super::*;
use crate::profile::ModelProviderProfile;

fn split<'a>(raw: &'a str, default_provider: &str) -> (String, &'a str) {
    router::split_model(raw, default_provider, &[])
}

#[test]
fn bare_model_uses_default_provider() {
    let (provider, model) = split("claude-sonnet-4-6", "anthropic");
    assert_eq!(provider, "anthropic");
    assert_eq!(model, "claude-sonnet-4-6");
}

#[test]
fn prefixed_model_routes_provider() {
    let (provider, model) = split("anthropic/claude-sonnet-4-6", "anthropic");
    assert_eq!(provider, "anthropic");
    assert_eq!(model, "claude-sonnet-4-6");
}

#[test]
fn configured_profile_prefix_is_recognized() {
    let profile = ModelProviderProfile {
        id: "gateway-eu".to_owned(),
        protocol: ProviderProtocol::Anthropic,
        base_url: "https://eu.example.test".to_owned(),
        api_key: None,
        list_models: true,
        models: Vec::new(),
        catalog: None,
    };
    let (provider, model) =
        router::split_model("gateway-eu/claude-sonnet", "anthropic", &[profile]);
    assert_eq!(provider, "gateway-eu");
    assert_eq!(model, "claude-sonnet");
}

#[test]
fn missing_api_key_is_non_retryable_configuration_error() {
    let router = ProviderRouter::new(ProviderConfig::new(None, None, None));
    let error = router
        .resolve(&json!("claude-sonnet-4-6"))
        .err()
        .expect("missing key");
    assert!(!error.retryable);
    assert!(error.message.contains("MA_ANTHROPIC_API_KEY"));
}

#[tokio::test]
async fn streams_against_local_mock_sse_server() {
    use axum::{Router, routing::post};
    use ma_harness::model::Message;
    use ma_harness::provider::ModelRequest;

    let sse = [
        "event: message_start\n",
        "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[],\"model\":\"claude-sonnet-4-6\",\"stop_reason\":null,\"stop_sequence\":null,\"usage\":{\"input_tokens\":10,\"output_tokens\":0}}}\n\n",
        "event: content_block_start\n",
        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
        "event: content_block_delta\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hello\"}}\n\n",
        "event: content_block_stop\n",
        "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
        "event: message_delta\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\",\"stop_sequence\":null},\"usage\":{\"output_tokens\":3}}\n\n",
        "event: message_stop\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    ]
    .join("");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let app = Router::new().route(
        "/v1/messages",
        post(move || {
            let sse = sse.clone();
            async move {
                (
                    [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
                    sse,
                )
            }
        }),
    );
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let router = ProviderRouter::new(ProviderConfig::new(
        None,
        Some("test-key".to_owned()),
        Some(format!("http://{addr}")),
    ));
    let route = router.resolve(&json!("claude-sonnet-4-6")).expect("route");
    let request = ModelRequest {
        system: "sys".to_owned(),
        messages: vec![Message::user("hi")],
        tools: Vec::new(),
        max_tokens: Some(32),
        session_id: None,
        cache: Default::default(),
    };
    let stream = route.stream(Arc::new(request)).await.expect("stream");
    let response = stream.collect_response().await.expect("response");
    assert_eq!(response.message.text(), "hello");
    assert_eq!(response.usage.expect("usage").input_tokens, Some(10));
    server.abort();
}

#[tokio::test]
async fn maps_rate_limit_http_error_to_retryable_failure() {
    use axum::{Router, routing::post};
    use ma_harness::model::Message;
    use ma_harness::provider::ModelRequest;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let app = Router::new().route(
        "/v1/messages",
        post(|| async {
            (
                axum::http::StatusCode::TOO_MANY_REQUESTS,
                [
                    (axum::http::header::CONTENT_TYPE, "application/json"),
                    (axum::http::header::RETRY_AFTER, "1"),
                ],
                json!({"type": "error", "error": {"type": "rate_limit_error", "message": "slow down"}}).to_string(),
            )
        }),
    );
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let router = ProviderRouter::new(ProviderConfig::new(
        None,
        Some("test-key".to_owned()),
        Some(format!("http://{addr}")),
    ));
    let route = router.resolve(&json!("claude-sonnet-4-6")).expect("route");
    let error = route
        .stream(Arc::new(ModelRequest {
            system: String::new(),
            messages: vec![Message::user("hi")],
            tools: Vec::new(),
            max_tokens: None,
            session_id: None,
            cache: Default::default(),
        }))
        .await
        .expect_err("rate limit");
    assert!(error.retryable);
    assert_eq!(error.error_type, "model_rate_limited_error");
    server.abort();
}

#[test]
fn unsupported_provider_is_rejected() {
    let router = ProviderRouter::new(ProviderConfig::new(None, Some("test-key".to_owned()), None));
    let error = router
        .resolve(&json!("openai/gpt-5"))
        .err()
        .expect("unsupported");
    assert!(!error.retryable);
    assert!(error.message.contains("not enabled"));
    assert!(error.message.contains("anthropic"));
}

#[test]
fn openai_compatible_profile_inference_is_rejected_as_not_enabled() {
    let profile = ModelProviderProfile {
        id: "openai".to_owned(),
        protocol: ProviderProtocol::OpenAiCompatible,
        base_url: DEFAULT_OPENAI_COMPATIBLE_BASE_URL.to_owned(),
        api_key: Some(SecretString::from("openai-secret")),
        list_models: true,
        models: Vec::new(),
        catalog: None,
    };
    let router = ProviderRouter::new(ProviderConfig::from_profiles(
        "openai".to_owned(),
        vec![profile],
    ));
    let error = router
        .resolve(&json!("gpt-5"))
        .err()
        .expect("openai-compatible inference disabled");
    assert!(!error.retryable);
    assert_eq!(error.error_type, "model_request_failed_error");
    assert!(error.message.contains("openai-compatible"), "{error:?}");
    assert!(error.message.contains("not enabled"), "{error:?}");
    assert!(!error.message.contains("openai-secret"), "{error:?}");
}

#[test]
fn multiple_anthropic_profiles_route_by_configured_prefix() {
    let profile = ModelProviderProfile {
        id: "gateway-eu".to_owned(),
        protocol: ProviderProtocol::Anthropic,
        base_url: "https://eu.gateway.example.test".to_owned(),
        api_key: Some(SecretString::from("eu-secret")),
        list_models: true,
        models: Vec::new(),
        catalog: None,
    };
    let router = ProviderRouter::new(ProviderConfig::from_profiles(
        "anthropic".to_owned(),
        vec![
            ModelProviderProfile {
                id: "anthropic".to_owned(),
                protocol: ProviderProtocol::Anthropic,
                base_url: DEFAULT_ANTHROPIC_BASE_URL.to_owned(),
                api_key: Some(SecretString::from("anthropic-secret")),
                list_models: true,
                models: Vec::new(),
                catalog: None,
            },
            profile,
        ],
    ));
    let route = router
        .resolve(&json!("gateway-eu/claude-sonnet-4-6"))
        .expect("configured profile resolves");
    assert_eq!(route.provider_id(), "gateway-eu");
    assert_eq!(route.wire_model(), "claude-sonnet-4-6");
    assert_eq!(route.route(), "https://eu.gateway.example.test/v1");
    let debug = format!("{router:?}");
    assert!(!debug.contains("eu-secret"), "{debug}");
    assert!(!debug.contains("anthropic-secret"), "{debug}");
}

#[test]
fn resolved_routes_expose_model_catalog_context_windows() {
    let router = ProviderRouter::new(ProviderConfig::new(None, Some("test-key".to_owned()), None));
    let extended = router
        .resolve(&json!("claude-sonnet-4-6"))
        .expect("extended route");
    assert_eq!(extended.context_window(), Some(1_000_000));
    let legacy = router
        .resolve(&json!("anthropic/claude-haiku-4-5"))
        .expect("legacy route");
    assert_eq!(legacy.context_window(), Some(200_000));
    let unknown = router
        .resolve(&json!("mystery-model"))
        .expect("unknown route");
    assert_eq!(unknown.context_window(), None);
}

#[test]
fn provider_config_debug_redacts_api_key() {
    let config = ProviderConfig::new(
        None,
        Some("sk-ant-super-secret".to_owned()),
        Some("https://example.test".to_owned()),
    );
    let debug = format!("{config:?}");
    assert!(debug.contains("<redacted>"), "{debug}");
    assert!(!debug.contains("sk-ant-super-secret"), "{debug}");
}

#[test]
fn validates_provider_base_url_scheme_credentials_and_path() {
    for bad in [
        "ftp://api.anthropic.com",
        "http://api.anthropic.com",
        "https://user:pass@api.anthropic.com",
        "https://api.anthropic.com?model=x",
        "https://api.anthropic.com#fragment",
        "not a url",
    ] {
        assert!(
            validate_provider_base_url(bad).is_err(),
            "{bad} should be rejected"
        );
        let router = ProviderRouter::new(ProviderConfig::new(
            None,
            Some("test-key".to_owned()),
            Some(bad.to_owned()),
        ));
        let error = router
            .resolve(&json!("claude-sonnet-4-6"))
            .err()
            .expect("invalid base url");
        assert!(!error.retryable);
        assert!(error.message.contains("base URL"), "{error:?}");
    }
    assert!(validate_provider_base_url("https://api.anthropic.com").is_ok());
    assert!(validate_provider_base_url("http://127.0.0.1:8080").is_ok());
    assert!(validate_provider_base_url("http://localhost:8080").is_ok());
    assert!(validate_provider_base_url("http://[::1]:8080").is_ok());
    let router = ProviderRouter::new(ProviderConfig::new(
        None,
        Some("test-key".to_owned()),
        Some("https://api.anthropic.com".to_owned()),
    ));
    assert!(router.resolve(&json!("claude-sonnet-4-6")).is_ok());
}

#[test]
fn catalog_path_validation_rejects_empty_and_dot_segments() {
    use crate::profile::validate_catalog_path;

    for valid in ["/models", "/v1/models", "/custom/models"] {
        assert!(validate_catalog_path(valid).is_ok(), "{valid}");
    }
    for invalid in [
        "",
        "/",
        "models",
        "/models?x=1",
        "/models#x",
        "/ models",
        "/./models",
        "/../models",
        "//x",
        "/models//x",
        "/models/",
    ] {
        assert!(
            validate_catalog_path(invalid).is_err(),
            "{invalid} should be rejected"
        );
    }
}

#[test]
fn profile_and_model_id_validation() {
    for valid in ["anthropic", "openai-compatible", "gw.eu-1_a"] {
        assert!(validate_provider_id(valid).is_ok(), "{valid}");
    }
    for invalid in ["", "a/b", "a b", "gpt@home", "../x", ".", "..", "..."] {
        assert!(validate_provider_id(invalid).is_err(), "{invalid}");
    }
    for valid in ["gpt-5", "claude-sonnet-4-6", "model.v1"] {
        assert!(validate_model_id(valid).is_ok(), "{valid}");
    }
    for invalid in ["", " gpt-5 ", "org/model", "model\n"] {
        assert!(validate_model_id(invalid).is_err(), "{invalid}");
    }
}

#[tokio::test]
async fn provider_does_not_forward_api_key_across_redirects() {
    use axum::{Router, http::StatusCode, response::IntoResponse, routing::post};
    use ma_harness::model::Message;
    use ma_harness::provider::ModelRequest;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let target_hits = Arc::new(AtomicUsize::new(0));
    let target_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind target");
    let target_addr = target_listener.local_addr().expect("target addr");
    let hits = target_hits.clone();
    let target_app = Router::new().route(
        "/v1/messages",
        post(move || {
            let hits = hits.clone();
            async move {
                hits.fetch_add(1, Ordering::SeqCst);
                (StatusCode::OK, "{}")
            }
        }),
    );
    let target_server = tokio::spawn(async move {
        let _ = axum::serve(target_listener, target_app).await;
    });

    let redirect_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind redirect");
    let redirect_addr = redirect_listener.local_addr().expect("redirect addr");
    let location = format!("http://{target_addr}/v1/messages");
    let redirect_app = Router::new().route(
        "/v1/messages",
        post(move || {
            let location = location.clone();
            async move {
                (
                    StatusCode::TEMPORARY_REDIRECT,
                    [(axum::http::header::LOCATION, location)],
                )
                    .into_response()
            }
        }),
    );
    let redirect_server = tokio::spawn(async move {
        let _ = axum::serve(redirect_listener, redirect_app).await;
    });

    let router = ProviderRouter::new(ProviderConfig::new(
        None,
        Some("test-key".to_owned()),
        Some(format!("http://{redirect_addr}")),
    ));
    let route = router.resolve(&json!("claude-sonnet-4-6")).expect("route");
    let result = route
        .stream(Arc::new(ModelRequest {
            system: String::new(),
            messages: vec![Message::user("hi")],
            tools: Vec::new(),
            max_tokens: None,
            session_id: None,
            cache: Default::default(),
        }))
        .await;
    match result {
        Err(_) => {}
        Ok(stream) => {
            assert!(
                stream.collect_response().await.is_err(),
                "redirect response must not be treated as a successful stream"
            );
        }
    }
    assert_eq!(target_hits.load(Ordering::SeqCst), 0);
    redirect_server.abort();
    target_server.abort();
}

#[test]
fn catalog_key_inheritance_is_same_origin_only() {
    let mut profile = ModelProviderProfile {
        id: "gateway".to_owned(),
        protocol: ProviderProtocol::Anthropic,
        base_url: "https://Gateway.Example.Test/anthropic".to_owned(),
        api_key: Some(SecretString::from("profile-secret")),
        list_models: true,
        models: Vec::new(),
        catalog: Some(CatalogConfig {
            protocol: ProviderProtocol::OpenAiCompatible,
            base_url: "https://gateway.example.test:443/v1".to_owned(),
            api_key: None,
            list_models: true,
            path: None,
        }),
    };
    assert_eq!(
        profile.catalog_api_key().map(|key| key.expose_secret()),
        Some("profile-secret")
    );
    profile
        .validate()
        .expect("same-origin inheritance is valid");

    let catalog = profile.catalog.as_mut().expect("catalog");
    catalog.base_url = "https://catalog.example.test/v1".to_owned();
    assert!(profile.catalog_api_key().is_none());
    let error = profile
        .validate()
        .expect_err("cross-origin catalog requires explicit key");
    assert!(error.contains("catalog.api_key"), "{error}");
    assert!(error.contains("catalog.api_key_env"), "{error}");

    profile.catalog.as_mut().expect("catalog").api_key = Some(SecretString::from("catalog-secret"));
    assert_eq!(
        profile.catalog_api_key().map(|key| key.expose_secret()),
        Some("catalog-secret")
    );
    profile.validate().expect("explicit catalog key is valid");

    assert!(urls_share_origin(
        "https://EXAMPLE.test:443/a",
        "https://example.test/b"
    ));
    assert!(!urls_share_origin(
        "https://example.test:443/a",
        "https://example.test:8443/b"
    ));
    assert!(!urls_share_origin(
        "http://127.0.0.1:8080",
        "https://127.0.0.1:8080"
    ));
}

#[test]
fn protocol_profile_and_disabled_router_edges_are_validated() {
    assert_eq!(ProviderProtocol::Anthropic.as_str(), "anthropic");
    assert_eq!(
        ProviderProtocol::OpenAiCompatible.as_str(),
        "openai-compatible"
    );
    assert_eq!(
        ProviderProtocol::Anthropic.default_base_url(),
        DEFAULT_ANTHROPIC_BASE_URL
    );
    assert_eq!(
        ProviderProtocol::OpenAiCompatible.default_base_url(),
        DEFAULT_OPENAI_COMPATIBLE_BASE_URL
    );
    assert!(validate_provider_base_url("   ").is_err());
    let profile = ModelProviderProfile {
        id: "gateway".to_owned(),
        protocol: ProviderProtocol::Anthropic,
        base_url: "https://gateway.example.test".to_owned(),
        api_key: None,
        list_models: false,
        models: vec!["claude-sonnet".to_owned()],
        catalog: Some(CatalogConfig {
            protocol: ProviderProtocol::OpenAiCompatible,
            base_url: "https://catalog.example.test/v1".to_owned(),
            api_key: None,
            list_models: true,
            path: Some("/models".to_owned()),
        }),
    };
    profile.validate().expect("valid catalog and models");
    let mut invalid_model = profile.clone();
    invalid_model.models = vec!["bad\u{7}model".to_owned()];
    assert!(
        invalid_model
            .validate()
            .expect_err("control char")
            .contains("control characters")
    );
    let mut empty = profile;
    empty.models.clear();
    empty.list_models = false;
    empty.catalog = None;
    assert!(
        empty
            .validate()
            .expect_err("explicit model required")
            .contains("at least one explicit model")
    );
    let router = ProviderRouter::new(ProviderConfig::from_profiles(
        "disabled".to_owned(),
        Vec::new(),
    ));
    let error = router
        .resolve(&json!("claude-sonnet-4-6"))
        .err()
        .expect("disabled provider");
    assert!(!error.retryable);
    assert!(error.message.contains("only anthropic is supported"));
}

#[tokio::test]
async fn provider_client_read_timeout_guards_stalled_response_body() {
    use std::time::Duration;

    use super::transport::build_http_client_with_timeouts;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        let mut request = [0u8; 1024];
        let _ = socket.read(&mut request).await.expect("read request");
        socket
            .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 4\r\nconnection: close\r\n\r\n")
            .await
            .expect("headers");
        std::future::pending::<()>().await;
    });
    let client =
        build_http_client_with_timeouts(Duration::from_secs(1), Duration::from_millis(100))
            .expect("client");
    let result = tokio::time::timeout(Duration::from_secs(5), async {
        let response = client
            .get(format!("http://{addr}/stream"))
            .send()
            .await
            .expect("headers");
        response.text().await
    })
    .await
    .expect("read timeout must fire before the outer timeout");
    assert!(result.is_err(), "stalled response body must fail");
    server.abort();
}
