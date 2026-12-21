// SPDX-License-Identifier: Apache-2.0

//! Provider adapter and routing over the pinned `opencode-ai` SDK.

#![cfg_attr(test, allow(clippy::expect_used, clippy::panic, clippy::unwrap_used))]

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use ma_harness::model::ModelEventStream;
use ma_harness::provider::{ModelProviderRoute, ModelRequest, ModelRouteResolver, ProviderFailure};
use opencode_ai::{AuthSource, Client, Model, Provider};
use secrecy::{ExposeSecret, SecretString};
mod convert;
pub mod models;
mod request;
mod transport;
use self::convert::{map_ai_error, wrap_event_stream};
use self::request::{build_provider_request, has_cache_breakpoints, is_cache_control_rejection};
use self::transport::build_provider_client;
pub(crate) use self::transport::{messages_base_url, validate_anthropic_base_url};
pub use models::{
    DEFAULT_MODEL_LIST_LIMIT, MAX_MODEL_LIST_LIMIT, ModelListQuery, ModelsClient, ModelsError,
};
/// Connect timeout for outbound provider HTTP clients.
pub(crate) const PROVIDER_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Total request timeout for outbound provider HTTP clients.
pub(crate) const PROVIDER_REQUEST_TIMEOUT: Duration = Duration::from_secs(300);

/// Default provider id.
pub const DEFAULT_PROVIDER: &str = "anthropic";
/// Default Anthropic API base URL.
pub const DEFAULT_ANTHROPIC_BASE_URL: &str = "https://api.anthropic.com";

/// Server-side provider configuration for the harness runtime.
#[derive(Clone)]
pub struct ProviderConfig {
    /// Provider id used for bare model names.
    pub default_provider: String,
    /// Anthropic API key (server-side only).
    pub anthropic_api_key: Option<SecretString>,
    /// Optional Anthropic Messages base URL override.
    pub anthropic_base_url: Option<String>,
    /// Whether prompt-cache breakpoints are sent to the provider (default enabled).
    pub prompt_cache: bool,
}

impl Default for ProviderConfig {
    fn default() -> Self {
        Self {
            default_provider: String::new(),
            anthropic_api_key: None,
            anthropic_base_url: None,
            prompt_cache: true,
        }
    }
}

impl std::fmt::Debug for ProviderConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProviderConfig")
            .field("default_provider", &self.default_provider)
            .field("anthropic_api_key", &"<redacted>")
            .field("anthropic_base_url", &self.anthropic_base_url)
            .field("prompt_cache", &self.prompt_cache)
            .finish()
    }
}

impl ProviderConfig {
    /// Creates a config with defaults.
    #[must_use]
    pub fn new(
        default_provider: Option<String>,
        anthropic_api_key: Option<String>,
        anthropic_base_url: Option<String>,
    ) -> Self {
        Self {
            default_provider: default_provider
                .filter(|value| !value.trim().is_empty())
                .unwrap_or_else(|| DEFAULT_PROVIDER.to_owned()),
            anthropic_api_key: anthropic_api_key
                .filter(|value| !value.trim().is_empty())
                .map(SecretString::from),
            anthropic_base_url: anthropic_base_url.filter(|value| !value.trim().is_empty()),
            prompt_cache: true,
        }
    }

    /// Enables or disables prompt-cache breakpoints for compatible gateways.
    #[must_use]
    pub fn with_prompt_cache(mut self, enabled: bool) -> Self {
        self.prompt_cache = enabled;
        self
    }
}

/// A resolved provider/model route ready for one model call.
pub struct ResolvedRoute {
    provider_id: String,
    wire_model: String,
    route: String,
    model: Model,
    client: Client,
    prompt_cache: bool,
    options: request::ModelOptions,
}

impl std::fmt::Debug for ResolvedRoute {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedRoute")
            .field("provider_id", &self.provider_id)
            .field("wire_model", &self.wire_model)
            .field("route", &self.route)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl ModelProviderRoute for ResolvedRoute {
    fn provider_id(&self) -> &str {
        &self.provider_id
    }

    fn route(&self) -> &str {
        &self.route
    }

    fn wire_model(&self) -> &str {
        &self.wire_model
    }

    async fn stream(
        &self,
        request: Arc<ModelRequest>,
    ) -> Result<ModelEventStream, ProviderFailure> {
        let provider_request =
            build_provider_request(&self.model, &request, self.prompt_cache, &self.options);
        let stream = match self.client.stream(provider_request).await {
            Ok(stream) => stream,
            Err(error)
                if self.prompt_cache
                    && has_cache_breakpoints(&request.cache)
                    && is_cache_control_rejection(&error) =>
            {
                let fallback = build_provider_request(&self.model, &request, false, &self.options);
                self.client.stream(fallback).await.map_err(map_ai_error)?
            }
            Err(error) => return Err(map_ai_error(error)),
        };
        Ok(wrap_event_stream(stream))
    }
}

/// Resolves provider/model prefixes and builds `opencode-ai` routes.
#[derive(Clone)]
pub struct ProviderRouter {
    config: ProviderConfig,
    client: Option<Client>,
}

impl std::fmt::Debug for ProviderRouter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProviderRouter")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl ProviderRouter {
    /// Creates a router from server configuration.
    #[must_use]
    pub fn new(config: ProviderConfig) -> Self {
        Self {
            config,
            client: build_provider_client().ok(),
        }
    }

    /// Builds a Models API client from this router's provider configuration.
    #[must_use]
    pub fn models_client(&self) -> ModelsClient {
        ModelsClient::new(self.config.clone())
    }

    /// Resolves the session agent model value to a provider route.
    pub fn resolve(
        &self,
        model_value: &serde_json::Value,
    ) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        let raw_model = match model_value {
            serde_json::Value::String(value) => value.as_str(),
            serde_json::Value::Object(object) => object
                .get("id")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default(),
            _ => "",
        };
        if raw_model.trim().is_empty() {
            return Err(config_failure("agent model is not configured"));
        }
        let options = request::parse_model_options(model_value).map_err(config_failure)?;
        let (provider, wire_model) = split_model(raw_model, &self.config.default_provider);
        if provider != DEFAULT_PROVIDER {
            return Err(config_failure(format!(
                "provider {provider:?} is not enabled; only anthropic is supported"
            )));
        }
        if wire_model.trim().is_empty() {
            return Err(config_failure("agent model is not configured"));
        }
        let api_key = self
            .config
            .anthropic_api_key
            .as_ref()
            .map(|key| key.expose_secret())
            .ok_or_else(|| config_failure("MA_ANTHROPIC_API_KEY is not configured"))?;
        let raw_base_url = self
            .config
            .anthropic_base_url
            .as_deref()
            .unwrap_or(DEFAULT_ANTHROPIC_BASE_URL);
        let base_url =
            messages_base_url(&validate_anthropic_base_url(raw_base_url).map_err(config_failure)?);
        let client = self
            .client
            .clone()
            .ok_or_else(|| config_failure("provider HTTP client could not be initialized"))?;
        let provider = Provider::builder(DEFAULT_PROVIDER)
            .base_url(&base_url)
            .auth(AuthSource::header("x-api-key", api_key))
            .api(opencode_ai::apis::messages())
            .build()
            .map_err(map_ai_error)?;
        let model = provider.try_model(wire_model).map_err(map_ai_error)?;
        Ok(Arc::new(ResolvedRoute {
            provider_id: provider.id().to_string(),
            wire_model: wire_model.to_owned(),
            route: base_url.clone(),
            model,
            client,
            prompt_cache: self.config.prompt_cache,
            options,
        }))
    }
}

impl ModelRouteResolver for ProviderRouter {
    fn resolve(
        &self,
        model: &serde_json::Value,
    ) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        ProviderRouter::resolve(self, model)
    }
}

fn split_model<'a>(raw: &'a str, default_provider: &str) -> (String, &'a str) {
    if let Some((prefix, rest)) = raw.split_once('/')
        && matches!(
            prefix,
            "anthropic" | "openai" | "google" | "openai-compatible"
        )
    {
        return (prefix.to_owned(), rest);
    }
    (default_provider.to_owned(), raw)
}

fn config_failure(message: impl Into<String>) -> ProviderFailure {
    ProviderFailure {
        message: message.into(),
        retryable: false,
        retry_after: None,
        error_type: "model_request_failed_error".to_owned(),
        context_overflow: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn bare_model_uses_default_provider() {
        let (provider, model) = split_model("claude-sonnet-4-6", "anthropic");
        assert_eq!(provider, "anthropic");
        assert_eq!(model, "claude-sonnet-4-6");
    }

    #[test]
    fn prefixed_model_routes_provider() {
        let (provider, model) = split_model("anthropic/claude-sonnet-4-6", "anthropic");
        assert_eq!(provider, "anthropic");
        assert_eq!(model, "claude-sonnet-4-6");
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
        let router =
            ProviderRouter::new(ProviderConfig::new(None, Some("test-key".to_owned()), None));
        let error = router
            .resolve(&json!("openai/gpt-5"))
            .err()
            .expect("unsupported");
        assert!(!error.retryable);
        assert!(error.message.contains("not enabled"));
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
    fn validates_anthropic_base_url_scheme_credentials_and_path() {
        for bad in [
            "ftp://api.anthropic.com",
            "http://api.anthropic.com",
            "https://user:pass@api.anthropic.com",
            "https://api.anthropic.com?model=x",
            "https://api.anthropic.com#fragment",
            "not a url",
        ] {
            assert!(
                validate_anthropic_base_url(bad).is_err(),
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
        assert!(validate_anthropic_base_url("https://api.anthropic.com").is_ok());
        assert!(validate_anthropic_base_url("http://127.0.0.1:8080").is_ok());
        assert!(validate_anthropic_base_url("http://localhost:8080").is_ok());
        assert!(validate_anthropic_base_url("http://[::1]:8080").is_ok());
        let router = ProviderRouter::new(ProviderConfig::new(
            None,
            Some("test-key".to_owned()),
            Some("https://api.anthropic.com".to_owned()),
        ));
        assert!(router.resolve(&json!("claude-sonnet-4-6")).is_ok());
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
}
