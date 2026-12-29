// SPDX-License-Identifier: Apache-2.0

//! Provider/model route resolution over configured profiles.

use std::sync::Arc;

use async_trait::async_trait;
use ma_harness::model::ModelEventStream;
use ma_harness::provider::{ModelProviderRoute, ModelRequest, ModelRouteResolver, ProviderFailure};
use opencode_ai::{AuthSource, Client, Model, ModelDefinition, ModelLimits, Provider};
use secrecy::ExposeSecret;

use crate::config::ProviderConfig;
use crate::models::ModelsClient;
use crate::profile::ProviderProtocol;
use crate::{convert, request, transport};

/// A resolved provider/model route ready for one model call.
pub struct ResolvedRoute {
    pub(crate) provider_id: String,
    pub(crate) wire_model: String,
    pub(crate) route: String,
    pub(crate) model: Model,
    pub(crate) client: Client,
    pub(crate) prompt_cache: bool,
    pub(crate) options: request::ModelOptions,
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

    fn context_window(&self) -> Option<u64> {
        self.model.limits().and_then(|limits| limits.context)
    }

    async fn stream(
        &self,
        request: Arc<ModelRequest>,
    ) -> Result<ModelEventStream, ProviderFailure> {
        let provider_request = request::build_provider_request(
            &self.model,
            &request,
            self.prompt_cache,
            &self.options,
        );
        let stream = match self.client.stream(provider_request).await {
            Ok(stream) => stream,
            Err(error)
                if self.prompt_cache
                    && request::has_cache_breakpoints(&request.cache)
                    && request::is_cache_control_rejection(&error) =>
            {
                let fallback =
                    request::build_provider_request(&self.model, &request, false, &self.options);
                self.client
                    .stream(fallback)
                    .await
                    .map_err(convert::map_ai_error)?
            }
            Err(error) => return Err(convert::map_ai_error(error)),
        };
        Ok(convert::wrap_event_stream(stream))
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
            client: transport::build_provider_client().ok(),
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
        let (provider_id, wire_model) = split_model(
            raw_model,
            &self.config.default_provider,
            &self.config.providers,
        );
        let profile = self.config.profile(&provider_id).ok_or_else(|| {
            let configured = self.config.configured_ids().join(", ");
            if configured.is_empty() {
                config_failure(format!(
                    "provider {provider_id:?} is not enabled; only anthropic is supported"
                ))
            } else {
                config_failure(format!(
                    "provider {provider_id:?} is not enabled; configured providers are {configured}"
                ))
            }
        })?;
        if profile.protocol == ProviderProtocol::OpenAiCompatible {
            return Err(config_failure(format!(
                "provider {:?} uses the openai-compatible protocol; model inference for openai-compatible providers is not enabled (only anthropic protocol is supported)",
                profile.id
            )));
        }
        if wire_model.trim().is_empty() {
            return Err(config_failure("agent model is not configured"));
        }
        if profile.api_key.is_none() && self.config.require_anthropic_key() {
            return Err(config_failure("MA_ANTHROPIC_API_KEY is not configured"));
        }
        let base_url = transport::messages_base_url(
            &transport::validate_provider_base_url(&profile.base_url).map_err(config_failure)?,
        );
        let client = self
            .client
            .clone()
            .ok_or_else(|| config_failure("provider HTTP client could not be initialized"))?;
        let mut builder = Provider::builder(profile.id.as_str())
            .base_url(&base_url)
            .api(opencode_ai::apis::messages());
        if let Some(api_key) = &profile.api_key {
            builder = builder.auth(AuthSource::header("x-api-key", api_key.expose_secret()));
        }
        if let Some(context_window) = ma_harness::budget::known_context_window(wire_model) {
            builder = builder.catalog_model(
                "messages",
                wire_model,
                ModelDefinition::default().limits(ModelLimits {
                    context: Some(context_window),
                    input: None,
                    output: None,
                }),
            );
        }
        let provider = builder.build().map_err(convert::map_ai_error)?;
        let model = provider
            .try_model(wire_model)
            .map_err(convert::map_ai_error)?;
        Ok(Arc::new(ResolvedRoute {
            provider_id: profile.id.clone(),
            wire_model: wire_model.to_owned(),
            route: base_url,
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

pub(crate) fn split_model<'a>(
    raw: &'a str,
    default_provider: &str,
    profiles: &[crate::profile::ModelProviderProfile],
) -> (String, &'a str) {
    if let Some((prefix, rest)) = raw.split_once('/')
        && (prefix == default_provider
            || profiles.iter().any(|profile| profile.id == prefix)
            || matches!(
                prefix,
                "anthropic" | "openai" | "google" | "openai-compatible"
            ))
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
