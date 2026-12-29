// SPDX-License-Identifier: Apache-2.0

//! Models API client for Anthropic-compatible and OpenAI-compatible providers.

use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use reqwest::header::HeaderMap;
use serde_json::Value;
use thiserror::Error;
use url::Url;

use crate::config::ProviderConfig;
use crate::profile::{ModelProviderProfile, ProviderProtocol};
use crate::transport::{build_http_client, messages_base_url, validate_provider_base_url};

pub(crate) mod cache;
mod catalog;
pub(crate) mod normalize;
mod upstream;

use self::cache::CatalogCache;
use self::catalog::CatalogRoute;
use self::normalize::{find_model, list_page};
use self::upstream::{
    MODEL_REQUEST_TIMEOUT, UpstreamResponse, anthropic_endpoint_url, anthropic_headers,
    complete_url, get_upstream, header_value, invalid_response, map_complete_status, map_status,
    not_configured, read_limited_body, unavailable, unsupported_listing_status,
    validate_complete_response, validate_list_response, validate_model_response,
};

const ANTHROPIC_VERSION: &str = "2023-06-01";
const X_API_KEY: &str = "x-api-key";

/// Default number of models requested per page.
pub const DEFAULT_MODEL_LIST_LIMIT: u32 = 20;
/// Maximum number of models requested per page.
pub const MAX_MODEL_LIST_LIMIT: u32 = 1_000;
/// Maximum byte length for `before_id`/`after_id` pagination cursors.
pub const MAX_MODEL_CURSOR_BYTES: usize = 256;

/// Validated query parameters for listing provider models.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelListQuery {
    /// Return the page immediately before this model identifier.
    pub before_id: Option<String>,
    /// Return the page immediately after this model identifier.
    pub after_id: Option<String>,
    /// Requested page size, `1..=1000`.
    pub limit: u32,
    /// Whether to select the provider's beta Models API variant.
    pub beta: bool,
    /// Optional configured provider profile id; defaults to the server default provider.
    pub provider: Option<String>,
}

impl Default for ModelListQuery {
    fn default() -> Self {
        Self {
            before_id: None,
            after_id: None,
            limit: DEFAULT_MODEL_LIST_LIMIT,
            beta: false,
            provider: None,
        }
    }
}

impl ModelListQuery {
    /// Validates the query against the pinned Models API schema.
    pub fn validate(&self) -> Result<(), ModelsError> {
        if self.limit == 0 || self.limit > MAX_MODEL_LIST_LIMIT {
            return Err(ModelsError::InvalidRequest(format!(
                "limit must be between 1 and {MAX_MODEL_LIST_LIMIT}"
            )));
        }
        if self.before_id.is_some() && self.after_id.is_some() {
            return Err(ModelsError::InvalidRequest(
                "before_id and after_id cannot be used together".to_owned(),
            ));
        }
        for cursor in [self.before_id.as_deref(), self.after_id.as_deref()]
            .into_iter()
            .flatten()
        {
            if cursor.is_empty() || cursor.len() > MAX_MODEL_CURSOR_BYTES {
                return Err(ModelsError::InvalidRequest(format!(
                    "cursor must be 1-{MAX_MODEL_CURSOR_BYTES} characters"
                )));
            }
        }
        if self
            .provider
            .as_deref()
            .is_some_and(|provider| provider.trim().is_empty())
        {
            return Err(ModelsError::InvalidRequest(
                "provider must not be empty".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Safe failure classification from the configured model provider.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ModelsError {
    /// The provider rejected the request as malformed.
    #[error("{0}")]
    InvalidRequest(String),
    /// The provider rejected the configured credentials.
    #[error("{0}")]
    Authentication(String),
    /// The provider denied the configured credentials access.
    #[error("{0}")]
    Permission(String),
    /// The requested resource does not exist.
    #[error("{0}")]
    NotFound(String),
    /// The provider rate limited the request, optionally with a `Retry-After` hint.
    #[error("{0}")]
    RateLimit(String, Option<Duration>),
    /// The provider returned an unexpected server failure.
    #[error("{0}")]
    Api(String),
    /// The provider could not be reached, timed out, or is temporarily unavailable.
    #[error("{0}")]
    Unavailable(String, Option<Duration>),
    /// The provider is overloaded, optionally with a `Retry-After` hint.
    #[error("{0}")]
    Overloaded(String, Option<Duration>),
}

impl ModelsError {
    /// Provider-supplied `Retry-After` hint for retryable variants, capped at 30 seconds.
    #[must_use]
    pub fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::RateLimit(_, retry_after)
            | Self::Unavailable(_, retry_after)
            | Self::Overloaded(_, retry_after) => *retry_after,
            _ => None,
        }
    }
}

/// Client for configured provider Models APIs.
#[derive(Clone)]
pub struct ModelsClient {
    config: ProviderConfig,
    http: Option<reqwest::Client>,
    pub(crate) cache: Arc<Mutex<CatalogCache>>,
    request_timeout: Duration,
}

impl fmt::Debug for ModelsClient {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ModelsClient")
            .field("configured", &self.http.is_some())
            .finish_non_exhaustive()
    }
}

impl ModelsClient {
    /// Builds a Models API client from server provider configuration.
    #[must_use]
    pub fn new(config: ProviderConfig) -> Self {
        Self::new_with_timeout(config, MODEL_REQUEST_TIMEOUT)
    }

    pub(crate) fn new_with_timeout(config: ProviderConfig, request_timeout: Duration) -> Self {
        Self {
            http: build_http_client().ok(),
            config,
            cache: Arc::new(Mutex::new(CatalogCache::new())),
            request_timeout,
        }
    }

    /// Lists models from the configured provider.
    pub async fn list_models(&self, query: &ModelListQuery) -> Result<Value, ModelsError> {
        query.validate()?;
        let profile = self.resolve_profile(query.provider.as_deref())?;
        self.list_for_profile(profile, query).await
    }

    async fn list_for_profile(
        &self,
        profile: &ModelProviderProfile,
        query: &ModelListQuery,
    ) -> Result<Value, ModelsError> {
        if !profile.catalog_list_models() {
            return self.explicit_list(profile, query);
        }
        let base = self.validated_catalog_base_url(profile)?;
        match profile.catalog_protocol() {
            ProviderProtocol::Anthropic => self.list_anthropic(profile, &base, query).await,
            ProviderProtocol::OpenAiCompatible => self.list_openai(profile, &base, query).await,
        }
    }

    /// Retrieves one model by identifier or alias from the default provider.
    pub async fn get_model(&self, model_id: &str, beta: bool) -> Result<Value, ModelsError> {
        self.get_model_for_provider(model_id, beta, None).await
    }

    /// Retrieves one model by identifier or alias from an optional configured provider.
    pub async fn get_model_for_provider(
        &self,
        model_id: &str,
        beta: bool,
        provider: Option<&str>,
    ) -> Result<Value, ModelsError> {
        if model_id.trim().is_empty() {
            return Err(ModelsError::InvalidRequest(
                "model_id must not be empty".to_owned(),
            ));
        }
        if provider.is_some_and(|id| id.trim().is_empty()) {
            return Err(ModelsError::InvalidRequest(
                "provider must not be empty".to_owned(),
            ));
        }
        let profile = self.resolve_profile(provider)?;
        self.get_for_profile(profile, model_id, beta).await
    }

    async fn get_for_profile(
        &self,
        profile: &ModelProviderProfile,
        model_id: &str,
        beta: bool,
    ) -> Result<Value, ModelsError> {
        if !profile.catalog_list_models() {
            return self.explicit_get(profile, model_id, beta);
        }
        let base = self.validated_catalog_base_url(profile)?;
        match profile.catalog_protocol() {
            ProviderProtocol::Anthropic => self.get_anthropic(profile, &base, model_id, beta).await,
            ProviderProtocol::OpenAiCompatible => {
                let catalog = self
                    .load_openai_catalog(profile, &base, "model not found", CatalogRoute::Get)
                    .await?;
                find_model(&catalog, model_id, beta)
                    .ok_or_else(|| ModelsError::NotFound("model not found".to_owned()))
            }
        }
    }

    /// Sends a validated legacy Text Completions request to the default Anthropic provider.
    pub async fn complete(&self, payload: &Value) -> Result<Value, ModelsError> {
        let profile = self.resolve_profile(None)?;
        if profile.protocol != ProviderProtocol::Anthropic {
            return Err(not_configured());
        }
        let base = self.validated_base_url(profile)?;
        if profile.api_key.is_none() && self.config.require_anthropic_key() {
            return Err(not_configured());
        }
        let http = self.http.as_ref().ok_or_else(not_configured)?;
        let url = complete_url(&messages_base_url(&base))?;
        let mut request = http
            .post(url)
            .header("anthropic-version", ANTHROPIC_VERSION)
            .json(payload);
        if let Some(key) = &profile.api_key {
            request = request.header(X_API_KEY, header_value(key)?);
        }
        let response = request.send().await.map_err(|_| unavailable())?;
        let status = response.status();
        if !status.is_success() {
            return Err(map_complete_status(status));
        }
        let bytes = read_limited_body(response).await?;
        let value = serde_json::from_slice::<Value>(&bytes).map_err(|_| invalid_response())?;
        validate_complete_response(&value)?;
        Ok(value)
    }

    async fn list_anthropic(
        &self,
        profile: &ModelProviderProfile,
        base: &str,
        query: &ModelListQuery,
    ) -> Result<Value, ModelsError> {
        if self.catalog_unsupported(&profile.id) {
            return self.unsupported_catalog_list(
                profile,
                query,
                "model provider does not support listing models",
            );
        }
        let headers = anthropic_headers(
            profile.catalog_api_key(),
            self.config.require_anthropic_key(),
        )?;
        let mut url = anthropic_endpoint_url(&messages_base_url(base), None)?;
        {
            let mut pairs = url.query_pairs_mut();
            if let Some(before_id) = query.before_id.as_deref() {
                pairs.append_pair("before_id", before_id);
            }
            if let Some(after_id) = query.after_id.as_deref() {
                pairs.append_pair("after_id", after_id);
            }
            pairs.append_pair("limit", &query.limit.to_string());
            if query.beta {
                pairs.append_pair("beta", "true");
            }
        }
        let response = self.send_detailed(url, headers).await?;
        let status = response.status;
        if unsupported_listing_status(status.as_u16()) {
            self.mark_catalog_unsupported(&profile.id);
            return self.unsupported_catalog_list(
                profile,
                query,
                "model provider does not support listing models",
            );
        }
        if !status.is_success() {
            return Err(map_status(status, response.retry_after));
        }
        self.clear_catalog_unsupported(&profile.id);
        let value = response.body.ok_or_else(invalid_response)?;
        validate_list_response(&value)?;
        Ok(value)
    }

    async fn list_openai(
        &self,
        profile: &ModelProviderProfile,
        base: &str,
        query: &ModelListQuery,
    ) -> Result<Value, ModelsError> {
        let catalog = self
            .load_openai_catalog(
                profile,
                base,
                "model provider does not support listing models",
                CatalogRoute::List,
            )
            .await?;
        list_page(&catalog, query)
    }

    async fn get_anthropic(
        &self,
        profile: &ModelProviderProfile,
        base: &str,
        model_id: &str,
        beta: bool,
    ) -> Result<Value, ModelsError> {
        if self.catalog_unsupported(&profile.id) {
            return self.unsupported_catalog_get(profile, model_id, beta);
        }
        let headers = anthropic_headers(
            profile.catalog_api_key(),
            self.config.require_anthropic_key(),
        )?;
        let mut url = anthropic_endpoint_url(&messages_base_url(base), Some(model_id))?;
        if beta {
            url.query_pairs_mut().append_pair("beta", "true");
        }
        let response = self.send_detailed(url, headers).await?;
        let status = response.status;
        if unsupported_listing_status(status.as_u16()) {
            // A missing model on the single-resource route is not evidence that the
            // provider's catalog listing endpoint is unsupported; never mark here.
            return self.unsupported_catalog_get(profile, model_id, beta);
        }
        if !status.is_success() {
            return Err(map_status(status, response.retry_after));
        }
        self.clear_catalog_unsupported(&profile.id);
        let value = response.body.ok_or_else(invalid_response)?;
        validate_model_response(&value)?;
        Ok(value)
    }

    pub(super) async fn send_detailed(
        &self,
        url: Url,
        headers: HeaderMap,
    ) -> Result<UpstreamResponse, ModelsError> {
        get_upstream(self.http.as_ref(), self.request_timeout, url, headers).await
    }

    pub(super) async fn send_detailed_with_timeout(
        &self,
        url: Url,
        headers: HeaderMap,
        timeout: Duration,
    ) -> Result<UpstreamResponse, ModelsError> {
        get_upstream(
            self.http.as_ref(),
            self.request_timeout.min(timeout),
            url,
            headers,
        )
        .await
    }

    fn resolve_profile(
        &self,
        requested: Option<&str>,
    ) -> Result<&ModelProviderProfile, ModelsError> {
        if let Some(provider) = requested {
            if provider.trim().is_empty() {
                return Err(ModelsError::InvalidRequest(
                    "provider must not be empty".to_owned(),
                ));
            }
            return self
                .config
                .profile(provider)
                .ok_or_else(|| ModelsError::NotFound("model provider not found".to_owned()));
        }
        self.config.default_profile().ok_or_else(not_configured)
    }

    fn validated_base_url(&self, profile: &ModelProviderProfile) -> Result<String, ModelsError> {
        validate_provider_base_url(&profile.base_url).map_err(|_| not_configured())
    }

    fn validated_catalog_base_url(
        &self,
        profile: &ModelProviderProfile,
    ) -> Result<String, ModelsError> {
        if profile.catalog_protocol() == ProviderProtocol::Anthropic
            && profile.catalog_path().is_some()
        {
            return Err(not_configured());
        }
        validate_provider_base_url(profile.catalog_base_url()).map_err(|_| not_configured())
    }
}
