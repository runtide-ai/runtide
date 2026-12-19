// SPDX-License-Identifier: Apache-2.0

//! Thin client for the configured Anthropic-compatible Models API.

use std::fmt;

use secrecy::{ExposeSecret, SecretString};
use serde_json::Value;
use thiserror::Error;
use url::Url;

use crate::transport::build_http_client;
use crate::{
    DEFAULT_ANTHROPIC_BASE_URL, DEFAULT_PROVIDER, ProviderConfig, messages_base_url,
    validate_anthropic_base_url,
};

const ANTHROPIC_VERSION: &str = "2023-06-01";

/// Default number of models requested per page.
pub const DEFAULT_MODEL_LIST_LIMIT: u32 = 20;
/// Maximum number of models requested per page.
pub const MAX_MODEL_LIST_LIMIT: u32 = 1_000;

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
}

impl Default for ModelListQuery {
    fn default() -> Self {
        Self {
            before_id: None,
            after_id: None,
            limit: DEFAULT_MODEL_LIST_LIMIT,
            beta: false,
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
    /// The provider rate limited the request.
    #[error("{0}")]
    RateLimit(String),
    /// The provider returned an unexpected server failure.
    #[error("{0}")]
    Api(String),
    /// The provider could not be reached or is not configured.
    #[error("{0}")]
    Unavailable(String),
    /// The provider is overloaded.
    #[error("{0}")]
    Overloaded(String),
}

/// Client for the configured Anthropic-compatible Models API.
#[derive(Clone)]
pub struct ModelsClient {
    config: ProviderConfig,
    http: Option<reqwest::Client>,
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
        let http = build_http_client().ok();
        Self { config, http }
    }

    /// Lists models from the configured provider.
    pub async fn list_models(&self, query: &ModelListQuery) -> Result<Value, ModelsError> {
        query.validate()?;
        let (base_url, api_key) = self.provider_endpoint()?;
        let mut url = endpoint_url(&base_url, None)?;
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
        let value = self
            .get_json(url, api_key)
            .await
            .map_err(|error| match error {
                ModelsError::NotFound(_) => ModelsError::NotFound(
                    "model provider does not support listing models".to_owned(),
                ),
                other => other,
            })?;
        validate_list_response(&value)?;
        Ok(value)
    }

    /// Retrieves one model by identifier or alias from the configured provider.
    pub async fn get_model(&self, model_id: &str, beta: bool) -> Result<Value, ModelsError> {
        if model_id.trim().is_empty() {
            return Err(ModelsError::InvalidRequest(
                "model_id must not be empty".to_owned(),
            ));
        }
        let (base_url, api_key) = self.provider_endpoint()?;
        let mut url = endpoint_url(&base_url, Some(model_id))?;
        if beta {
            url.query_pairs_mut().append_pair("beta", "true");
        }
        let value = self.get_json(url, api_key).await?;
        validate_model_response(&value)?;
        Ok(value)
    }

    /// Sends a validated legacy Text Completions request to the configured provider.
    pub async fn complete(&self, payload: &Value) -> Result<Value, ModelsError> {
        let (base_url, api_key) = self.provider_endpoint()?;
        let url = complete_url(&base_url)?;
        let http = self
            .http
            .as_ref()
            .ok_or_else(|| ModelsError::Api("model provider is not configured".to_owned()))?;
        let api_key_header = reqwest::header::HeaderValue::from_str(api_key.expose_secret())
            .map_err(|_| ModelsError::Api("model provider is not configured".to_owned()))?;
        let response = http
            .post(url)
            .header("x-api-key", api_key_header)
            .header("anthropic-version", ANTHROPIC_VERSION)
            .json(payload)
            .send()
            .await
            .map_err(|_| ModelsError::Unavailable("model provider is unavailable".to_owned()))?;
        let status = response.status();
        if !status.is_success() {
            return Err(map_status(status));
        }
        let value = response.json::<Value>().await.map_err(|_| {
            ModelsError::Api("model provider returned an invalid response".to_owned())
        })?;
        validate_complete_response(&value)?;
        Ok(value)
    }

    fn provider_endpoint(&self) -> Result<(String, &SecretString), ModelsError> {
        if self.config.default_provider != DEFAULT_PROVIDER {
            return Err(ModelsError::Api(
                "model provider is not configured".to_owned(),
            ));
        }
        let api_key = self
            .config
            .anthropic_api_key
            .as_ref()
            .ok_or_else(|| ModelsError::Api("model provider is not configured".to_owned()))?;
        let raw_base_url = self
            .config
            .anthropic_base_url
            .as_deref()
            .unwrap_or(DEFAULT_ANTHROPIC_BASE_URL);
        let validated = validate_anthropic_base_url(raw_base_url)
            .map_err(|_| ModelsError::Api("model provider is not configured".to_owned()))?;
        Ok((messages_base_url(&validated), api_key))
    }

    async fn get_json(&self, url: Url, api_key: &SecretString) -> Result<Value, ModelsError> {
        let http = self
            .http
            .as_ref()
            .ok_or_else(|| ModelsError::Api("model provider is not configured".to_owned()))?;
        let api_key_header = reqwest::header::HeaderValue::from_str(api_key.expose_secret())
            .map_err(|_| ModelsError::Api("model provider is not configured".to_owned()))?;
        let response = http
            .get(url)
            .header("x-api-key", api_key_header)
            .header("anthropic-version", ANTHROPIC_VERSION)
            .send()
            .await
            .map_err(|_| ModelsError::Unavailable("model provider is unavailable".to_owned()))?;
        let status = response.status();
        if !status.is_success() {
            return Err(map_status(status));
        }
        response
            .json::<Value>()
            .await
            .map_err(|_| ModelsError::Api("model provider returned an invalid response".to_owned()))
    }
}

fn endpoint_url(base_url: &str, model_id: Option<&str>) -> Result<Url, ModelsError> {
    let mut url = Url::parse(base_url)
        .map_err(|_| ModelsError::Api("model provider is not configured".to_owned()))?;
    {
        let mut segments = url
            .path_segments_mut()
            .map_err(|_| ModelsError::Api("model provider is not configured".to_owned()))?;
        segments.push("models");
        if let Some(model_id) = model_id {
            segments.push(model_id);
        }
    }
    Ok(url)
}

fn complete_url(base_url: &str) -> Result<Url, ModelsError> {
    let mut url = Url::parse(base_url)
        .map_err(|_| ModelsError::Api("model provider is not configured".to_owned()))?;
    {
        let mut segments = url
            .path_segments_mut()
            .map_err(|_| ModelsError::Api("model provider is not configured".to_owned()))?;
        segments.push("complete");
    }
    Ok(url)
}

fn validate_complete_response(value: &Value) -> Result<(), ModelsError> {
    let object = value.as_object().ok_or_else(invalid_response)?;
    if !object.get("completion").is_some_and(Value::is_string)
        || !object.get("id").is_some_and(Value::is_string)
        || !object.get("model").is_some_and(Value::is_string)
        || !object
            .get("stop_reason")
            .is_some_and(|value| value.is_null() || value.is_string())
        || object.get("type").and_then(Value::as_str) != Some("completion")
    {
        return Err(invalid_response());
    }
    Ok(())
}

fn map_status(status: reqwest::StatusCode) -> ModelsError {
    match status.as_u16() {
        400 | 422 => ModelsError::InvalidRequest("model provider rejected the request".to_owned()),
        401 => ModelsError::Authentication("model provider authentication failed".to_owned()),
        403 => ModelsError::Permission("model provider denied access".to_owned()),
        404 => ModelsError::NotFound("model not found".to_owned()),
        429 => ModelsError::RateLimit("model provider rate limit exceeded".to_owned()),
        529 => ModelsError::Overloaded("model provider is overloaded".to_owned()),
        500..=599 => ModelsError::Api("model provider returned an error".to_owned()),
        _ => ModelsError::Api("model provider returned an unexpected response".to_owned()),
    }
}

fn invalid_response() -> ModelsError {
    ModelsError::Api("model provider returned an invalid response".to_owned())
}

fn validate_list_response(value: &Value) -> Result<(), ModelsError> {
    let object = value.as_object().ok_or_else(invalid_response)?;
    if !object.get("data").is_some_and(Value::is_array)
        || !object
            .get("first_id")
            .is_some_and(|value| value.is_null() || value.is_string())
        || !object
            .get("last_id")
            .is_some_and(|value| value.is_null() || value.is_string())
        || !object.get("has_more").is_some_and(Value::is_boolean)
    {
        return Err(invalid_response());
    }
    Ok(())
}

fn validate_model_response(value: &Value) -> Result<(), ModelsError> {
    let object = value.as_object().ok_or_else(invalid_response)?;
    if !object.get("id").is_some_and(Value::is_string) {
        return Err(invalid_response());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::sync::{Arc, Mutex};

    use axum::Router;
    use axum::extract::State;
    use axum::http::{HeaderMap, StatusCode, Uri};
    use axum::response::{IntoResponse, Response};
    use serde_json::json;
    use tokio::net::TcpListener;
    use tokio::task::JoinHandle;

    use super::*;

    #[derive(Debug, Clone)]
    struct Recorded {
        path: String,
        query: Option<String>,
        x_api_key: Option<String>,
        anthropic_version: Option<String>,
    }

    #[derive(Clone)]
    struct MockState {
        status: StatusCode,
        body: Value,
        recorded: Arc<Mutex<Vec<Recorded>>>,
    }

    async fn mock_handler(
        State(state): State<MockState>,
        uri: Uri,
        headers: HeaderMap,
    ) -> Response {
        state.recorded.lock().expect("lock").push(Recorded {
            path: uri.path().to_owned(),
            query: uri.query().map(str::to_owned),
            x_api_key: headers
                .get("x-api-key")
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned),
            anthropic_version: headers
                .get("anthropic-version")
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned),
        });
        (state.status, axum::Json(state.body.clone())).into_response()
    }

    async fn start_mock(
        status: StatusCode,
        body: Value,
    ) -> (SocketAddr, Arc<Mutex<Vec<Recorded>>>, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let state = MockState {
            status,
            body,
            recorded: recorded.clone(),
        };
        let app = Router::new().fallback(mock_handler).with_state(state);
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (addr, recorded, server)
    }

    fn client(addr: SocketAddr) -> ModelsClient {
        ModelsClient::new(ProviderConfig::new(
            None,
            Some("provider-secret-key".to_owned()),
            Some(format!("http://{addr}")),
        ))
    }

    fn list_fixture() -> Value {
        json!({
            "data": [{
                "id": "claude-opus-4-6",
                "type": "model",
                "display_name": "Claude Opus 4.6",
                "created_at": "2026-02-04T00:00:00Z",
                "max_input_tokens": 200000,
                "max_tokens": 64000,
                "capabilities": null,
                "allowed_fallback_models": null
            }],
            "first_id": "claude-opus-4-6",
            "last_id": "claude-opus-4-6",
            "has_more": false
        })
    }

    fn model_fixture() -> Value {
        json!({
            "id": "claude-sonnet-4-6",
            "type": "model",
            "display_name": "Claude Sonnet 4.6",
            "created_at": "2026-02-04T00:00:00Z",
            "max_input_tokens": 200000,
            "max_tokens": 64000,
            "capabilities": null
        })
    }

    #[tokio::test]
    async fn list_forwards_pagination_beta_and_auth_headers() {
        let body = list_fixture();
        let (addr, recorded, server) = start_mock(StatusCode::OK, body.clone()).await;
        let response = client(addr)
            .list_models(&ModelListQuery {
                before_id: None,
                after_id: Some("claude-sonnet-4-6".to_owned()),
                limit: 50,
                beta: true,
            })
            .await
            .expect("list");
        assert_eq!(response, body);
        let requests = recorded.lock().expect("lock");
        assert_eq!(requests.len(), 1);
        let request = &requests[0];
        assert_eq!(request.path, "/v1/models");
        let query = request.query.as_deref().unwrap_or("");
        assert!(query.contains("after_id=claude-sonnet-4-6"), "{query}");
        assert!(query.contains("limit=50"), "{query}");
        assert!(query.contains("beta=true"), "{query}");
        assert!(!query.contains("before_id"), "{query}");
        assert_eq!(request.x_api_key.as_deref(), Some("provider-secret-key"));
        assert_eq!(request.anthropic_version.as_deref(), Some("2023-06-01"));
        server.abort();
    }

    #[tokio::test]
    async fn list_defaults_limit_and_forwards_before_cursor() {
        let (addr, recorded, server) = start_mock(StatusCode::OK, list_fixture()).await;
        client(addr)
            .list_models(&ModelListQuery {
                before_id: Some("claude-opus-4-6".to_owned()),
                after_id: None,
                limit: DEFAULT_MODEL_LIST_LIMIT,
                beta: false,
            })
            .await
            .expect("list");
        let requests = recorded.lock().expect("lock");
        let request = &requests[0];
        let query = request.query.as_deref().unwrap_or("");
        assert!(query.contains("before_id=claude-opus-4-6"), "{query}");
        assert!(query.contains("limit=20"), "{query}");
        assert!(!query.contains("beta="), "{query}");
        server.abort();
    }

    #[tokio::test]
    async fn get_encodes_model_id_and_forwards_beta() {
        let body = model_fixture();
        let (addr, recorded, server) = start_mock(StatusCode::OK, body.clone()).await;
        let response = client(addr)
            .get_model("claude/sonnet 4", true)
            .await
            .expect("get");
        assert_eq!(response, body);
        let requests = recorded.lock().expect("lock");
        let request = &requests[0];
        assert_eq!(request.path, "/v1/models/claude%2Fsonnet%204");
        assert_eq!(request.query.as_deref(), Some("beta=true"));
        assert_eq!(request.x_api_key.as_deref(), Some("provider-secret-key"));
        assert_eq!(request.anthropic_version.as_deref(), Some("2023-06-01"));
        server.abort();
    }

    #[tokio::test]
    async fn maps_upstream_statuses_to_provider_errors() {
        for (status, expected) in [
            (
                StatusCode::BAD_REQUEST,
                ModelsError::InvalidRequest("model provider rejected the request".to_owned()),
            ),
            (
                StatusCode::UNAUTHORIZED,
                ModelsError::Authentication("model provider authentication failed".to_owned()),
            ),
            (
                StatusCode::FORBIDDEN,
                ModelsError::Permission("model provider denied access".to_owned()),
            ),
            (
                StatusCode::NOT_FOUND,
                ModelsError::NotFound("model provider does not support listing models".to_owned()),
            ),
            (
                StatusCode::TOO_MANY_REQUESTS,
                ModelsError::RateLimit("model provider rate limit exceeded".to_owned()),
            ),
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                ModelsError::Api("model provider returned an error".to_owned()),
            ),
            (
                StatusCode::from_u16(529).expect("529"),
                ModelsError::Overloaded("model provider is overloaded".to_owned()),
            ),
        ] {
            let (addr, _recorded, server) =
                start_mock(status, json!({"error": "secret detail"})).await;
            let error = client(addr)
                .list_models(&ModelListQuery::default())
                .await
                .expect_err("upstream failure");
            assert_eq!(error, expected);
            let message = error.to_string();
            assert!(!message.contains("provider-secret-key"), "{message}");
            assert!(!message.contains("127.0.0.1"), "{message}");
            server.abort();
        }
    }

    #[tokio::test]
    async fn rejects_invalid_query_before_contacting_upstream() {
        let (addr, recorded, server) = start_mock(StatusCode::OK, list_fixture()).await;
        let client = client(addr);
        for query in [
            ModelListQuery {
                limit: 0,
                ..ModelListQuery::default()
            },
            ModelListQuery {
                limit: MAX_MODEL_LIST_LIMIT + 1,
                ..ModelListQuery::default()
            },
            ModelListQuery {
                before_id: Some("a".to_owned()),
                after_id: Some("b".to_owned()),
                ..ModelListQuery::default()
            },
        ] {
            let error = client.list_models(&query).await.expect_err("invalid query");
            assert!(matches!(error, ModelsError::InvalidRequest(_)), "{error:?}");
        }
        assert!(recorded.lock().expect("lock").is_empty());
        server.abort();
    }

    #[tokio::test]
    async fn maps_network_failure_without_leaking_configuration() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        drop(listener);
        let error = client(addr)
            .list_models(&ModelListQuery::default())
            .await
            .expect_err("network failure");
        assert_eq!(
            error,
            ModelsError::Unavailable("model provider is unavailable".to_owned())
        );
        assert!(!error.to_string().contains("provider-secret-key"));
        assert!(!error.to_string().contains("127.0.0.1"));
    }

    #[tokio::test]
    async fn missing_credentials_and_invalid_base_url_fail_without_contacting_upstream() {
        let router = crate::ProviderRouter::new(ProviderConfig::new(
            None,
            None,
            Some("https://provider.example.test".to_owned()),
        ));
        let error = router
            .models_client()
            .list_models(&ModelListQuery::default())
            .await
            .expect_err("missing key");
        assert_eq!(
            error,
            ModelsError::Api("model provider is not configured".to_owned())
        );
        let invalid = ModelsClient::new(ProviderConfig::new(
            None,
            Some("provider-secret-key".to_owned()),
            Some("http://provider.example.test".to_owned()),
        ));
        let error = invalid
            .list_models(&ModelListQuery::default())
            .await
            .expect_err("invalid base url");
        assert_eq!(
            error,
            ModelsError::Api("model provider is not configured".to_owned())
        );
        assert!(!error.to_string().contains("provider-secret-key"));
        assert!(!error.to_string().contains("provider.example.test"));
    }

    #[tokio::test]
    async fn rejects_invalid_upstream_response_shape() {
        let (addr, _recorded, server) = start_mock(
            StatusCode::OK,
            json!({"data": [], "first_id": null, "has_more": false}),
        )
        .await;
        let error = client(addr)
            .list_models(&ModelListQuery::default())
            .await
            .expect_err("missing last_id");
        assert_eq!(
            error,
            ModelsError::Api("model provider returned an invalid response".to_owned())
        );
        server.abort();
    }

    #[test]
    fn debug_redacts_credentials_and_urls() {
        let client = ModelsClient::new(ProviderConfig::new(
            None,
            Some("provider-secret-key".to_owned()),
            Some("https://provider.example.test".to_owned()),
        ));
        let debug = format!("{client:?}");
        assert!(!debug.contains("provider-secret-key"), "{debug}");
        assert!(!debug.contains("provider.example.test"), "{debug}");
    }
}
