// SPDX-License-Identifier: Apache-2.0

//! Outbound HTTP, URL, validation, and error helpers for Models API calls.

use std::time::Duration;

use futures_util::StreamExt;
use reqwest::header::{ACCEPT, AUTHORIZATION, ETAG, HeaderMap, HeaderName, HeaderValue};
use secrecy::{ExposeSecret, SecretString};
use serde_json::Value;
use url::Url;

use super::ModelsError;
use crate::profile::validate_catalog_path;

pub(crate) const ANTHROPIC_VERSION: &str = "2023-06-01";
pub(crate) const MODEL_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_RESPONSE_BYTES: usize = 2 * 1024 * 1024;
const X_API_KEY: &str = "x-api-key";

/// One bounded upstream Models API response.
#[derive(Debug, Clone)]
pub(crate) struct UpstreamResponse {
    pub(crate) status: reqwest::StatusCode,
    pub(crate) body: Option<Value>,
    pub(crate) etag: Option<String>,
}

pub(crate) fn anthropic_headers(
    api_key: Option<&SecretString>,
    require_key: bool,
) -> Result<HeaderMap, ModelsError> {
    let mut headers = base_headers();
    headers.insert(
        HeaderName::from_static("anthropic-version"),
        HeaderValue::from_static(ANTHROPIC_VERSION),
    );
    match api_key {
        Some(key) => {
            headers.insert(HeaderName::from_static(X_API_KEY), header_value(key)?);
        }
        None if require_key => return Err(not_configured()),
        None => {}
    }
    Ok(headers)
}

pub(crate) fn openai_headers(api_key: Option<&SecretString>) -> Result<HeaderMap, ModelsError> {
    let mut headers = base_headers();
    if let Some(key) = api_key {
        let value = format!("Bearer {}", key.expose_secret());
        let header = HeaderValue::from_str(&value).map_err(|_| not_configured())?;
        headers.insert(AUTHORIZATION, header);
    }
    Ok(headers)
}

fn base_headers() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(ACCEPT, HeaderValue::from_static("application/json"));
    headers
}

pub(crate) fn header_value(key: &SecretString) -> Result<HeaderValue, ModelsError> {
    HeaderValue::from_str(key.expose_secret()).map_err(|_| not_configured())
}

pub(crate) async fn get_upstream(
    http: Option<&reqwest::Client>,
    request_timeout: Duration,
    url: Url,
    headers: HeaderMap,
) -> Result<UpstreamResponse, ModelsError> {
    let http = http.ok_or_else(not_configured)?;
    let response = http
        .get(url)
        .headers(headers)
        .timeout(request_timeout)
        .send()
        .await
        .map_err(|_| unavailable())?;
    let status = response.status();
    let etag = response
        .headers()
        .get(ETAG)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    if !status.is_success() {
        return Ok(UpstreamResponse {
            status,
            body: None,
            etag,
        });
    }
    let bytes = read_limited_body(response).await?;
    let value = serde_json::from_slice::<Value>(&bytes).map_err(|_| invalid_response())?;
    Ok(UpstreamResponse {
        status,
        body: Some(value),
        etag,
    })
}

async fn read_limited_body(response: reqwest::Response) -> Result<Vec<u8>, ModelsError> {
    let mut stream = response.bytes_stream();
    let mut body = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| unavailable())?;
        if body.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
            return Err(ModelsError::Api(
                "model provider returned an oversized response".to_owned(),
            ));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

pub(crate) fn anthropic_endpoint_url(
    base: &str,
    model_id: Option<&str>,
) -> Result<Url, ModelsError> {
    let mut url = Url::parse(base).map_err(|_| not_configured())?;
    {
        let mut segments = url.path_segments_mut().map_err(|_| not_configured())?;
        segments.push("models");
        if let Some(model_id) = model_id {
            segments.push(model_id);
        }
    }
    Ok(url)
}

/// Returns ordered OpenAI-compatible catalog candidate URLs for a base and optional path.
pub(crate) fn openai_catalog_urls(base: &str, path: Option<&str>) -> Result<Vec<Url>, ModelsError> {
    let trimmed = base.trim().trim_end_matches('/');
    if let Some(path) = path {
        validate_catalog_path(path).map_err(|_| not_configured())?;
        let endpoint = format!("{trimmed}{path}");
        return Url::parse(&endpoint)
            .map(|url| vec![url])
            .map_err(|_| not_configured());
    }
    let candidates = if trimmed.ends_with("/v1") {
        vec![format!("{trimmed}/models")]
    } else {
        vec![format!("{trimmed}/v1/models"), format!("{trimmed}/models")]
    };
    candidates
        .into_iter()
        .map(|endpoint| Url::parse(&endpoint).map_err(|_| not_configured()))
        .collect()
}

pub(crate) fn complete_url(base: &str) -> Result<Url, ModelsError> {
    let mut url = Url::parse(base).map_err(|_| not_configured())?;
    {
        let mut segments = url.path_segments_mut().map_err(|_| not_configured())?;
        segments.push("complete");
    }
    Ok(url)
}

pub(crate) fn validate_complete_response(value: &Value) -> Result<(), ModelsError> {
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

pub(crate) fn validate_list_response(value: &Value) -> Result<(), ModelsError> {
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

pub(crate) fn validate_model_response(value: &Value) -> Result<(), ModelsError> {
    let object = value.as_object().ok_or_else(invalid_response)?;
    if !object.get("id").is_some_and(Value::is_string) {
        return Err(invalid_response());
    }
    Ok(())
}

pub(crate) fn map_status(status: reqwest::StatusCode) -> ModelsError {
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

pub(crate) fn unsupported_listing_status(status: u16) -> bool {
    matches!(status, 404 | 405 | 501)
}

pub(crate) fn invalid_response() -> ModelsError {
    ModelsError::Api("model provider returned an invalid response".to_owned())
}

pub(crate) fn invalid_list() -> ModelsError {
    ModelsError::Api("model provider returned an invalid model list".to_owned())
}

pub(crate) fn not_configured() -> ModelsError {
    ModelsError::Api("model provider is not configured".to_owned())
}

pub(crate) fn unavailable() -> ModelsError {
    ModelsError::Unavailable("model provider is unavailable".to_owned())
}
