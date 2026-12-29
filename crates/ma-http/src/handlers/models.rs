// SPDX-License-Identifier: Apache-2.0

//! Models endpoints over the configured provider profiles (ADR 0057).

use axum::Json;
use axum::extract::{Extension, Path, State};
use axum::http::HeaderValue;
use axum::http::header::RETRY_AFTER;
use axum::response::{IntoResponse, Response};
use ma_api::ApiError;
use ma_domain::AuthContext;
use ma_provider::{DEFAULT_MODEL_LIST_LIMIT, MAX_MODEL_LIST_LIMIT, ModelListQuery, ModelsError};

use crate::error::ApiFailure;
use crate::extract::ApiRawQuery;
use crate::handlers::require_read;
use crate::state::AppState;

impl From<ModelsError> for ApiFailure {
    fn from(error: ModelsError) -> Self {
        let api_error = match error {
            ModelsError::InvalidRequest(message) => ApiError::InvalidRequest(message),
            ModelsError::Authentication(message) => ApiError::Authentication(message),
            ModelsError::Permission(message) => ApiError::Permission(message),
            ModelsError::NotFound(message) => ApiError::NotFound(message),
            ModelsError::RateLimit(message, _) => ApiError::RateLimit(message),
            ModelsError::Api(message) => ApiError::Api(message),
            ModelsError::Unavailable(message, _) => ApiError::Unavailable(message),
            ModelsError::Overloaded(message, _) => ApiError::Overloaded(message),
        };
        Self(api_error)
    }
}

fn models_failure(error: ModelsError) -> Response {
    let retry_after = error.retry_after().map(|duration| duration.as_secs());
    let failure = ApiFailure::from(error);
    let mut response = failure.into_response();
    if let Some(seconds) = retry_after
        && let Ok(value) = HeaderValue::from_str(&seconds.to_string())
    {
        response.headers_mut().insert(RETRY_AFTER, value);
    }
    response
}

fn invalid_request(message: impl Into<String>) -> ApiFailure {
    ApiFailure(ApiError::InvalidRequest(message.into()))
}

fn set_once<T>(slot: &mut Option<T>, value: T, name: &str) -> Result<(), ApiFailure> {
    if slot.is_some() {
        return Err(invalid_request(format!(
            "duplicate query parameter {name:?}"
        )));
    }
    *slot = Some(value);
    Ok(())
}

fn parse_beta_value(value: &str) -> Result<bool, ApiFailure> {
    match value {
        "true" => Ok(true),
        _ => Err(invalid_request("beta must be true")),
    }
}

fn parse_provider_value(value: &str) -> Result<String, ApiFailure> {
    if value.trim().is_empty() {
        return Err(invalid_request("provider must not be empty"));
    }
    Ok(value.to_owned())
}

fn parse_list_query(pairs: &[(String, String)]) -> Result<ModelListQuery, ApiFailure> {
    let mut before_id = None;
    let mut after_id = None;
    let mut limit = None;
    let mut beta = None;
    let mut provider = None;
    for (key, value) in pairs {
        match key.as_str() {
            "before_id" => set_once(&mut before_id, value.clone(), key)?,
            "after_id" => set_once(&mut after_id, value.clone(), key)?,
            "limit" => {
                if limit.is_some() {
                    return Err(invalid_request("duplicate query parameter \"limit\""));
                }
                let parsed = value.parse::<u32>().map_err(|_| {
                    invalid_request(format!(
                        "limit must be an integer between 1 and {MAX_MODEL_LIST_LIMIT}"
                    ))
                })?;
                if parsed == 0 || parsed > MAX_MODEL_LIST_LIMIT {
                    return Err(invalid_request(format!(
                        "limit must be between 1 and {MAX_MODEL_LIST_LIMIT}"
                    )));
                }
                limit = Some(parsed);
            }
            "beta" => {
                if beta.is_some() {
                    return Err(invalid_request("duplicate query parameter \"beta\""));
                }
                beta = Some(parse_beta_value(value)?);
            }
            "provider" => {
                let parsed = parse_provider_value(value)?;
                set_once(&mut provider, parsed, key)?;
            }
            other => {
                return Err(invalid_request(format!(
                    "unknown query parameter {other:?}"
                )));
            }
        }
    }
    let query = ModelListQuery {
        before_id,
        after_id,
        limit: limit.unwrap_or(DEFAULT_MODEL_LIST_LIMIT),
        beta: beta.unwrap_or(false),
        provider,
    };
    query.validate().map_err(ApiFailure::from)?;
    Ok(query)
}

fn parse_get_query(pairs: &[(String, String)]) -> Result<(bool, Option<String>), ApiFailure> {
    let mut beta = None;
    let mut provider = None;
    for (key, value) in pairs {
        match key.as_str() {
            "beta" => {
                if beta.is_some() {
                    return Err(invalid_request("duplicate query parameter \"beta\""));
                }
                beta = Some(parse_beta_value(value)?);
            }
            "provider" => {
                let parsed = parse_provider_value(value)?;
                set_once(&mut provider, parsed, key)?;
            }
            other => {
                return Err(invalid_request(format!(
                    "unknown query parameter {other:?}"
                )));
            }
        }
    }
    Ok((beta.unwrap_or(false), provider))
}

/// `GET /v1/models` (including `?beta=true` and the `provider` extension).
pub(crate) async fn list(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    ApiRawQuery(pairs): ApiRawQuery,
) -> Response {
    if let Err(failure) = require_read(&context) {
        return failure.into_response();
    }
    let query = match parse_list_query(&pairs) {
        Ok(query) => query,
        Err(failure) => return failure.into_response(),
    };
    match state.models.list_models(&query).await {
        Ok(body) => Json(body).into_response(),
        Err(error) => models_failure(error),
    }
}

/// `GET /v1/models/{model_id}` (including `?beta=true` and the `provider` extension).
pub(crate) async fn get(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(model_id): Path<String>,
    ApiRawQuery(pairs): ApiRawQuery,
) -> Response {
    if let Err(failure) = require_read(&context) {
        return failure.into_response();
    }
    if model_id.trim().is_empty() {
        return invalid_request("model_id must not be empty").into_response();
    }
    let (beta, provider) = match parse_get_query(&pairs) {
        Ok(parameters) => parameters,
        Err(failure) => return failure.into_response(),
    };
    match state
        .models
        .get_model_for_provider(&model_id, beta, provider.as_deref())
        .await
    {
        Ok(body) => Json(body).into_response(),
        Err(error) => models_failure(error),
    }
}

#[cfg(test)]
#[path = "models/tests.rs"]
mod tests;
