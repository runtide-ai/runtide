// SPDX-License-Identifier: Apache-2.0

//! Extractors that convert rejections into the Anthropic error envelope.

use axum::Json;
use axum::extract::rejection::QueryRejection;
use axum::extract::{FromRequest, FromRequestParts, Query, Request};
use axum::http::request::Parts;
use serde::de::DeserializeOwned;

use crate::error::ApiFailure;
use ma_api::ApiError;

/// JSON body extractor mapping parse errors to `400 invalid_request_error`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ApiJson<T>(pub T);

impl<S, T> FromRequest<S> for ApiJson<T>
where
    S: Send + Sync,
    T: DeserializeOwned,
{
    type Rejection = ApiFailure;

    async fn from_request(request: Request, state: &S) -> Result<Self, Self::Rejection> {
        match Json::<T>::from_request(request, state).await {
            Ok(Json(value)) => Ok(Self(value)),
            Err(rejection) => Err(ApiFailure(ApiError::InvalidRequest(rejection.body_text()))),
        }
    }
}

/// Query-string extractor mapping parse errors to `400 invalid_request_error`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ApiQuery<T>(pub T);

impl<S, T> FromRequestParts<S> for ApiQuery<T>
where
    S: Send + Sync,
    T: DeserializeOwned,
{
    type Rejection = ApiFailure;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        match Query::<T>::from_request_parts(parts, state).await {
            Ok(Query(value)) => Ok(Self(value)),
            Err(rejection) => Err(query_failure(rejection)),
        }
    }
}

fn query_failure(rejection: QueryRejection) -> ApiFailure {
    ApiFailure(ApiError::InvalidRequest(rejection.body_text()))
}

/// Raw query-string pairs, preserving repeated array parameters like `types[]`.
#[derive(Debug, Clone)]
pub(crate) struct ApiRawQuery(pub Vec<(String, String)>);

impl<S> FromRequestParts<S> for ApiRawQuery
where
    S: Send + Sync,
{
    type Rejection = ApiFailure;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let pairs = parts
            .uri
            .query()
            .map(|query| {
                url::form_urlencoded::parse(query.as_bytes())
                    .into_owned()
                    .collect()
            })
            .unwrap_or_default();
        Ok(Self(pairs))
    }
}
