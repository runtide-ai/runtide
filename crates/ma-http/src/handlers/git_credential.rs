// SPDX-License-Identifier: Apache-2.0

//! Worker-only Git credential resolution endpoint.

use axum::Json;
use axum::extract::{Extension, Path, State};
use axum::http::header::{CACHE_CONTROL, PRAGMA};
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use ma_api::ApiError;
use ma_domain::{AuthContext, Binding};
use serde_json::json;

use crate::error::{ApiFailure, ApiResult};
use crate::state::AppState;

/// `POST /v1/runtide/session-resources/{resource_id}/git-credential`
pub(crate) async fn get(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(resource_id): Path<String>,
) -> ApiResult<Response> {
    let Binding::Session { session_id, .. } = &context.binding else {
        return Err(ApiFailure(ApiError::NotFound(
            "session resource not found".to_owned(),
        )));
    };
    let token = state
        .store
        .get_active_github_resource_token(
            context.workspace_id.as_str(),
            session_id,
            &resource_id,
            state.kms.as_ref(),
        )
        .await?
        .ok_or_else(|| ApiFailure(ApiError::NotFound("session resource not found".to_owned())))?;
    let mut response = (
        StatusCode::OK,
        Json(json!({
            "username": "x-access-token",
            "password": token,
        })),
    )
        .into_response();
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
        .headers_mut()
        .insert(PRAGMA, HeaderValue::from_static("no-cache"));
    Ok(response)
}
