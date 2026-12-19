// SPDX-License-Identifier: Apache-2.0

//! Legacy Text Completions endpoint proxied to the configured provider.

use axum::Json;
use axum::extract::{Extension, State};
use ma_api::ApiError;
use ma_api::resources::{CompleteRequest, CompleteResponse};
use ma_domain::AuthContext;

use crate::error::{ApiFailure, ApiResult};
use crate::extract::ApiJson;
use crate::handlers::require_write;
use crate::state::AppState;

/// `POST /v1/complete`
pub(crate) async fn complete(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    ApiJson(request): ApiJson<CompleteRequest>,
) -> ApiResult<Json<CompleteResponse>> {
    require_write(&context)?;
    request.validate()?;
    let value = state.models.complete(&request.provider_payload()).await?;
    let response = serde_json::from_value::<CompleteResponse>(value).map_err(|_| {
        ApiFailure(ApiError::Api(
            "model provider returned an invalid response".to_owned(),
        ))
    })?;
    if !response.has_valid_type() {
        return Err(ApiFailure(ApiError::Api(
            "model provider returned an invalid response".to_owned(),
        )));
    }
    Ok(Json(response))
}
