// SPDX-License-Identifier: Apache-2.0

//! Administrative model-price endpoints.

use axum::Json;
use axum::extract::{Extension, Path, State};
use ma_api::ApiError;
use ma_api::format_timestamp;
use ma_domain::AuthContext;
use ma_store::usage::{ModelPrice, ModelPriceUpsert};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::error::{ApiFailure, ApiResult};
use crate::handlers::{actor, require_admin};
use crate::state::AppState;

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ModelPriceBody {
    #[serde(default)]
    input_micros_per_million: i64,
    #[serde(default)]
    output_micros_per_million: i64,
    #[serde(default)]
    cache_read_micros_per_million: i64,
    #[serde(default)]
    cache_creation_micros_per_million: i64,
}

fn model_price_json(row: &ModelPrice) -> Value {
    json!({
        "type": "model_price",
        "provider_id": row.provider_id,
        "model": row.model,
        "input_micros_per_million": row.input_micros_per_million,
        "output_micros_per_million": row.output_micros_per_million,
        "cache_read_micros_per_million": row.cache_read_micros_per_million,
        "cache_creation_micros_per_million": row.cache_creation_micros_per_million,
        "updated_at": format_timestamp(row.updated_at),
    })
}

/// `GET /v1/runtide/admin/model_prices`
pub(crate) async fn list_model_prices(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
) -> ApiResult<Json<Value>> {
    require_admin(&context)?;
    let rows = state
        .store
        .list_model_prices(context.workspace_id.as_str())
        .await?;
    Ok(Json(json!({
        "data": rows.iter().map(model_price_json).collect::<Vec<_>>(),
    })))
}

/// `GET /v1/runtide/admin/model_prices/{provider_id}/{model}`
pub(crate) async fn get_model_price(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((provider_id, model)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    require_admin(&context)?;
    let row = state
        .store
        .get_model_price(context.workspace_id.as_str(), &provider_id, &model)
        .await?
        .ok_or_else(|| ApiFailure(ApiError::NotFound("model price not found".to_owned())))?;
    Ok(Json(model_price_json(&row)))
}

/// `PUT /v1/runtide/admin/model_prices/{provider_id}/{model}` (item upsert)
pub(crate) async fn upsert_model_price(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((provider_id, model)): Path<(String, String)>,
    body: axum::body::Bytes,
) -> ApiResult<Json<Value>> {
    require_admin(&context)?;
    let request: ModelPriceBody = serde_json::from_slice(&body)
        .map_err(|error| ApiFailure(ApiError::InvalidRequest(error.to_string())))?;
    let row = state
        .store
        .upsert_model_price(
            context.workspace_id.as_str(),
            &ModelPriceUpsert {
                provider_id,
                model,
                input_micros_per_million: request.input_micros_per_million,
                output_micros_per_million: request.output_micros_per_million,
                cache_read_micros_per_million: request.cache_read_micros_per_million,
                cache_creation_micros_per_million: request.cache_creation_micros_per_million,
            },
            &actor(&context),
        )
        .await?;
    Ok(Json(model_price_json(&row)))
}

/// `DELETE /v1/runtide/admin/model_prices/{provider_id}/{model}`
pub(crate) async fn delete_model_price(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((provider_id, model)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    require_admin(&context)?;
    if !state
        .store
        .delete_model_price(
            context.workspace_id.as_str(),
            &provider_id,
            &model,
            &actor(&context),
        )
        .await?
    {
        return Err(ApiFailure(ApiError::NotFound(
            "model price not found".to_owned(),
        )));
    }
    Ok(Json(json!({
        "type": "model_price_deleted",
        "provider_id": provider_id,
        "model": model,
    })))
}
