// SPDX-License-Identifier: Apache-2.0

//! Workspace-scoped runtime settings extension API.

use axum::Json;
use axum::extract::{Extension, State};
use ma_api::ApiError;
use ma_domain::AuthContext;
use serde_json::{Value, json};

use crate::error::{ApiFailure, ApiResult};
use crate::extract::ApiJson;
use crate::handlers::{actor, require_read, require_write};
use crate::runtime_settings::{RuntimeSettings, RuntimeSettingsOverrides};
use crate::state::AppState;

async fn current_overrides(
    state: &AppState,
    workspace_id: &str,
) -> ApiResult<RuntimeSettingsOverrides> {
    let Some(stored) = state
        .store
        .get_workspace_runtime_settings(workspace_id)
        .await?
    else {
        return Ok(RuntimeSettingsOverrides::default());
    };
    Ok(RuntimeSettingsOverrides::from_stored_json_tolerant(&stored))
}

fn invalid_request(error: impl std::fmt::Display) -> ApiFailure {
    ApiFailure(ApiError::InvalidRequest(error.to_string()))
}

fn response_json(
    defaults: RuntimeSettings,
    effective: RuntimeSettings,
    overrides: RuntimeSettingsOverrides,
) -> Value {
    json!({
        "type": "workspace_runtime_settings",
        "values": effective.to_json(),
        "defaults": defaults.to_json(),
        "overrides": overrides.to_json(),
    })
}

/// `GET /v1/runtide/runtime-settings`
pub(crate) async fn get(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
) -> ApiResult<Json<Value>> {
    require_read(&context)?;
    let overrides = current_overrides(&state, context.workspace_id.as_str()).await?;
    let defaults = state.runtime_settings_defaults;
    let (overrides, effective) = match defaults.apply_overrides(&overrides) {
        Ok(effective) => (overrides, effective),
        Err(error) => {
            tracing::error!(
                %error,
                "stored workspace runtime settings are invalid; falling back to deployment defaults"
            );
            (RuntimeSettingsOverrides::default(), defaults)
        }
    };
    Ok(Json(response_json(defaults, effective, overrides)))
}

/// `PATCH /v1/runtide/runtime-settings`
pub(crate) async fn patch(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    ApiJson(body): ApiJson<Value>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    let current = current_overrides(&state, context.workspace_id.as_str()).await?;
    let defaults = state.runtime_settings_defaults;
    let current_valid = defaults.apply_overrides(&current).is_ok();
    let mut next = current.patched(&body).map_err(invalid_request)?;
    if !current_valid && defaults.apply_overrides(&next).is_err() {
        next = RuntimeSettingsOverrides::default()
            .patched(&body)
            .map_err(invalid_request)?;
    }
    let effective = defaults.apply_overrides(&next).map_err(invalid_request)?;
    if next != current {
        state
            .store
            .set_workspace_runtime_settings(
                context.workspace_id.as_str(),
                &next.to_json(),
                &actor(&context),
            )
            .await?;
    }
    Ok(Json(response_json(defaults, effective, next)))
}
