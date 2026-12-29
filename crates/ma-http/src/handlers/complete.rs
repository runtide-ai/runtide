// SPDX-License-Identifier: Apache-2.0

//! Legacy Text Completions endpoint proxied to the configured provider.

use axum::Json;
use axum::extract::{Extension, State};
use ma_api::ApiError;
use ma_api::resources::{CompleteRequest, CompleteResponse};
use ma_domain::AuthContext;
use ma_harness::budget::estimate_text_tokens;
use ma_provider::DEFAULT_PROVIDER;
use ma_store::usage::TokenUsage;
use serde_json::Value;

use crate::error::{ApiFailure, ApiResult};
use crate::extract::ApiJson;
use crate::handlers::require_write;
use crate::state::AppState;

/// Sentinel ledger session id for requests without a Managed Agents session.
const COMPLETE_SESSION_ID: &str = "sys:v1/complete";
/// Prefix for the workspace-scoped ledger attempt id of one completion.
const COMPLETE_ATTEMPT_PREFIX: &str = "compl_";

enum ResponseUsage {
    Reported(TokenUsage),
    Estimated {
        status: &'static str,
        keys: Vec<String>,
    },
}

/// `POST /v1/complete`
pub(crate) async fn complete(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    ApiJson(request): ApiJson<CompleteRequest>,
) -> ApiResult<Json<CompleteResponse>> {
    require_write(&context)?;
    request.validate()?;
    if state
        .store
        .token_budget_reached(context.workspace_id.as_str())
        .await?
    {
        return Err(ApiFailure(ApiError::RateLimit(
            "workspace monthly token budget exceeded".to_owned(),
        )));
    }
    let value = state.models.complete(&request.provider_payload()).await?;
    let response_usage = extract_response_usage(&value);
    let response = serde_json::from_value::<CompleteResponse>(value)
        .map_err(|_| invalid_provider_response())?;
    if !response.has_valid_type() {
        return Err(invalid_provider_response());
    }
    let usage = match response_usage {
        ResponseUsage::Reported(usage) => usage,
        ResponseUsage::Estimated { status, keys } => {
            tracing::warn!(
                %status,
                keys = ?keys,
                "complete response usage unavailable; estimating tokens"
            );
            estimated_usage(&request.prompt, &response.completion)
        }
    };
    record_complete_usage(&state, &context, &response, usage).await;
    Ok(Json(response))
}

fn invalid_provider_response() -> ApiFailure {
    ApiFailure(ApiError::Api(
        "model provider returned an invalid response".to_owned(),
    ))
}

async fn record_complete_usage(
    state: &AppState,
    context: &AuthContext,
    response: &CompleteResponse,
    usage: TokenUsage,
) {
    let attempt_id = format!(
        "{COMPLETE_ATTEMPT_PREFIX}{}_{}",
        context.workspace_id.as_str(),
        response.id
    );
    if let Err(error) = state
        .store
        .record_usage(
            context.workspace_id.as_str(),
            COMPLETE_SESSION_ID,
            &attempt_id,
            DEFAULT_PROVIDER,
            &response.model,
            usage,
        )
        .await
    {
        tracing::error!(%error, "failed to record complete usage");
    }
}

fn extract_response_usage(value: &Value) -> ResponseUsage {
    let Some(object) = value.as_object() else {
        return ResponseUsage::Estimated {
            status: "malformed",
            keys: Vec::new(),
        };
    };
    let Some(usage) = object.get("usage") else {
        return ResponseUsage::Estimated {
            status: "missing",
            keys: object.keys().cloned().collect(),
        };
    };
    match parse_reported_usage(usage) {
        Some(parsed) => ResponseUsage::Reported(parsed),
        None => ResponseUsage::Estimated {
            status: "malformed",
            keys: object.keys().cloned().collect(),
        },
    }
}

fn parse_reported_usage(value: &Value) -> Option<TokenUsage> {
    let object = value.as_object()?;
    let mut reported = false;
    for field in [
        "input_tokens",
        "output_tokens",
        "cache_read_input_tokens",
        "cache_creation_input_tokens",
    ] {
        if let Some(count) = object.get(field) {
            reported = true;
            if !valid_token_count(count) {
                return None;
            }
        }
    }
    if let Some(nested) = object
        .get("cache_creation")
        .filter(|value| !value.is_null())
    {
        let nested = nested.as_object()?;
        for field in ["ephemeral_5m_input_tokens", "ephemeral_1h_input_tokens"] {
            if let Some(count) = nested.get(field) {
                reported = true;
                if !valid_token_count(count) {
                    return None;
                }
            }
        }
    }
    reported.then(|| TokenUsage::from_json(value))
}

fn valid_token_count(value: &Value) -> bool {
    value.as_i64().is_some_and(|count| count >= 0)
}

fn estimated_usage(prompt: &str, completion: &str) -> TokenUsage {
    TokenUsage {
        input_tokens: token_count(estimate_text_tokens(prompt)),
        output_tokens: token_count(estimate_text_tokens(completion)),
        cache_read_input_tokens: 0,
        cache_creation_input_tokens: 0,
    }
}

fn token_count(tokens: u64) -> i64 {
    i64::try_from(tokens).unwrap_or(i64::MAX)
}
