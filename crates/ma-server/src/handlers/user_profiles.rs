// SPDX-License-Identifier: Apache-2.0

//! User profile create/list/get/update and enrollment URL endpoints.

use std::collections::BTreeMap;

use axum::Json;
use axum::extract::{Extension, Path, State};
use axum::http::HeaderValue;
use axum::http::header::CACHE_CONTROL;
use axum::response::{IntoResponse, Response};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ma_api::ApiError;
use ma_api::format_timestamp;
use ma_api::ids::{IdPrefix, new_id};
use ma_api::resources::{
    CreateUserProfileRequest, EnrollmentUrlResponse, EnrollmentUrlType, UpdateUserProfileRequest,
    UserProfileListOrder, UserProfileListResponse, UserProfileRelationship, UserProfileResponse,
    UserProfileTrustGrant, UserProfileType,
};
use ma_domain::AuthContext;
use ma_store::user_profiles::{
    NewUserProfile, UserProfileListFilters, UserProfileRow, UserProfileUpdate,
};
use sha2::{Digest, Sha256};
use time::OffsetDateTime;

use crate::error::{ApiFailure, ApiResult};
use crate::extract::{ApiJson, ApiRawQuery};
use crate::handlers::{
    actor, decode_composite_cursor, page_limit, require_read, require_write, split_composite_page,
};
use crate::state::AppState;

const ENROLLMENT_URL_TTL_HOURS: i64 = 24;

fn invalid(message: impl Into<String>) -> ApiFailure {
    ApiFailure(ApiError::InvalidRequest(message.into()))
}

fn render_user_profile(row: &UserProfileRow) -> ApiResult<UserProfileResponse> {
    let relationship = UserProfileRelationship::parse(&row.relationship).ok_or_else(|| {
        ApiFailure(ApiError::Api(
            "stored user profile relationship is invalid".to_owned(),
        ))
    })?;
    let metadata = serde_json::from_value::<BTreeMap<String, String>>(row.metadata.clone())
        .map_err(|_| {
            ApiFailure(ApiError::Api(
                "stored user profile metadata is invalid".to_owned(),
            ))
        })?;
    let trust_grants =
        serde_json::from_value::<BTreeMap<String, UserProfileTrustGrant>>(row.trust_grants.clone())
            .unwrap_or_default();
    Ok(UserProfileResponse {
        id: row.id.clone(),
        kind: UserProfileType::UserProfile,
        external_id: row.external_id.clone(),
        name: row.name.clone(),
        relationship,
        trust_grants,
        created_at: format_timestamp(row.created_at),
        metadata,
        updated_at: format_timestamp(row.updated_at),
    })
}

/// `POST /v1/user_profiles`
pub(crate) async fn create(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    ApiJson(request): ApiJson<CreateUserProfileRequest>,
) -> ApiResult<Json<UserProfileResponse>> {
    require_write(&context)?;
    let validated = request.validate()?;
    let metadata = serde_json::to_value(&validated.metadata).map_err(|_| {
        ApiFailure(ApiError::Api(
            "failed to encode user profile metadata".to_owned(),
        ))
    })?;
    let input = NewUserProfile {
        external_id: validated.external_id,
        name: validated.name,
        relationship: validated.relationship.as_str().to_owned(),
        metadata,
    };
    let row = state
        .store
        .create_user_profile(
            &new_id(IdPrefix::UserProfile),
            context.workspace_id.as_str(),
            &input,
            &actor(&context),
        )
        .await?;
    Ok(Json(render_user_profile(&row)?))
}

/// `GET /v1/user_profiles`
pub(crate) async fn list(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    ApiRawQuery(query): ApiRawQuery,
) -> ApiResult<Json<UserProfileListResponse>> {
    require_read(&context)?;
    let mut limit = None;
    let mut page = None;
    let mut order = UserProfileListOrder::Desc;
    for (key, value) in query {
        match key.as_str() {
            "limit" => {
                let parsed = value.parse::<u32>().map_err(|_| invalid("invalid limit"))?;
                if parsed == 0 {
                    return Err(invalid("limit must be at least 1"));
                }
                limit = Some(parsed);
            }
            "page" => page = Some(value),
            "beta" => {}
            "order" => {
                order = match value.as_str() {
                    "asc" => UserProfileListOrder::Asc,
                    "desc" => UserProfileListOrder::Desc,
                    _ => return Err(invalid("order must be asc or desc")),
                };
            }
            other => return Err(invalid(format!("unknown query parameter {other:?}"))),
        }
    }
    let limit = page_limit(limit);
    let (after_created_at, after_id) = decode_composite_cursor(page.as_deref())?;
    let filters = UserProfileListFilters {
        ascending: order == UserProfileListOrder::Asc,
        after_created_at,
        after_id,
    };
    let rows = state
        .store
        .list_user_profiles(context.workspace_id.as_str(), &filters, limit + 1)
        .await?;
    let (rows, next_page) =
        split_composite_page(rows, limit, |row| (row.created_at, row.id.as_str()));
    let data = rows
        .iter()
        .map(render_user_profile)
        .collect::<ApiResult<Vec<_>>>()?;
    Ok(Json(UserProfileListResponse { data, next_page }))
}

/// `GET /v1/user_profiles/{user_profile_id}`
pub(crate) async fn get(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(user_profile_id): Path<String>,
) -> ApiResult<Json<UserProfileResponse>> {
    require_read(&context)?;
    let row = state
        .store
        .get_user_profile(context.workspace_id.as_str(), &user_profile_id)
        .await?;
    Ok(Json(render_user_profile(&row)?))
}

/// `POST /v1/user_profiles/{user_profile_id}`
pub(crate) async fn update(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(user_profile_id): Path<String>,
    ApiJson(request): ApiJson<UpdateUserProfileRequest>,
) -> ApiResult<Json<UserProfileResponse>> {
    require_write(&context)?;
    let validated = request.validate()?;
    let update = UserProfileUpdate {
        external_id: validated.external_id,
        name: validated.name,
        relationship: validated
            .relationship
            .map(|relationship| relationship.as_str().to_owned()),
        metadata: validated.metadata,
    };
    let row = state
        .store
        .update_user_profile(
            context.workspace_id.as_str(),
            &user_profile_id,
            &update,
            &actor(&context),
        )
        .await?;
    Ok(Json(render_user_profile(&row)?))
}

fn enrollment_base_url(server_base_url: &str) -> ApiResult<&str> {
    let base = server_base_url.trim().trim_end_matches('/');
    if base.is_empty() || crate::config::validate_public_url("server_base_url", base).is_err() {
        return Err(ApiFailure(ApiError::Api(
            "server base URL is not configured or invalid".to_owned(),
        )));
    }
    Ok(base)
}

/// `POST /v1/user_profiles/{user_profile_id}/enrollment_url`
pub(crate) async fn create_enrollment_url(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(user_profile_id): Path<String>,
) -> ApiResult<Response> {
    require_write(&context)?;
    let base = enrollment_base_url(&state.server_base_url)?;
    let token_bytes = ma_store::kms::random_bytes(32).map_err(ma_store::StoreError::from)?;
    let token = URL_SAFE_NO_PAD.encode(token_bytes);
    let token_hash = Sha256::digest(token.as_bytes()).to_vec();
    let expires_at = OffsetDateTime::now_utc() + time::Duration::hours(ENROLLMENT_URL_TTL_HOURS);
    state
        .store
        .create_user_profile_enrollment_url(
            &new_id(IdPrefix::UserProfileEnrollment),
            context.workspace_id.as_str(),
            &user_profile_id,
            &token_hash,
            expires_at,
            &actor(&context),
        )
        .await?;
    let body = EnrollmentUrlResponse {
        url: format!("{base}/user-profiles/enrollment/{token}"),
        expires_at: format_timestamp(expires_at),
        kind: EnrollmentUrlType::EnrollmentUrl,
    };
    let mut response = Json(body).into_response();
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    Ok(response)
}
