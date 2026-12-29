// SPDX-License-Identifier: Apache-2.0

//! Tunnel and tunnel certificate endpoints.

use axum::Json;
use axum::extract::{Extension, Path, State};
use axum::http::HeaderValue;
use axum::http::header::CACHE_CONTROL;
use axum::response::{IntoResponse, Response};
use ma_api::ApiError;
use ma_api::format_timestamp;
use ma_api::ids::{IdPrefix, new_id};
use ma_api::resources::{
    CreateTunnelCertificateRequest, CreateTunnelRequest, RotateTunnelTokenRequest,
    TunnelCertificateListResponse, TunnelCertificateResponse, TunnelCertificateType,
    TunnelListResponse, TunnelResponse, TunnelTokenResponse, TunnelTokenType, TunnelType,
};
use ma_domain::AuthContext;
use ma_store::StoreError;
use ma_store::attribution::ResourceAttribution;
use ma_store::tunnels::{
    NewTunnelCertificate, TunnelCertificateListFilters, TunnelCertificateRow, TunnelListFilters,
    TunnelRow, generate_tunnel_token,
};

use crate::error::{ApiFailure, ApiResult};
use crate::extract::{ApiJson, ApiRawQuery};
use crate::handlers::{
    actor, decode_composite_cursor, parse_bool_param, require_read, require_write,
    split_composite_page,
};
use crate::state::AppState;

const MAX_TUNNEL_PAGE_SIZE: u32 = 1000;

fn invalid(message: impl Into<String>) -> ApiFailure {
    ApiFailure(ApiError::InvalidRequest(message.into()))
}

fn require_tunnels_enabled(state: &AppState) -> ApiResult<()> {
    if state.extensions.tunnels_enabled {
        return Ok(());
    }
    Err(ApiFailure(ApiError::conflict_for_code(
        "tunnels_disabled",
        "tunnels extension is disabled; set MA_TUNNELS_ENABLED=true",
    )))
}

fn render_tunnel(row: &TunnelRow) -> TunnelResponse {
    TunnelResponse {
        kind: TunnelType::Tunnel,
        id: row.id.clone(),
        domain: row.domain.clone(),
        display_name: row.display_name.clone(),
        created_at: format_timestamp(row.created_at),
        archived_at: row.archived_at.map(format_timestamp),
    }
}

fn render_certificate(row: &TunnelCertificateRow) -> TunnelCertificateResponse {
    TunnelCertificateResponse {
        kind: TunnelCertificateType::TunnelCertificate,
        id: row.id.clone(),
        tunnel_id: row.tunnel_id.clone(),
        fingerprint: row.fingerprint.clone(),
        expires_at: row.expires_at.map(format_timestamp),
        created_at: format_timestamp(row.created_at),
        archived_at: row.archived_at.map(format_timestamp),
    }
}

fn render_token(id: String, token: String) -> ApiResult<Response> {
    let body = TunnelTokenResponse {
        kind: TunnelTokenType::TunnelToken,
        id,
        tunnel_token: token,
    };
    let mut response = Json(body).into_response();
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    Ok(response)
}

fn parse_tunnel_limit(limit: Option<u32>) -> ApiResult<i64> {
    let limit = limit.unwrap_or(20);
    if limit == 0 {
        return Err(invalid("limit must be at least 1"));
    }
    if limit > MAX_TUNNEL_PAGE_SIZE {
        return Err(invalid(format!(
            "limit must be at most {MAX_TUNNEL_PAGE_SIZE}"
        )));
    }
    Ok(i64::from(limit))
}

/// `POST /v1/tunnels`
pub(crate) async fn create(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    ApiJson(request): ApiJson<CreateTunnelRequest>,
) -> ApiResult<Json<TunnelResponse>> {
    require_tunnels_enabled(&state)?;
    require_write(&context)?;
    request.validate()?;
    let workspace_id = context.workspace_id.as_str();
    let id = new_id(IdPrefix::Tunnel);
    let token_id = new_id(IdPrefix::TunnelToken);
    let token_plaintext = generate_tunnel_token().map_err(ApiFailure::from)?;
    let mut last_conflict = None;
    for attempt in 0..5 {
        let domain = format!(
            "t-{}.tunnels.runtide.internal",
            uuid::Uuid::now_v7().simple()
        );
        match state
            .store
            .create_tunnel(
                &id,
                workspace_id,
                &domain,
                request.display_name.as_deref(),
                &token_id,
                &token_plaintext,
                state.kms.as_ref(),
                ResourceAttribution::from_context(&context),
            )
            .await
        {
            Ok(row) => return Ok(Json(render_tunnel(&row))),
            Err(StoreError::Conflict(message)) if attempt < 4 => {
                last_conflict = Some(message);
            }
            Err(error) => return Err(error.into()),
        }
    }
    Err(ApiFailure(ApiError::Conflict(
        last_conflict.unwrap_or_else(|| "tunnel domain allocation failed".to_owned()),
    )))
}

/// `GET /v1/tunnels`
pub(crate) async fn list(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    ApiRawQuery(query): ApiRawQuery,
) -> ApiResult<Json<TunnelListResponse>> {
    require_tunnels_enabled(&state)?;
    require_read(&context)?;
    let mut limit = None;
    let mut page = None;
    let mut filters = TunnelListFilters::default();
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
            "include_archived" => {
                filters.include_archived = parse_bool_param(&value, "include_archived")?;
            }
            other => return Err(invalid(format!("unknown query parameter {other:?}"))),
        }
    }
    let limit = parse_tunnel_limit(limit)?;
    let (after_created_at, after_id) = decode_composite_cursor(page.as_deref())?;
    filters.after_created_at = after_created_at;
    filters.after_id = after_id;
    let rows = state
        .store
        .list_tunnels(context.workspace_id.as_str(), &filters, limit + 1)
        .await?;
    let (rows, next_page) =
        split_composite_page(rows, limit, |row| (row.created_at, row.id.as_str()));
    let data = rows.iter().map(render_tunnel).collect();
    Ok(Json(TunnelListResponse { data, next_page }))
}

/// `GET /v1/tunnels/{tunnel_id}`
pub(crate) async fn get(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(tunnel_id): Path<String>,
) -> ApiResult<Json<TunnelResponse>> {
    require_tunnels_enabled(&state)?;
    require_read(&context)?;
    let row = state
        .store
        .get_tunnel(context.workspace_id.as_str(), &tunnel_id)
        .await?;
    Ok(Json(render_tunnel(&row)))
}

/// `POST /v1/tunnels/{tunnel_id}/archive`
pub(crate) async fn archive(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(tunnel_id): Path<String>,
) -> ApiResult<Json<TunnelResponse>> {
    require_tunnels_enabled(&state)?;
    require_write(&context)?;
    let row = state
        .store
        .archive_tunnel(context.workspace_id.as_str(), &tunnel_id, &actor(&context))
        .await?;
    Ok(Json(render_tunnel(&row)))
}

/// `POST /v1/tunnels/{tunnel_id}/reveal_token`
pub(crate) async fn reveal_token(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(tunnel_id): Path<String>,
) -> ApiResult<Response> {
    require_tunnels_enabled(&state)?;
    require_write(&context)?;
    let secret = state
        .store
        .reveal_tunnel_token(
            context.workspace_id.as_str(),
            &tunnel_id,
            state.kms.as_ref(),
            &actor(&context),
        )
        .await?;
    render_token(secret.id, secret.token)
}

/// `POST /v1/tunnels/{tunnel_id}/rotate_token`
pub(crate) async fn rotate_token(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(tunnel_id): Path<String>,
    ApiJson(request): ApiJson<RotateTunnelTokenRequest>,
) -> ApiResult<Response> {
    require_tunnels_enabled(&state)?;
    require_write(&context)?;
    request.validate()?;
    let token_id = new_id(IdPrefix::TunnelToken);
    let token_plaintext = generate_tunnel_token().map_err(ApiFailure::from)?;
    let secret = state
        .store
        .rotate_tunnel_token(
            context.workspace_id.as_str(),
            &tunnel_id,
            &token_id,
            &token_plaintext,
            request.reason.as_deref(),
            state.kms.as_ref(),
            &actor(&context),
        )
        .await?;
    render_token(secret.id, secret.token)
}

/// `POST /v1/tunnels/{tunnel_id}/certificates`
pub(crate) async fn create_certificate(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(tunnel_id): Path<String>,
    ApiJson(request): ApiJson<CreateTunnelCertificateRequest>,
) -> ApiResult<Json<TunnelCertificateResponse>> {
    require_tunnels_enabled(&state)?;
    require_write(&context)?;
    let parsed = request.validate()?;
    let certificate = NewTunnelCertificate {
        ca_certificate_pem: &parsed.ca_certificate_pem,
        fingerprint: &parsed.fingerprint,
        expires_at: parsed.expires_at,
    };
    let row = state
        .store
        .create_tunnel_certificate(
            &new_id(IdPrefix::TunnelCertificate),
            context.workspace_id.as_str(),
            &tunnel_id,
            &certificate,
            &actor(&context),
        )
        .await?;
    Ok(Json(render_certificate(&row)))
}

/// `GET /v1/tunnels/{tunnel_id}/certificates`
pub(crate) async fn list_certificates(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(tunnel_id): Path<String>,
    ApiRawQuery(query): ApiRawQuery,
) -> ApiResult<Json<TunnelCertificateListResponse>> {
    require_tunnels_enabled(&state)?;
    require_read(&context)?;
    let mut limit = None;
    let mut page = None;
    let mut filters = TunnelCertificateListFilters::default();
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
            "include_archived" => {
                filters.include_archived = parse_bool_param(&value, "include_archived")?;
            }
            other => return Err(invalid(format!("unknown query parameter {other:?}"))),
        }
    }
    let limit = parse_tunnel_limit(limit)?;
    let (after_created_at, after_id) = decode_composite_cursor(page.as_deref())?;
    filters.after_created_at = after_created_at;
    filters.after_id = after_id;
    let rows = state
        .store
        .list_tunnel_certificates(
            context.workspace_id.as_str(),
            &tunnel_id,
            &filters,
            limit + 1,
        )
        .await?;
    let (rows, next_page) =
        split_composite_page(rows, limit, |row| (row.created_at, row.id.as_str()));
    let data = rows.iter().map(render_certificate).collect();
    Ok(Json(TunnelCertificateListResponse { data, next_page }))
}

/// `GET /v1/tunnels/{tunnel_id}/certificates/{certificate_id}`
pub(crate) async fn get_certificate(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((tunnel_id, certificate_id)): Path<(String, String)>,
) -> ApiResult<Json<TunnelCertificateResponse>> {
    require_tunnels_enabled(&state)?;
    require_read(&context)?;
    let row = state
        .store
        .get_tunnel_certificate(context.workspace_id.as_str(), &tunnel_id, &certificate_id)
        .await?;
    Ok(Json(render_certificate(&row)))
}

/// `POST /v1/tunnels/{tunnel_id}/certificates/{certificate_id}/archive`
pub(crate) async fn archive_certificate(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((tunnel_id, certificate_id)): Path<(String, String)>,
) -> ApiResult<Json<TunnelCertificateResponse>> {
    require_tunnels_enabled(&state)?;
    require_write(&context)?;
    let row = state
        .store
        .archive_tunnel_certificate(
            context.workspace_id.as_str(),
            &tunnel_id,
            &certificate_id,
            &actor(&context),
        )
        .await?;
    Ok(Json(render_certificate(&row)))
}
