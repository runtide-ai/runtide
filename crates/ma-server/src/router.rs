// SPDX-License-Identifier: Apache-2.0

//! HTTP router construction, probe endpoints, and metrics exposure.

use axum::extract::{DefaultBodyLimit, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use ma_api::ApiError;
use secrecy::ExposeSecret;
use serde::Serialize;
use tower_http::trace::TraceLayer;

use crate::error;
use crate::handlers::{self, admin_prices};
use crate::metrics;
use crate::middleware;
use crate::observability;
use crate::{AppState, OidcVerifier, ShutdownSignal};

/// Builds the HTTP router with every route wired to `state`.
pub fn build_router(state: AppState) -> Router {
    build_router_inner(state, ShutdownSignal::disabled(), None)
}

/// Builds the HTTP router with OIDC bearer authentication enabled.
pub fn build_router_with_oidc(state: AppState, oidc: std::sync::Arc<OidcVerifier>) -> Router {
    build_router_inner(state, ShutdownSignal::disabled(), Some(oidc))
}

/// Builds the HTTP router and wires long-lived streams to `shutdown`.
pub fn build_router_with_shutdown(
    state: AppState,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Router {
    build_router_inner(state, ShutdownSignal::new(shutdown), None)
}

/// Builds the HTTP router with graceful shutdown and optional OIDC auth.
pub fn build_router_with_shutdown_and_oidc(
    state: AppState,
    shutdown: tokio::sync::watch::Receiver<bool>,
    oidc: Option<std::sync::Arc<OidcVerifier>>,
) -> Router {
    build_router_inner(state, ShutdownSignal::new(shutdown), oidc)
}

#[allow(clippy::too_many_lines)]
fn build_router_inner(
    state: AppState,
    shutdown: ShutdownSignal,
    oidc: Option<std::sync::Arc<OidcVerifier>>,
) -> Router {
    let mut state = state;
    if state.oidc_issuer.is_none() {
        state.oidc_issuer = oidc
            .as_ref()
            .map(|verifier| verifier.config().issuer.clone());
    }
    let max_body_bytes = state.max_body_bytes;
    let v1 = Router::new()
        .route(
            "/agents",
            post(handlers::agents::create).get(handlers::agents::list),
        )
        .route(
            "/agents/{agent_id}",
            get(handlers::agents::get).post(handlers::agents::update),
        )
        .route(
            "/agents/{agent_id}/archive",
            post(handlers::agents::archive),
        )
        .route(
            "/agents/{agent_id}/versions",
            get(handlers::agents::list_versions),
        )
        .route(
            "/complete",
            post(handlers::complete::complete),
        )
        .route(
            "/dreams",
            post(handlers::dreams::create).get(handlers::dreams::list),
        )
        .route(
            "/dreams/{dream_id}",
            get(handlers::dreams::get),
        )
        .route(
            "/dreams/{dream_id}/cancel",
            post(handlers::dreams::cancel),
        )
        .route(
            "/dreams/{dream_id}/archive",
            post(handlers::dreams::archive),
        )
        .route(
            "/tunnels",
            post(handlers::tunnels::create).get(handlers::tunnels::list),
        )
        .route(
            "/tunnels/{tunnel_id}",
            get(handlers::tunnels::get),
        )
        .route(
            "/tunnels/{tunnel_id}/archive",
            post(handlers::tunnels::archive),
        )
        .route(
            "/tunnels/{tunnel_id}/reveal_token",
            post(handlers::tunnels::reveal_token),
        )
        .route(
            "/tunnels/{tunnel_id}/rotate_token",
            post(handlers::tunnels::rotate_token),
        )
        .route(
            "/tunnels/{tunnel_id}/certificates",
            post(handlers::tunnels::create_certificate).get(handlers::tunnels::list_certificates),
        )
        .route(
            "/tunnels/{tunnel_id}/certificates/{certificate_id}",
            get(handlers::tunnels::get_certificate),
        )
        .route(
            "/tunnels/{tunnel_id}/certificates/{certificate_id}/archive",
            post(handlers::tunnels::archive_certificate),
        )
        .route(
            "/user_profiles",
            post(handlers::user_profiles::create).get(handlers::user_profiles::list),
        )
        .route(
            "/user_profiles/{user_profile_id}",
            get(handlers::user_profiles::get).post(handlers::user_profiles::update),
        )
        .route(
            "/user_profiles/{user_profile_id}/enrollment_url",
            post(handlers::user_profiles::create_enrollment_url),
        )
        .route(
            "/deployments",
            post(handlers::deployments::create).get(handlers::deployments::list),
        )
        .route(
            "/deployments/{deployment_id}",
            get(handlers::deployments::get).post(handlers::deployments::update),
        )
        .route(
            "/deployments/{deployment_id}/archive",
            post(handlers::deployments::archive),
        )
        .route(
            "/deployments/{deployment_id}/pause",
            post(handlers::deployments::pause),
        )
        .route(
            "/deployments/{deployment_id}/unpause",
            post(handlers::deployments::unpause),
        )
        .route(
            "/deployments/{deployment_id}/run",
            post(handlers::deployments::run),
        )
        .route(
            "/deployment_runs",
            get(handlers::deployment_runs::list),
        )
        .route(
            "/deployment_runs/{deployment_run_id}",
            get(handlers::deployment_runs::get),
        )
        .route(
            "/environments",
            post(handlers::environments::create).get(handlers::environments::list),
        )
        .route(
            "/environments/{environment_id}",
            get(handlers::environments::get)
                .post(handlers::environments::update)
                .delete(handlers::environments::delete),
        )
        .route(
            "/environments/{environment_id}/archive",
            post(handlers::environments::archive),
        )
        .route(
            "/environments/{environment_id}/work",
            get(handlers::work::list),
        )
        .route(
            "/environments/{environment_id}/work/stats",
            get(handlers::work::stats),
        )
        .route(
            "/environments/{environment_id}/work/poll",
            get(handlers::work::poll),
        )
        .route(
            "/environments/{environment_id}/work/{work_id}",
            get(handlers::work::get).post(handlers::work::update),
        )
        .route(
            "/environments/{environment_id}/work/{work_id}/ack",
            post(handlers::work::ack),
        )
        .route(
            "/environments/{environment_id}/work/{work_id}/heartbeat",
            post(handlers::work::heartbeat),
        )
        .route(
            "/environments/{environment_id}/work/{work_id}/stop",
            post(handlers::work::stop),
        )
        .route(
            "/files",
            post(handlers::files::upload).get(handlers::files::list),
        )
        .route(
            "/files/{file_id}",
            get(handlers::files::get).delete(handlers::files::delete),
        )
        .route("/files/{file_id}/content", get(handlers::files::content))
        .route(
            "/memory_stores",
            post(handlers::memory::create_store).get(handlers::memory::list_stores),
        )
        .route(
            "/models",
            get(handlers::models::list),
        )
        .route(
            "/models/{model_id}",
            get(handlers::models::get),
        )
        .route(
            "/memory_stores/{memory_store_id}",
            get(handlers::memory::get_store)
                .post(handlers::memory::update_store)
                .delete(handlers::memory::delete_store),
        )
        .route(
            "/memory_stores/{memory_store_id}/archive",
            post(handlers::memory::archive_store),
        )
        .route(
            "/memory_stores/{memory_store_id}/memories",
            post(handlers::memory::create_memory).get(handlers::memory::list_memories),
        )
        .route(
            "/memory_stores/{memory_store_id}/memories/{memory_id}",
            get(handlers::memory::get_memory)
                .post(handlers::memory::update_memory)
                .delete(handlers::memory::delete_memory),
        )
        .route(
            "/memory_stores/{memory_store_id}/memory_versions",
            get(handlers::memory::list_versions),
        )
        .route(
            "/memory_stores/{memory_store_id}/memory_versions/{memory_version_id}",
            get(handlers::memory::get_version),
        )
        .route(
            "/memory_stores/{memory_store_id}/memory_versions/{memory_version_id}/redact",
            post(handlers::memory::redact_version),
        )
        .route(
            "/skills",
            post(handlers::skills::create).get(handlers::skills::list),
        )
        .route(
            "/skills/{skill_id}",
            get(handlers::skills::get).delete(handlers::skills::delete),
        )
        .route(
            "/skills/{skill_id}/versions",
            post(handlers::skills::create_version).get(handlers::skills::list_versions),
        )
        .route(
            "/skills/{skill_id}/versions/{version}",
            get(handlers::skills::get_version).delete(handlers::skills::delete_version),
        )
        .route(
            "/skills/{skill_id}/versions/{version}/content",
            get(handlers::skills::content),
        )
        .route(
            "/vaults",
            post(handlers::vaults::create_vault).get(handlers::vaults::list_vaults),
        )
        .route(
            "/vaults/{vault_id}",
            get(handlers::vaults::get_vault)
                .post(handlers::vaults::update_vault)
                .delete(handlers::vaults::delete_vault),
        )
        .route(
            "/vaults/{vault_id}/archive",
            post(handlers::vaults::archive_vault),
        )
        .route(
            "/vaults/{vault_id}/credentials",
            post(handlers::vaults::create_credential).get(handlers::vaults::list_credentials),
        )
        .route(
            "/vaults/{vault_id}/credentials/{credential_id}",
            get(handlers::vaults::get_credential)
                .post(handlers::vaults::update_credential)
                .delete(handlers::vaults::delete_credential),
        )
        .route(
            "/vaults/{vault_id}/credentials/{credential_id}/archive",
            post(handlers::vaults::archive_credential),
        )
        .route(
            "/vaults/{vault_id}/credentials/{credential_id}/mcp_oauth_validate",
            post(handlers::vaults::validate_credential),
        )
        .route(
            "/sessions",
            post(handlers::sessions::create).get(handlers::sessions::list),
        )
        .route(
            "/sessions/{session_id}",
            get(handlers::sessions::get)
                .post(handlers::sessions::update)
                .delete(handlers::sessions::delete),
        )
        .route(
            "/sessions/{session_id}/archive",
            post(handlers::sessions::archive),
        )
        .route(
            "/sessions/{session_id}/events",
            post(handlers::session_events::send).get(handlers::session_events::list),
        )
        .route(
            "/sessions/{session_id}/events/stream",
            get(handlers::session_events::stream),
        )
        .route(
            "/sessions/{session_id}/resources",
            post(handlers::session_resources::add).get(handlers::session_resources::list),
        )
        .route(
            "/sessions/{session_id}/resources/{resource_id}",
            get(handlers::session_resources::get)
                .post(handlers::session_resources::update)
                .delete(handlers::session_resources::delete),
        )
        .route(
            "/sessions/{session_id}/threads",
            get(handlers::session_threads::list),
        )
        .route(
            "/sessions/{session_id}/threads/{thread_id}",
            get(handlers::session_threads::get),
        )
        .route(
            "/sessions/{session_id}/threads/{thread_id}/archive",
            post(handlers::session_threads::archive),
        )
        .route(
            "/sessions/{session_id}/threads/{thread_id}/events",
            get(handlers::session_threads::list_events),
        )
        .route(
            "/sessions/{session_id}/threads/{thread_id}/stream",
            get(handlers::session_threads::stream),
        )
        .route(
            "/runtide/session-resources/{resource_id}/git-credential",
            post(handlers::git_credential::get),
        )
        .route(
            "/runtide/admin/workspaces",
            get(handlers::admin::get_current_workspace)
                .post(handlers::admin::update_current_workspace)
                .patch(handlers::admin::update_current_workspace),
        )
        .route(
            "/runtide/admin/api_keys",
            get(handlers::admin::list_current_api_keys)
                .post(handlers::admin::create_current_api_key),
        )
        .route(
            "/runtide/admin/api_keys/{key_id}",
            axum::routing::delete(handlers::admin::revoke_current_api_key),
        )
        .route(
            "/runtide/admin/api_keys/{key_id}/revoke",
            post(handlers::admin::revoke_current_api_key),
        )
        .route(
            "/runtide/admin/workspaces/{workspace_id}",
            get(handlers::admin::get_workspace).post(handlers::admin::update_workspace),
        )
        .route(
            "/runtide/admin/workspaces/{workspace_id}/api-keys",
            get(handlers::admin::list_api_keys).post(handlers::admin::create_api_key),
        )
        .route(
            "/runtide/admin/workspaces/{workspace_id}/api-keys/{key_id}",
            axum::routing::delete(handlers::admin::revoke_api_key),
        )
        .route(
            "/runtide/admin/environments/{environment_id}/keys",
            get(handlers::admin::list_environment_keys)
                .post(handlers::admin::create_environment_key),
        )
        .route(
            "/runtide/admin/environments/{environment_id}/keys/{key_id}",
            axum::routing::delete(handlers::admin::revoke_environment_key),
        )
        .route(
            "/runtide/admin/environments/{environment_id}/keys/{key_id}/revoke",
            post(handlers::admin::revoke_environment_key),
        )
        .route(
            "/runtide/admin/audit_log",
            get(handlers::audit::list_current_audit_log),
        )
        .route(
            "/runtide/admin/workspaces/{workspace_id}/audit_log",
            get(handlers::audit::list_workspace_audit_log),
        )
        .route(
            "/runtide/admin/principals",
            get(handlers::admin::list_principals).post(handlers::admin::create_principal),
        )
        .route(
            "/runtide/admin/service_accounts",
            get(handlers::admin::list_service_accounts)
                .post(handlers::admin::create_service_account),
        )
        .route(
            "/runtide/admin/principals/{principal_id}/disable",
            post(handlers::admin::disable_principal),
        )
        .route(
            "/runtide/admin/principals/{principal_id}",
            axum::routing::delete(handlers::admin::disable_principal),
        )
        .route(
            "/runtide/admin/principals/{principal_id}/roles",
            get(handlers::admin::list_principal_roles).post(handlers::admin::grant_principal_role),
        )
        .route(
            "/runtide/admin/principals/{principal_id}/roles/{role}",
            axum::routing::delete(handlers::admin::revoke_principal_role),
        )
        .route(
            "/runtide/admin/principals/{principal_id}/roles/{role}/revoke",
            post(handlers::admin::revoke_principal_role),
        )
        .route(
            "/runtide/admin/principals/{principal_id}/api_keys",
            post(handlers::admin::create_principal_api_key),
        )
        .route(
            "/runtide/admin/workspaces/{workspace_id}/principals",
            get(handlers::admin::list_workspace_principals)
                .post(handlers::admin::create_workspace_principal),
        )
        .route(
            "/runtide/admin/workspaces/{workspace_id}/principals/{principal_id}/disable",
            post(handlers::admin::disable_workspace_principal),
        )
        .route(
            "/runtide/admin/workspaces/{workspace_id}/principals/{principal_id}",
            axum::routing::delete(handlers::admin::disable_workspace_principal),
        )
        .route(
            "/runtide/admin/workspaces/{workspace_id}/principals/{principal_id}/roles",
            get(handlers::admin::list_workspace_principal_roles)
                .post(handlers::admin::grant_workspace_principal_role),
        )
        .route(
            "/runtide/admin/workspaces/{workspace_id}/principals/{principal_id}/roles/{role}",
            axum::routing::delete(handlers::admin::revoke_workspace_principal_role),
        )
        .route(
            "/runtide/admin/workspaces/{workspace_id}/principals/{principal_id}/roles/{role}/revoke",
            post(handlers::admin::revoke_workspace_principal_role),
        )
        .route(
            "/runtide/admin/limits",
            get(handlers::admin::get_current_limits)
                .put(handlers::admin::update_current_limits)
                .patch(handlers::admin::update_current_limits),
        )
        .route(
            "/runtide/admin/workspaces/{workspace_id}/limits",
            get(handlers::admin::get_workspace_limits)
                .put(handlers::admin::update_workspace_limits)
                .patch(handlers::admin::update_workspace_limits),
        )
        .route(
            "/runtide/admin/model_prices",
            get(admin_prices::list_model_prices)
                .post(admin_prices::upsert_model_price)
                .put(admin_prices::upsert_model_price),
        )
        .route(
            "/runtide/admin/model_prices/{provider_id}/{model}",
            get(admin_prices::get_model_price).delete(admin_prices::delete_model_price),
        )
        .route("/runtide/admin/usage", get(handlers::admin::get_usage_report))
        .route("/runtide/admin/usage/cost", get(handlers::admin::get_usage_report))
        .merge(handlers::harnesses::routes())
        .fallback(not_found)
        .method_not_allowed_fallback(method_not_allowed)
        .layer(DefaultBodyLimit::max(max_body_bytes))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            middleware::api_pipeline,
        ));

    let v1 = if let Some(oidc) = oidc {
        v1.layer(axum::Extension(oidc))
    } else {
        v1
    }
    .layer(axum::middleware::from_fn_with_state(
        state.clone(),
        middleware::preauth_limit,
    ));

    Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics_endpoint))
        .nest("/v1", v1)
        .fallback(not_found)
        .method_not_allowed_fallback(method_not_allowed)
        .layer(TraceLayer::new_for_http())
        .layer(axum::Extension(shutdown))
        .with_state(state)
}

#[derive(Debug, Serialize)]
struct HealthBody {
    status: &'static str,
}

async fn healthz() -> Json<HealthBody> {
    Json(HealthBody { status: "ok" })
}

async fn readyz(State(state): State<AppState>) -> Response {
    if let Err(error) = state.store.ping().await {
        tracing::warn!(%error, "readiness probe failed: database unreachable");
        return error::error_response(&ApiError::Unavailable("database unavailable".to_owned()));
    }
    match state.store.schema_up_to_date().await {
        Ok(true) => (StatusCode::OK, Json(HealthBody { status: "ready" })).into_response(),
        Ok(false) => {
            tracing::warn!("readiness probe failed: database schema is behind");
            error::error_response(&ApiError::Unavailable(
                "database schema is behind".to_owned(),
            ))
        }
        Err(error) => {
            tracing::warn!(%error, "readiness probe failed: schema check failed");
            error::error_response(&ApiError::Unavailable("database unavailable".to_owned()))
        }
    }
}

async fn metrics_endpoint(
    State(state): State<AppState>,
    headers: axum::http::HeaderMap,
) -> Response {
    let authorization = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok());
    let token = observability::metrics_token();
    let token = token.as_ref().map(|value| value.expose_secret());
    if !metrics::metrics_authorized(authorization, token) {
        return error::error_response(&ApiError::Authentication(
            "metrics bearer token required".to_owned(),
        ));
    }
    (
        StatusCode::OK,
        [
            (
                axum::http::header::CONTENT_TYPE,
                "text/plain; version=0.0.4; charset=utf-8",
            ),
            (axum::http::header::CACHE_CONTROL, "no-store"),
        ],
        metrics::global().render_prometheus_with_pools(
            Some(state.store.pool_stats()),
            Some(state.store.lock_pool_stats()),
        ),
    )
        .into_response()
}

async fn not_found() -> Response {
    error::error_response(&ApiError::NotFound("route not found".to_owned()))
}

async fn method_not_allowed() -> Response {
    error::error_response(&ApiError::MethodNotAllowed(
        "method not allowed for this route".to_owned(),
    ))
}

#[cfg(test)]
mod tests;
