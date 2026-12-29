// SPDX-License-Identifier: Apache-2.0

//! Resource sharing, ownership transfer, and claim extension endpoints under
//! `/v1/runtide/**`.

use axum::Json;
use axum::Router;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::{delete, get, post};
use ma_api::format_timestamp;
use ma_api::sharing::{
    ClaimResourceRequest, CreateShareRequest, ResourceOwnerResponse, ResourceOwnerView,
    ShareCapabilitiesView, ShareGrantView, ShareListResponse, TransferResourceRequest,
};
use ma_domain::authorization::{ResourceType, Subject};
use ma_store::sharing::{ResourceShareView, ShareGrant, ShareGrantInput};

use crate::authz::{PrivacyCaller, PrivacyRead, PrivacyWrite};
use crate::error::ApiResult;
use crate::extract::ApiJson;
use crate::state::AppState;

fn render_owner(subject: Subject) -> ResourceOwnerView {
    ResourceOwnerView {
        subject_type: subject.subject_type.as_str().to_owned(),
        subject_id: subject.subject_id,
    }
}

fn render_grant(grant: ShareGrant) -> ShareGrantView {
    ShareGrantView {
        id: grant.id,
        grantee_type: grant.grantee.subject_type.as_str().to_owned(),
        grantee_id: grant.grantee.subject_id,
        role_ref: grant.role_ref,
        created_at: format_timestamp(grant.created_at),
        expires_at: grant.expires_at.map(format_timestamp),
    }
}

fn render_share_view(view: ResourceShareView) -> ShareListResponse {
    ShareListResponse {
        resource_type: view.resource_type.as_str().to_owned(),
        resource_id: view.resource_id,
        owner: view.owner.map(render_owner),
        capabilities: ShareCapabilitiesView {
            view: view.capabilities.view,
            use_capability: view.capabilities.use_capability,
            edit: view.capabilities.edit,
            delete: view.capabilities.delete,
            share: view.capabilities.share,
            transfer: view.capabilities.transfer,
            claim: view.capabilities.claim,
        },
        grants: view.grants.into_iter().map(render_grant).collect(),
    }
}

fn render_owner_response(
    resource_type: ResourceType,
    resource_id: &str,
    owner: Subject,
) -> ResourceOwnerResponse {
    ResourceOwnerResponse {
        resource_type: resource_type.as_str().to_owned(),
        resource_id: resource_id.to_owned(),
        owner: render_owner(owner),
    }
}

async fn list_shares_for(
    state: &AppState,
    caller: &PrivacyCaller,
    resource_type: ResourceType,
    resource_id: &str,
) -> ApiResult<Json<ShareListResponse>> {
    let access = caller.access();
    let view = state
        .store
        .authorized_list_resource_shares(&access, resource_type, resource_id)
        .await?;
    Ok(Json(render_share_view(view)))
}

async fn put_share_for(
    state: &AppState,
    caller: &PrivacyCaller,
    resource_type: ResourceType,
    resource_id: &str,
    request: CreateShareRequest,
) -> ApiResult<Json<ShareGrantView>> {
    let access = caller.access();
    let input = ShareGrantInput {
        grantee_type: &request.grantee_type,
        grantee_id: &request.grantee_id,
        role_ref: &request.role_ref,
        expires_at: request.expires_at.as_deref(),
    };
    let grant = state
        .store
        .authorized_put_resource_share(&access, resource_type, resource_id, input)
        .await?;
    Ok(Json(render_grant(grant)))
}

async fn revoke_share_for(
    state: &AppState,
    caller: &PrivacyCaller,
    resource_type: ResourceType,
    resource_id: &str,
    grant_id: &str,
) -> ApiResult<StatusCode> {
    let access = caller.access();
    state
        .store
        .authorized_revoke_resource_share(&access, resource_type, resource_id, grant_id)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn transfer_for(
    state: &AppState,
    caller: &PrivacyCaller,
    resource_type: ResourceType,
    resource_id: &str,
    request: TransferResourceRequest,
) -> ApiResult<Json<ResourceOwnerResponse>> {
    let access = caller.access();
    let owner = state
        .store
        .authorized_transfer_resource_owner(
            &access,
            resource_type,
            resource_id,
            &request.target_principal_id,
        )
        .await?;
    Ok(Json(render_owner_response(
        resource_type,
        resource_id,
        owner,
    )))
}

async fn claim_for(
    state: &AppState,
    caller: &PrivacyCaller,
    resource_type: ResourceType,
    resource_id: &str,
) -> ApiResult<Json<ResourceOwnerResponse>> {
    let access = caller.access();
    let owner = state
        .store
        .authorized_claim_resource_owner(&access, resource_type, resource_id)
        .await?;
    Ok(Json(render_owner_response(
        resource_type,
        resource_id,
        owner,
    )))
}

macro_rules! sharing_handlers {
    ($module:ident, $resource:expr) => {
        pub(crate) mod $module {
            use super::*;

            pub(crate) async fn list_shares(
                State(state): State<AppState>,
                PrivacyRead(caller): PrivacyRead,
                Path(resource_id): Path<String>,
            ) -> ApiResult<Json<ShareListResponse>> {
                list_shares_for(&state, &caller, $resource, &resource_id).await
            }

            pub(crate) async fn put_share(
                State(state): State<AppState>,
                PrivacyWrite(caller): PrivacyWrite,
                Path(resource_id): Path<String>,
                ApiJson(request): ApiJson<CreateShareRequest>,
            ) -> ApiResult<Json<ShareGrantView>> {
                put_share_for(&state, &caller, $resource, &resource_id, request).await
            }

            pub(crate) async fn revoke_share(
                State(state): State<AppState>,
                PrivacyWrite(caller): PrivacyWrite,
                Path((resource_id, grant_id)): Path<(String, String)>,
            ) -> ApiResult<StatusCode> {
                revoke_share_for(&state, &caller, $resource, &resource_id, &grant_id).await
            }

            pub(crate) async fn transfer(
                State(state): State<AppState>,
                PrivacyWrite(caller): PrivacyWrite,
                Path(resource_id): Path<String>,
                ApiJson(request): ApiJson<TransferResourceRequest>,
            ) -> ApiResult<Json<ResourceOwnerResponse>> {
                transfer_for(&state, &caller, $resource, &resource_id, request).await
            }

            pub(crate) async fn claim(
                State(state): State<AppState>,
                PrivacyWrite(caller): PrivacyWrite,
                Path(resource_id): Path<String>,
                ApiJson(_request): ApiJson<ClaimResourceRequest>,
            ) -> ApiResult<Json<ResourceOwnerResponse>> {
                claim_for(&state, &caller, $resource, &resource_id).await
            }
        }
    };
}

sharing_handlers!(sessions, ResourceType::Session);
sharing_handlers!(files, ResourceType::File);
sharing_handlers!(memory_stores, ResourceType::MemoryStore);
sharing_handlers!(dreams, ResourceType::Dream);
sharing_handlers!(deployments, ResourceType::Deployment);

/// Literal share, transfer, and claim routes for the five privacy resource prefixes.
pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route(
            "/runtide/sessions/{id}/shares",
            get(sessions::list_shares).put(sessions::put_share),
        )
        .route(
            "/runtide/sessions/{id}/shares/{grant_id}",
            delete(sessions::revoke_share),
        )
        .route("/runtide/sessions/{id}/transfer", post(sessions::transfer))
        .route("/runtide/sessions/{id}/claim", post(sessions::claim))
        .route(
            "/runtide/files/{id}/shares",
            get(files::list_shares).put(files::put_share),
        )
        .route(
            "/runtide/files/{id}/shares/{grant_id}",
            delete(files::revoke_share),
        )
        .route("/runtide/files/{id}/transfer", post(files::transfer))
        .route("/runtide/files/{id}/claim", post(files::claim))
        .route(
            "/runtide/memory_stores/{id}/shares",
            get(memory_stores::list_shares).put(memory_stores::put_share),
        )
        .route(
            "/runtide/memory_stores/{id}/shares/{grant_id}",
            delete(memory_stores::revoke_share),
        )
        .route(
            "/runtide/memory_stores/{id}/transfer",
            post(memory_stores::transfer),
        )
        .route(
            "/runtide/memory_stores/{id}/claim",
            post(memory_stores::claim),
        )
        .route(
            "/runtide/dreams/{id}/shares",
            get(dreams::list_shares).put(dreams::put_share),
        )
        .route(
            "/runtide/dreams/{id}/shares/{grant_id}",
            delete(dreams::revoke_share),
        )
        .route("/runtide/dreams/{id}/transfer", post(dreams::transfer))
        .route("/runtide/dreams/{id}/claim", post(dreams::claim))
        .route(
            "/runtide/deployments/{id}/shares",
            get(deployments::list_shares).put(deployments::put_share),
        )
        .route(
            "/runtide/deployments/{id}/shares/{grant_id}",
            delete(deployments::revoke_share),
        )
        .route(
            "/runtide/deployments/{id}/transfer",
            post(deployments::transfer),
        )
        .route("/runtide/deployments/{id}/claim", post(deployments::claim))
}
