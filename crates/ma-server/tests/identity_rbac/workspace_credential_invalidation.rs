// SPDX-License-Identifier: Apache-2.0

//! HTTP-level credential invalidation after member removal: a principal-bound
//! Workspace API key stops authenticating and the removed human loses selected
//! Workspace access.

use axum::http::StatusCode;
use serde_json::json;

use super::{OidcHarness, assert_coded};
use crate::common::{Auth, create_human_member, send};

#[tokio::test]
async fn member_removal_revokes_bound_api_key_and_workspace_access() {
    let harness = OidcHarness::new(true).await;
    let router = &harness.router;
    let admin_key = harness.context.admin_key.clone();
    let workspace_id = harness.context.workspace_id.clone();
    let selector = [("x-runtide-workspace-id", workspace_id.as_str())];

    let developer = create_human_member(
        &harness.context.store,
        &workspace_id,
        &harness.issuer,
        "invalidate-developer",
        "Invalidate Developer",
        "developer",
    )
    .await;
    let developer_token = harness.token("invalidate-developer", "Invalidate Developer");

    let (status, before_context) = send(
        router,
        "GET",
        "/v1/runtide/context",
        Auth::Bearer(&developer_token),
        None,
        &selector,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{before_context}");
    assert_eq!(before_context["auth_source"], "oidc");

    let (status, issued) = send(
        router,
        "POST",
        &format!("/v1/runtide/admin/principals/{developer}/api_keys"),
        Auth::ApiKey(&admin_key),
        Some(json!({"scopes": ["workspace_read"]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{issued}");
    let bound_key_id = issued["id"].as_str().expect("bound key id").to_owned();
    let bound_key = issued["key"].as_str().expect("bound API key").to_owned();

    let (status, key_context) = send(
        router,
        "GET",
        "/v1/runtide/context",
        Auth::ApiKey(&bound_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{key_context}");
    assert_eq!(key_context["auth_source"], "workspace_api_key");
    assert_eq!(key_context["principal"]["id"], developer.as_str());

    let (status, removed) = send(
        router,
        "DELETE",
        &format!("/v1/runtide/admin/members/{developer}"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{removed}");
    assert_eq!(removed["status"], "removed");
    let revoked_at: Option<time::OffsetDateTime> =
        sqlx::query_scalar("SELECT revoked_at FROM api_keys WHERE id = $1")
            .bind(&bound_key_id)
            .fetch_one(harness.context.store.pool())
            .await
            .expect("bound key revocation state");
    assert!(
        revoked_at.is_some(),
        "member removal must explicitly revoke the principal-bound key"
    );

    let (status, revoked_key) = send(
        router,
        "GET",
        "/v1/runtide/context",
        Auth::ApiKey(&bound_key),
        None,
        &[],
    )
    .await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "removed member bound key must fail authentication: {revoked_key}"
    );
    assert_eq!(revoked_key["error"]["type"], "authentication_error");

    let (status, removed_oidc) = send(
        router,
        "GET",
        "/v1/runtide/context",
        Auth::Bearer(&developer_token),
        None,
        &selector,
    )
    .await;
    assert_coded(
        status,
        &removed_oidc,
        StatusCode::FORBIDDEN,
        "workspace_not_accessible",
    );

    let (status, shared_key_context) = send(
        router,
        "GET",
        "/v1/runtide/context",
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "shared Workspace keys must remain valid after member removal: {shared_key_context}"
    );
    assert_eq!(shared_key_context["auth_source"], "workspace_api_key");

    harness.stop().await;
}
