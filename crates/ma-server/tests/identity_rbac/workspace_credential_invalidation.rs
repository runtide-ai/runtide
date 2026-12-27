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

#[tokio::test]
async fn api_key_auth_facts_drive_removed_membership_disabled_principal_and_archive_gates() {
    let harness = OidcHarness::new(true).await;
    let store = &harness.context.store;
    let router = &harness.router;
    let admin_key = harness.context.admin_key.clone();
    let workspace_id = harness.context.workspace_id.clone();

    let developer = create_human_member(
        store,
        &workspace_id,
        &harness.issuer,
        "facts-developer",
        "Facts Developer",
        "developer",
    )
    .await;
    let (status, issued) = send(
        router,
        "POST",
        &format!("/v1/runtide/admin/principals/{developer}/api_keys"),
        Auth::ApiKey(&admin_key),
        Some(json!({"scopes": ["workspace_read", "workspace_write"]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{issued}");
    let bound_key = issued["key"].as_str().expect("bound API key").to_owned();

    let auth = store
        .authenticate_api_key(&bound_key)
        .await
        .expect("authenticate bound key")
        .expect("bound key row");
    assert_eq!(auth.subject.principal_id, developer);
    assert_eq!(auth.subject.kind, "user");
    assert!(auth.subject.user_id.is_some());
    assert!(auth.subject.active_human_member);
    assert!(auth.subject.principal_workspace_matched);
    assert!(!auth.workspace_archived);

    let (status, listed) = send(
        router,
        "GET",
        "/v1/sessions",
        Auth::ApiKey(&bound_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");

    let viewer = create_human_member(
        store,
        &workspace_id,
        &harness.issuer,
        "facts-viewer",
        "Facts Viewer",
        "viewer",
    )
    .await;
    let (status, viewer_issued) = send(
        router,
        "POST",
        &format!("/v1/runtide/admin/principals/{viewer}/api_keys"),
        Auth::ApiKey(&admin_key),
        Some(json!({"scopes": ["workspace_read"]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{viewer_issued}");
    let viewer_key = viewer_issued["key"]
        .as_str()
        .expect("viewer API key")
        .to_owned();
    let (status, viewer_listed) = send(
        router,
        "GET",
        "/v1/sessions",
        Auth::ApiKey(&viewer_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{viewer_listed}");
    let (status, denied_write) = send(
        router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&viewer_key),
        Some(json!({"name": "facts-agent", "model": "claude-sonnet-4-6"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied_write}");
    assert_eq!(denied_write["error"]["type"], "permission_error");
    assert_eq!(
        denied_write["error"]["message"],
        "credential role does not allow this operation"
    );

    // Removing only the membership keeps the key and principal active, so the
    // authentication facts carry an inactive human membership that request
    // authorization rejects with the prior error contract.
    sqlx::query(
        "UPDATE workspace_memberships SET removed_at = now() \
         WHERE workspace_id = $1 AND principal_id = $2",
    )
    .bind(&workspace_id)
    .bind(&developer)
    .execute(store.pool())
    .await
    .expect("remove membership");
    let removed_auth = store
        .authenticate_api_key(&bound_key)
        .await
        .expect("authenticate removed-member key")
        .expect("removed-member key row");
    assert!(!removed_auth.subject.active_human_member);
    let (status, removed_body) = send(
        router,
        "GET",
        "/v1/sessions",
        Auth::ApiKey(&bound_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{removed_body}");
    assert_eq!(removed_body["error"]["type"], "permission_error");
    assert_eq!(
        removed_body["error"]["message"],
        "workspace membership is not active"
    );

    sqlx::query(
        "UPDATE workspace_memberships SET removed_at = NULL \
         WHERE workspace_id = $1 AND principal_id = $2",
    )
    .bind(&workspace_id)
    .bind(&developer)
    .execute(store.pool())
    .await
    .expect("restore membership");
    sqlx::query("UPDATE principals SET disabled_at = now() WHERE workspace_id = $1 AND id = $2")
        .bind(&workspace_id)
        .bind(&developer)
        .execute(store.pool())
        .await
        .expect("disable principal");
    assert!(
        store
            .authenticate_api_key(&bound_key)
            .await
            .expect("authenticate disabled-principal key")
            .is_none()
    );
    let (status, disabled_body) = send(
        router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&bound_key),
        Some(json!({"name": "facts-agent", "model": "claude-sonnet-4-6"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{disabled_body}");
    assert_eq!(disabled_body["error"]["type"], "authentication_error");

    // Archiving the Workspace is reported by the same authentication query and
    // still gates data routes before request authorization runs.
    let (status, archived) = send(
        router,
        "POST",
        "/v1/runtide/admin/workspaces/archive",
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    let admin_auth = store
        .authenticate_api_key(&admin_key)
        .await
        .expect("authenticate admin key")
        .expect("admin key row");
    assert!(admin_auth.workspace_archived);
    assert_eq!(admin_auth.subject.kind, "service_account");
    assert!(!admin_auth.subject.active_human_member);
    let (status, archived_body) = send(
        router,
        "GET",
        "/v1/sessions",
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_coded(
        status,
        &archived_body,
        StatusCode::FORBIDDEN,
        "workspace_archived",
    );

    harness.stop().await;
}
