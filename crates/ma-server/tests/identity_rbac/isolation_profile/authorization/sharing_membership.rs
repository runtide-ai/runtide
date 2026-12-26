// SPDX-License-Identifier: Apache-2.0

//! Orphaning and grant revocation when a member is removed or a service
//! principal is disabled, plus the administrator paths over orphaned resources.

use axum::http::StatusCode;
use ma_api::ids::{IdPrefix, new_id};
use ma_domain::authorization::IsolationProfile;
use ma_domain::identity::Role;
use serde_json::json;

use super::matrix::{expect_error, expect_ok};
use super::support::{
    VIEWER, active_grants, audit_rows, create_member, create_session, fixture, issue_principal_key,
};
use crate::common::{Auth, send};

fn principal_grant(grantee_id: &str, role_ref: &str) -> serde_json::Value {
    json!({
        "grantee_type": "principal",
        "grantee_id": grantee_id,
        "role_ref": role_ref
    })
}

async fn owner_of(fixture: &super::support::Fixture, resource_id: &str) -> Option<String> {
    sqlx::query_scalar("SELECT owner_subject_id FROM sessions WHERE workspace_id = $1 AND id = $2")
        .bind(&fixture.context.workspace_id)
        .bind(resource_id)
        .fetch_one(fixture.context.store.pool())
        .await
        .expect("owner attribution")
}

async fn remove_member(fixture: &super::support::Fixture, principal_id: &str) {
    expect_ok(
        &fixture.router,
        "DELETE",
        &format!("/v1/runtide/admin/members/{principal_id}"),
        &fixture.context.admin_key,
        None,
    )
    .await;
}

#[tokio::test]
async fn member_removal_orphans_owned_resources_and_revokes_grants() {
    let fixture = fixture(IsolationProfile::OwnerScoped).await;
    let workspace = fixture.context.workspace_id.clone();
    let orphan_owner = create_member(&fixture.context, "orphan-owner", Role::Developer).await;
    let orphan_owner_id = orphan_owner.principal_id;
    let orphan_key = orphan_owner.key;

    let orphaned = create_session(
        &fixture.router,
        &orphan_key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let still_orphaned = create_session(
        &fixture.router,
        &orphan_key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let mine = create_session(
        &fixture.router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let service_owned = create_session(
        &fixture.router,
        &fixture.service_key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    // The removed principal is both a resource owner and an active grantee.
    expect_ok(
        &fixture.router,
        "PUT",
        &format!("/v1/runtide/sessions/{mine}/shares"),
        &fixture.owner.key,
        Some(principal_grant(&orphan_owner_id, VIEWER)),
    )
    .await;
    expect_ok(
        &fixture.router,
        "PUT",
        &format!("/v1/runtide/sessions/{orphaned}/shares"),
        &orphan_key,
        Some(principal_grant(&fixture.viewer.principal_id, VIEWER)),
    )
    .await;

    remove_member(&fixture, &orphan_owner_id).await;

    assert_eq!(
        active_grants(&fixture.context.store, &workspace, "session", &mine).await,
        0,
        "grants on another resource held by the removed principal are revoked"
    );
    assert_eq!(
        active_grants(&fixture.context.store, &workspace, "session", &orphaned).await,
        0,
        "grants on the removed principal's own resources are revoked"
    );
    assert_eq!(
        owner_of(&fixture, &orphaned).await.as_deref(),
        Some(orphan_owner_id.as_str()),
        "orphaned resources keep their original owner pair"
    );
    let revoked = audit_rows(&fixture.context.store, &workspace, "grant.revoked", None).await;
    assert_eq!(revoked.len(), 2, "{revoked:?}");
    assert!(
        revoked
            .iter()
            .all(|row| row.reason.as_deref() == Some("authorization_revoked")
                && row.isolation_action.as_deref() == Some("grant.revoked")
                && row.outcome == "allow"),
        "{revoked:?}"
    );
    assert!(revoked.iter().any(|row| {
        row.details
            .as_ref()
            .is_some_and(|details| details["revocation_reason"] == "owner_removed")
    }));
    assert!(revoked.iter().any(|row| {
        row.details
            .as_ref()
            .is_some_and(|details| details["revocation_reason"] == "grantee_removed")
    }));

    // Ordinary members cannot see orphaned resources.
    let (status, body) = send(
        &fixture.router,
        "GET",
        &format!("/v1/sessions/{orphaned}"),
        Auth::ApiKey(&fixture.owner.key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    expect_error(
        &fixture.router,
        "GET",
        &format!("/v1/runtide/sessions/{orphaned}/shares"),
        &fixture.owner.key,
        None,
        StatusCode::NOT_FOUND,
        "not_found_error",
    )
    .await;
    // The removed credential is dead, independent of orphaning.
    let (status, _) = send(
        &fixture.router,
        "GET",
        &format!("/v1/sessions/{orphaned}"),
        Auth::ApiKey(&orphan_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    // Owner-null resources are untouched by member removal.
    let (status, _) = send(
        &fixture.router,
        "GET",
        &format!("/v1/sessions/{service_owned}"),
        Auth::ApiKey(&fixture.service_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // An administrator can inspect, transfer, and not claim an orphan.
    let view = expect_ok(
        &fixture.router,
        "GET",
        &format!("/v1/runtide/sessions/{orphaned}/shares"),
        &fixture.admin.key,
        None,
    )
    .await;
    assert_eq!(view["owner"]["subject_id"], orphan_owner_id);
    assert!(view["grants"].as_array().expect("grants").is_empty());
    assert_eq!(view["capabilities"]["claim"], false);
    expect_error(
        &fixture.router,
        "POST",
        &format!("/v1/runtide/sessions/{orphaned}/claim"),
        &fixture.admin.key,
        Some(json!({})),
        StatusCode::CONFLICT,
        "conflict_error",
    )
    .await;
    expect_ok(
        &fixture.router,
        "POST",
        &format!("/v1/runtide/sessions/{orphaned}/transfer"),
        &fixture.admin.key,
        Some(json!({"target_principal_id": fixture.peer.principal_id})),
    )
    .await;
    let (status, _) = send(
        &fixture.router,
        "GET",
        &format!("/v1/sessions/{orphaned}"),
        Auth::ApiKey(&fixture.peer.key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "transferee gains access");
    let audit = audit_rows(
        &fixture.context.store,
        &workspace,
        "owner.transferred",
        Some(&orphaned),
    )
    .await;
    assert_eq!(audit.len(), 1, "{audit:?}");
    assert_eq!(audit[0].reason.as_deref(), Some("admin_override"));

    // A newly created member never inherits the orphaned resource, and the
    // orphan keeps its removed owner pair.
    let successor = create_member(&fixture.context, "successor", Role::Developer).await;
    let (status, _) = send(
        &fixture.router,
        "GET",
        &format!("/v1/sessions/{still_orphaned}"),
        Auth::ApiKey(&successor.key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    expect_error(
        &fixture.router,
        "GET",
        &format!("/v1/runtide/sessions/{still_orphaned}/shares"),
        &successor.key,
        None,
        StatusCode::NOT_FOUND,
        "not_found_error",
    )
    .await;
    assert_eq!(
        owner_of(&fixture, &still_orphaned).await.as_deref(),
        Some(orphan_owner_id.as_str())
    );
}

#[tokio::test]
async fn disabling_a_service_principal_revokes_its_grants_and_owned_grants() {
    let fixture = fixture(IsolationProfile::OwnerScoped).await;
    let workspace = fixture.context.workspace_id.clone();
    let service_id = new_id(IdPrefix::Principal);
    sqlx::query(
        "INSERT INTO principals (id, organization_id, workspace_id, kind, display_name) \
         VALUES ($1, 'org_default', $2, 'service_account', 'delegated-service')",
    )
    .bind(&service_id)
    .bind(&workspace)
    .execute(fixture.context.store.pool())
    .await
    .expect("insert service principal");
    sqlx::query(
        "INSERT INTO principal_roles (principal_id, workspace_id, role) VALUES ($1, $2, 'developer')",
    )
    .bind(&service_id)
    .bind(&workspace)
    .execute(fixture.context.store.pool())
    .await
    .expect("grant service principal role");
    let service_key = issue_principal_key(&fixture.context, &service_id, Role::Developer).await;
    let mine = create_session(
        &fixture.router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let inherited = create_session(
        &fixture.router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    expect_ok(
        &fixture.router,
        "PUT",
        &format!("/v1/runtide/sessions/{mine}/shares"),
        &fixture.owner.key,
        Some(principal_grant(&service_id, VIEWER)),
    )
    .await;
    expect_ok(
        &fixture.router,
        "POST",
        &format!("/v1/runtide/sessions/{inherited}/transfer"),
        &fixture.owner.key,
        Some(json!({"target_principal_id": service_id})),
    )
    .await;
    expect_ok(
        &fixture.router,
        "PUT",
        &format!("/v1/runtide/sessions/{inherited}/shares"),
        &service_key,
        Some(principal_grant(&fixture.viewer.principal_id, VIEWER)),
    )
    .await;
    let (status, _) = send(
        &fixture.router,
        "GET",
        &format!("/v1/sessions/{mine}"),
        Auth::ApiKey(&service_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "grant grants access");

    expect_ok(
        &fixture.router,
        "DELETE",
        &format!("/v1/runtide/admin/principals/{service_id}"),
        &fixture.context.admin_key,
        None,
    )
    .await;

    assert_eq!(
        active_grants(&fixture.context.store, &workspace, "session", &mine).await,
        0
    );
    assert_eq!(
        active_grants(&fixture.context.store, &workspace, "session", &inherited).await,
        0
    );
    assert_eq!(
        owner_of(&fixture, &inherited).await.as_deref(),
        Some(service_id.as_str()),
        "disablement keeps the owner pair, leaving the resource orphaned"
    );
    let revoked = audit_rows(&fixture.context.store, &workspace, "grant.revoked", None).await;
    assert_eq!(revoked.len(), 2, "{revoked:?}");
    assert!(
        revoked
            .iter()
            .all(|row| row.reason.as_deref() == Some("authorization_revoked"))
    );

    let (status, _) = send(
        &fixture.router,
        "GET",
        &format!("/v1/sessions/{inherited}"),
        Auth::ApiKey(&fixture.viewer.key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "revoked grant access");
    let view = expect_ok(
        &fixture.router,
        "GET",
        &format!("/v1/runtide/sessions/{inherited}/shares"),
        &fixture.admin.key,
        None,
    )
    .await;
    assert_eq!(view["owner"]["subject_id"], service_id);
    expect_ok(
        &fixture.router,
        "POST",
        &format!("/v1/runtide/sessions/{inherited}/transfer"),
        &fixture.admin.key,
        Some(json!({"target_principal_id": fixture.peer.principal_id})),
    )
    .await;
}

#[tokio::test]
async fn archived_workspace_blocks_share_mutations() {
    let fixture = fixture(IsolationProfile::OwnerScoped).await;
    let session = create_session(
        &fixture.router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let extra = create_member(&fixture.context, "archivist", Role::Owner).await;
    expect_ok(
        &fixture.router,
        "POST",
        "/v1/runtide/admin/workspaces/archive",
        &fixture.context.admin_key,
        None,
    )
    .await;
    let response = expect_error(
        &fixture.router,
        "PUT",
        &format!("/v1/runtide/sessions/{session}/shares"),
        &fixture.owner.key,
        Some(principal_grant(&extra.principal_id, VIEWER)),
        StatusCode::FORBIDDEN,
        "permission_error",
    )
    .await;
    assert_eq!(
        response["error"]["details"]["error_code"], "workspace_archived",
        "{response}"
    );
    expect_error(
        &fixture.router,
        "POST",
        &format!("/v1/runtide/sessions/{session}/transfer"),
        &fixture.owner.key,
        Some(json!({"target_principal_id": extra.principal_id})),
        StatusCode::FORBIDDEN,
        "permission_error",
    )
    .await;
    expect_error(
        &fixture.router,
        "GET",
        &format!("/v1/runtide/sessions/{session}/shares"),
        &fixture.owner.key,
        None,
        StatusCode::FORBIDDEN,
        "permission_error",
    )
    .await;
}
