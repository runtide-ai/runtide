// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::time::Instant;

use axum::http::StatusCode;
use ma_domain::authorization::IsolationProfile;
use ma_domain::identity::Role;
use ma_runtime::isolation::IsolationGuard;
use ma_server::config::OidcConfig;
use ma_server::{OidcVerifier, build_router_with_oidc};

use super::matrix::{expect_error, expect_ok, seed};
use super::support::{
    VIEWER, active_grants, audit_rows, create_session, fixture, issue_principal_key, revoke_grants,
    router_for, set_grant, upload_file,
};
use crate::common::{Auth, SetupOptions, TestContext, create_human_member, send};

#[tokio::test]
async fn cross_workspace_removed_member_and_legacy_key_semantics() {
    let profile = IsolationProfile::OwnerScoped;
    let fixture = fixture(profile).await;
    let r = seed(&fixture).await;
    let other = TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let other_router = router_for(&other, profile);
    for uri in [
        format!("/v1/sessions/{}", r.s_read),
        format!("/v1/sessions/{}/events", r.s_read),
        format!("/v1/sessions/{}/resources", r.s_read),
        format!("/v1/files/{}", r.f_read),
        format!("/v1/files/{}/content", r.f_read),
    ] {
        let (status, body) = send(
            &other_router,
            "GET",
            &uri,
            Auth::ApiKey(&other.admin_key),
            None,
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{uri}: {body}");
    }
    // Removed member's old credential is rejected and no longer reaches shared resources.
    set_grant(
        &fixture.context.store,
        &fixture.context.workspace_id,
        "session",
        &r.s_read,
        "principal",
        &fixture.peer.principal_id,
        VIEWER,
    )
    .await;
    let (status, body) = send(
        &fixture.router,
        "GET",
        &format!("/v1/sessions/{}", r.s_read),
        Auth::ApiKey(&fixture.peer.key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, removed) = send(
        &fixture.router,
        "DELETE",
        &format!("/v1/runtide/admin/members/{}", fixture.peer.principal_id),
        Auth::ApiKey(&fixture.context.admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "remove member: {removed}");
    let (status, body) = send(
        &fixture.router,
        "GET",
        &format!("/v1/sessions/{}", r.s_read),
        Auth::ApiKey(&fixture.peer.key),
        None,
        &[],
    )
    .await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "removed member old key: {body}"
    );
    // Legacy/shared keys are canonical service principals: owner-null visible, no member subject.
    expect_ok(
        &fixture.router,
        "GET",
        &format!("/v1/sessions/{}", r.s_null),
        &fixture.context.admin_key,
        None,
    )
    .await;
    let (status, body) = send(
        &fixture.router,
        "GET",
        &format!("/v1/sessions/{}", r.s_read),
        Auth::ApiKey(&fixture.service_key),
        None,
        &[],
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "service key cannot see owned session: {body}"
    );
}

#[tokio::test]
async fn archive_and_delete_revoke_active_grants_in_the_mutation_transaction() {
    let fixture = fixture(IsolationProfile::OwnerScoped).await;
    let ws = fixture.context.workspace_id.clone();
    let session = create_session(
        &fixture.router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let file = upload_file(&fixture.router, &fixture.owner.key, "grants.txt").await;
    set_grant(
        &fixture.context.store,
        &ws,
        "session",
        &session,
        "principal",
        &fixture.peer.principal_id,
        VIEWER,
    )
    .await;
    set_grant(
        &fixture.context.store,
        &ws,
        "file",
        &file,
        "principal",
        &fixture.peer.principal_id,
        VIEWER,
    )
    .await;
    expect_ok(
        &fixture.router,
        "POST",
        &format!("/v1/sessions/{session}/archive"),
        &fixture.owner.key,
        None,
    )
    .await;
    assert_eq!(
        active_grants(&fixture.context.store, &ws, "session", &session).await,
        0
    );
    expect_ok(
        &fixture.router,
        "DELETE",
        &format!("/v1/files/{file}"),
        &fixture.owner.key,
        None,
    )
    .await;
    assert_eq!(
        active_grants(&fixture.context.store, &ws, "file", &file).await,
        0
    );
    let session2 = create_session(
        &fixture.router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    set_grant(
        &fixture.context.store,
        &ws,
        "session",
        &session2,
        "principal",
        &fixture.peer.principal_id,
        VIEWER,
    )
    .await;
    expect_ok(
        &fixture.router,
        "DELETE",
        &format!("/v1/sessions/{session2}"),
        &fixture.owner.key,
        None,
    )
    .await;
    assert_eq!(
        active_grants(&fixture.context.store, &ws, "session", &session2).await,
        0
    );
    // Revocation applies to the next point read without caching.
    let session3 = create_session(
        &fixture.router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    set_grant(
        &fixture.context.store,
        &ws,
        "session",
        &session3,
        "principal",
        &fixture.peer.principal_id,
        VIEWER,
    )
    .await;
    expect_ok(
        &fixture.router,
        "GET",
        &format!("/v1/sessions/{session3}"),
        &fixture.peer.key,
        None,
    )
    .await;
    revoke_grants(&fixture.context.store, &ws, "session", &session3).await;
    expect_error(
        &fixture.router,
        "GET",
        &format!("/v1/sessions/{session3}"),
        &fixture.peer.key,
        None,
        StatusCode::NOT_FOUND,
        "not_found_error",
    )
    .await;
    // Sanity: audit rows contain the structured allow/deny records from this fixture.
    assert!(
        !audit_rows(&fixture.context.store, &ws, "session.view", Some(&session3))
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn oidc_human_uses_workspace_principal_and_member_subject() {
    let fixture = fixture(IsolationProfile::OwnerScoped).await;
    let ws = fixture.context.workspace_id.clone();
    let issuer = format!(
        "https://issuer-{}.oidc-authz.test",
        uuid::Uuid::now_v7().simple()
    );
    let audience = "runtide-authz";
    let subject = format!("oidc-{}", uuid::Uuid::now_v7().simple());
    let principal_id = create_human_member(
        &fixture.context.store,
        &ws,
        &issuer,
        &subject,
        "OIDC Human",
        Role::Developer.as_str(),
    )
    .await;
    let key = issue_principal_key(&fixture.context, &principal_id, Role::Developer).await;
    let owned_session = create_session(
        &fixture.router,
        &key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let member_session = create_session(
        &fixture.router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    set_grant(
        &fixture.context.store,
        &ws,
        "session",
        &member_session,
        "workspace_members",
        &ws,
        VIEWER,
    )
    .await;
    let (jwks_uri, _hits, task) = crate::start_jwks_server("isolation-profile-key").await;
    let verifier = OidcVerifier::new(OidcConfig {
        issuer: issuer.clone(),
        audience: audience.to_owned(),
        jwks_uri,
        workspace_claim: "workspace_id".to_owned(),
        roles_claim: "roles".to_owned(),
        subject_claim: "sub".to_owned(),
    })
    .expect("oidc verifier");
    let mut state = fixture.context.state();
    state.isolation_guard = Arc::new(IsolationGuard::matched(
        IsolationProfile::OwnerScoped,
        Instant::now(),
    ));
    let router = build_router_with_oidc(state, Arc::new(verifier));
    let token = super::super::oidc_token(&issuer, audience, &subject);
    let headers = [("x-runtide-workspace-id", ws.as_str())];
    let (status, body) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{owned_session}"),
        Auth::Bearer(&token),
        None,
        &headers,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "OIDC owner read: {body}");
    let (status, body) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{member_session}"),
        Auth::Bearer(&token),
        None,
        &headers,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "OIDC workspace_members grant: {body}"
    );
    let (status, body) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{member_session}"),
        Auth::ApiKey(&fixture.service_key),
        None,
        &[],
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "service ignores members grant: {body}"
    );
    task.abort();
    let _ = task.await;
}
