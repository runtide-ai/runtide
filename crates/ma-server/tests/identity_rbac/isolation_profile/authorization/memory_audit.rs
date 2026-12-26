// SPDX-License-Identifier: Apache-2.0

//! Memory authorization audit, cross-workspace, and removed-member tests.

use axum::http::StatusCode;
use ma_domain::authorization::IsolationProfile;
use serde_json::json;

use super::matrix::{expect, expect_error, expect_ok};
use super::support::{
    BREAK_GLASS, VIEWER, audit_rows, create_memory, create_memory_store, fixture, set_grant,
};
use crate::common::{Auth, send};

#[tokio::test]
async fn memory_authorization_audit_cross_workspace_and_removed_member() {
    let fixture = fixture(IsolationProfile::OwnerScoped).await;
    let ws = fixture.context.workspace_id.clone();
    let router = &fixture.router;
    let store = create_memory_store(router, &fixture.owner.key, "audit-store").await;
    let memory = create_memory(router, &fixture.owner.key, &store, "/audit.md", "audit").await;
    let other = crate::common::TestContext::connect(crate::common::SetupOptions::new(
        true,
        4 * 1024 * 1024,
    ))
    .await;
    let other_router = super::support::router_for(&other, IsolationProfile::OwnerScoped);
    for uri in [
        format!("/v1/memory_stores/{store}"),
        format!("/v1/memory_stores/{store}/memories/{memory}"),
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

    // Owner self-read and invisible 404 probes write no authorization audit.
    expect_ok(
        router,
        "GET",
        &format!("/v1/memory_stores/{store}"),
        &fixture.owner.key,
        None,
    )
    .await;
    assert!(
        audit_rows(
            &fixture.context.store,
            &ws,
            "memory_store.view",
            Some(&store)
        )
        .await
        .is_empty()
    );
    expect_error(
        router,
        "GET",
        &format!("/v1/memory_stores/{store}"),
        &fixture.peer.key,
        None,
        StatusCode::NOT_FOUND,
        "not_found_error",
    )
    .await;
    assert!(
        audit_rows(
            &fixture.context.store,
            &ws,
            "memory_store.view",
            Some(&store)
        )
        .await
        .is_empty()
    );

    // Grant allow and visible deny audits.
    set_grant(
        &fixture.context.store,
        &ws,
        "memory_store",
        &store,
        "principal",
        &fixture.peer.principal_id,
        VIEWER,
    )
    .await;
    expect_ok(
        router,
        "GET",
        &format!("/v1/memory_stores/{store}"),
        &fixture.peer.key,
        None,
    )
    .await;
    let rows = audit_rows(
        &fixture.context.store,
        &ws,
        "memory_store.view",
        Some(&store),
    )
    .await;
    let grant_row = rows
        .iter()
        .find(|row| row.principal_id.as_deref() == Some(fixture.peer.principal_id.as_str()))
        .expect("grant audit");
    assert_eq!(grant_row.outcome, "allow");
    assert_eq!(grant_row.reason.as_deref(), Some("grant"));
    assert_eq!(grant_row.resource_type.as_deref(), Some("memory_store"));
    expect_error(
        router,
        "POST",
        &format!("/v1/memory_stores/{store}"),
        &fixture.peer.key,
        Some(json!({"name": "denied"})),
        StatusCode::FORBIDDEN,
        "permission_error",
    )
    .await;
    let rows = audit_rows(
        &fixture.context.store,
        &ws,
        "memory_store.edit",
        Some(&store),
    )
    .await;
    assert_eq!(rows.len(), 1, "visible deny audit: {rows:?}");
    assert_eq!(rows[0].outcome, "deny");
    assert_eq!(rows[0].reason.as_deref(), Some("grant"));

    // Admin override point and list audits.
    expect_ok(
        router,
        "GET",
        &format!("/v1/memory_stores/{store}"),
        &fixture.admin.key,
        None,
    )
    .await;
    let rows = audit_rows(
        &fixture.context.store,
        &ws,
        "memory_store.view",
        Some(&store),
    )
    .await;
    let admin_row = rows
        .iter()
        .find(|row| row.reason.as_deref() == Some("admin_override"))
        .expect("admin override audit");
    assert_eq!(admin_row.isolation_action.as_deref(), Some("owner_view"));
    expect_ok(
        router,
        "GET",
        "/v1/memory_stores?limit=2",
        &fixture.admin.key,
        None,
    )
    .await;
    let list_rows = audit_rows(&fixture.context.store, &ws, "memory_store.list", None).await;
    assert_eq!(list_rows.len(), 1, "admin list audited once: {list_rows:?}");
    assert_eq!(
        list_rows[0]
            .details
            .as_ref()
            .and_then(|d| d.get("operation")),
        Some(&json!("list"))
    );

    // Removed member's old credential is rejected.
    let (status, removed) = send(
        router,
        "DELETE",
        &format!("/v1/runtide/admin/members/{}", fixture.peer.principal_id),
        Auth::ApiKey(&fixture.context.admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "remove member: {removed}");
    let (status, body) = send(
        router,
        "GET",
        &format!("/v1/memory_stores/{store}"),
        Auth::ApiKey(&fixture.peer.key),
        None,
        &[],
    )
    .await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "removed member key: {body}"
    );

    // Strict break-glass audit.
    let strict = super::support::fixture(IsolationProfile::OwnerScopedStrict).await;
    let strict_ws = strict.context.workspace_id.clone();
    let strict_store = create_memory_store(&strict.router, &strict.owner.key, "strict-store").await;
    let (status, body) = send(
        &strict.router,
        "GET",
        &format!("/v1/memory_stores/{strict_store}"),
        Auth::ApiKey(&strict.admin.key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    expect(
        &strict.router,
        "GET",
        &format!("/v1/memory_stores/{strict_store}"),
        &strict.admin.key,
        None,
        StatusCode::OK,
        BREAK_GLASS,
    )
    .await;
    let rows = audit_rows(
        &strict.context.store,
        &strict_ws,
        "memory_store.view",
        Some(&strict_store),
    )
    .await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].isolation_action.as_deref(), Some("break_glass"));
    assert_eq!(rows[0].reason.as_deref(), Some("break_glass"));
    assert_eq!(
        rows[0]
            .details
            .as_ref()
            .and_then(|d| d.get("break_glass_reason")),
        Some(&json!("incident-99"))
    );
}
