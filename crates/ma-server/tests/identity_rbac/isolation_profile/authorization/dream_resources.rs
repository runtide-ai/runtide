// SPDX-License-Identifier: Apache-2.0

//! Dream list/get/cancel/archive authorization matrix, grants, pagination,
//! grant revocation, raw-path regression, and structured audit tests.

use axum::http::StatusCode;
use ma_domain::authorization::IsolationProfile;
use serde_json::json;

use super::matrix::{expect_error, expect_ok};
use super::support::{
    BREAK_GLASS, EDITOR, Fixture, MANAGER, OPERATOR, VIEWER, active_grants, audit_rows,
    collect_paged, create_dream, create_memory_store, fixture, revoke_grants, set_grant,
};
use crate::common::{Auth, send};

async fn send_with_break_glass(
    router: &axum::Router,
    method: &str,
    uri: &str,
    key: &str,
    body: Option<serde_json::Value>,
    status: StatusCode,
) -> serde_json::Value {
    let (actual, response) = send(router, method, uri, Auth::ApiKey(key), body, BREAK_GLASS).await;
    assert_eq!(actual, status, "{method} {uri}: {response}");
    response
}

async fn assert_owner_baseline(fixture: &Fixture, profile: IsolationProfile) {
    let router = &fixture.router;
    let shared = profile == IsolationProfile::WorkspaceShared;
    let store = create_memory_store(router, &fixture.owner.key, "dream-input").await;
    let null_store = create_memory_store(router, &fixture.service_key, "null-dream-input").await;
    let dream = create_dream(router, &fixture.owner.key, &store).await;
    let peer_store = create_memory_store(router, &fixture.peer.key, "peer-dream-input").await;
    let peer_dream = create_dream(router, &fixture.peer.key, &peer_store).await;
    let null_dream = create_dream(router, &fixture.service_key, &null_store).await;

    expect_ok(
        router,
        "GET",
        &format!("/v1/dreams/{dream}"),
        &fixture.owner.key,
        None,
    )
    .await;
    let dreams = collect_paged(router, &fixture.owner.key, "/v1/dreams", 2).await;
    let unique: std::collections::HashSet<_> = dreams.iter().collect();
    assert_eq!(
        unique.len(),
        dreams.len(),
        "cursor pages must not duplicate rows"
    );
    assert!(dreams.contains(&dream));
    assert!(dreams.contains(&null_dream));
    assert_eq!(
        dreams.contains(&peer_dream),
        shared,
        "peer dream list visibility"
    );

    // Non-owner without grant: shared follows RBAC; owner-scoped returns 404.
    let expected = if shared {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    };
    for (method, uri) in [
        ("GET", format!("/v1/dreams/{dream}")),
        ("POST", format!("/v1/dreams/{dream}/cancel")),
        ("POST", format!("/v1/dreams/{dream}/archive")),
    ] {
        let (status, body) = send(
            router,
            method,
            &uri,
            Auth::ApiKey(&fixture.peer.key),
            None,
            &[],
        )
        .await;
        assert_eq!(status, expected, "{method} {uri}: {body}");
        if !shared {
            assert_eq!(body["error"]["type"], "not_found_error", "{uri}: {body}");
        }
    }

    // Owner-null dreams are workspace-visible; peers can cancel under RBAC.
    for key in [&fixture.peer.key, &fixture.service_key] {
        expect_ok(
            router,
            "GET",
            &format!("/v1/dreams/{null_dream}"),
            key,
            None,
        )
        .await;
    }
    if shared {
        expect_ok(
            router,
            "GET",
            &format!("/v1/dreams/{dream}"),
            &fixture.service_key,
            None,
        )
        .await;
    } else {
        expect_error(
            router,
            "GET",
            &format!("/v1/dreams/{dream}"),
            &fixture.service_key,
            None,
            StatusCode::NOT_FOUND,
            "not_found_error",
        )
        .await;
    }
}

async fn assert_grants_and_admin(fixture: &Fixture, profile: IsolationProfile) {
    let router = &fixture.router;
    let ws = &fixture.context.workspace_id;
    let shared = profile == IsolationProfile::WorkspaceShared;
    let strict = profile == IsolationProfile::OwnerScopedStrict;
    let store = create_memory_store(router, &fixture.owner.key, "grant-dream-input").await;
    let dream_view = create_dream(router, &fixture.owner.key, &store).await;
    set_grant(
        &fixture.context.store,
        ws,
        "dream",
        &dream_view,
        "principal",
        &fixture.peer.principal_id,
        VIEWER,
    )
    .await;
    if shared {
        expect_ok(
            router,
            "GET",
            &format!("/v1/dreams/{dream_view}"),
            &fixture.peer.key,
            None,
        )
        .await;
        expect_ok(
            router,
            "POST",
            &format!("/v1/dreams/{dream_view}/cancel"),
            &fixture.peer.key,
            None,
        )
        .await;
        return;
    }

    // Viewer grant: view works; use (cancel) and edit (archive) are visibly denied.
    expect_ok(
        router,
        "GET",
        &format!("/v1/dreams/{dream_view}"),
        &fixture.peer.key,
        None,
    )
    .await;
    expect_error(
        router,
        "POST",
        &format!("/v1/dreams/{dream_view}/cancel"),
        &fixture.peer.key,
        None,
        StatusCode::FORBIDDEN,
        "permission_error",
    )
    .await;
    expect_error(
        router,
        "POST",
        &format!("/v1/dreams/{dream_view}/archive"),
        &fixture.peer.key,
        None,
        StatusCode::FORBIDDEN,
        "permission_error",
    )
    .await;

    // Operator grant: cancel (use) works; archive remains denied.
    let dream_use = create_dream(router, &fixture.owner.key, &store).await;
    set_grant(
        &fixture.context.store,
        ws,
        "dream",
        &dream_use,
        "principal",
        &fixture.peer.principal_id,
        OPERATOR,
    )
    .await;
    let (status, canceled) = send(
        router,
        "POST",
        &format!("/v1/dreams/{dream_use}/cancel"),
        Auth::ApiKey(&fixture.peer.key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{canceled}");
    assert_eq!(canceled["status"], "canceled");
    expect_error(
        router,
        "POST",
        &format!("/v1/dreams/{dream_use}/archive"),
        &fixture.peer.key,
        None,
        StatusCode::FORBIDDEN,
        "permission_error",
    )
    .await;

    // Editor grant: archive (edit) works and revokes active grants.
    let dream_edit = create_dream(router, &fixture.owner.key, &store).await;
    expect_ok(
        router,
        "POST",
        &format!("/v1/dreams/{dream_edit}/cancel"),
        &fixture.owner.key,
        None,
    )
    .await;
    set_grant(
        &fixture.context.store,
        ws,
        "dream",
        &dream_edit,
        "principal",
        &fixture.peer.principal_id,
        EDITOR,
    )
    .await;
    let (status, archived) = send(
        router,
        "POST",
        &format!("/v1/dreams/{dream_edit}/archive"),
        Auth::ApiKey(&fixture.peer.key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    assert!(archived["archived_at"].is_string(), "{archived}");
    assert_eq!(
        active_grants(&fixture.context.store, ws, "dream", &dream_edit).await,
        0,
        "archiving a dream must revoke active grants"
    );

    // Manager grant: cancel + archive succeed.
    let dream_manager = create_dream(router, &fixture.owner.key, &store).await;
    set_grant(
        &fixture.context.store,
        ws,
        "dream",
        &dream_manager,
        "principal",
        &fixture.peer.principal_id,
        MANAGER,
    )
    .await;
    expect_ok(
        router,
        "POST",
        &format!("/v1/dreams/{dream_manager}/cancel"),
        &fixture.peer.key,
        None,
    )
    .await;
    expect_ok(
        router,
        "POST",
        &format!("/v1/dreams/{dream_manager}/archive"),
        &fixture.peer.key,
        None,
    )
    .await;

    // workspace_members grants: human members only, ignored in strict.
    let dream_members = create_dream(router, &fixture.owner.key, &store).await;
    set_grant(
        &fixture.context.store,
        ws,
        "dream",
        &dream_members,
        "workspace_members",
        ws,
        VIEWER,
    )
    .await;
    let expected_member = if strict {
        StatusCode::NOT_FOUND
    } else {
        StatusCode::OK
    };
    let (status, body) = send(
        router,
        "GET",
        &format!("/v1/dreams/{dream_members}"),
        Auth::ApiKey(&fixture.peer.key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, expected_member, "workspace_members human: {body}");
    let (status, body) = send(
        router,
        "GET",
        &format!("/v1/dreams/{dream_members}"),
        Auth::ApiKey(&fixture.service_key),
        None,
        &[],
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "workspace_members service: {body}"
    );
    revoke_grants(&fixture.context.store, ws, "dream", &dream_members).await;

    // Admin override and strict break-glass.
    let admin_status = if strict {
        StatusCode::NOT_FOUND
    } else {
        StatusCode::OK
    };
    let (status, body) = send(
        router,
        "GET",
        &format!("/v1/dreams/{dream_view}"),
        Auth::ApiKey(&fixture.admin.key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, admin_status, "admin dream view: {body}");
    if strict {
        let (status, body) = send(
            router,
            "GET",
            &format!("/v1/dreams/{dream_view}"),
            Auth::ApiKey(&fixture.admin.key),
            None,
            &[
                ("x-runtide-break-glass", "true"),
                ("x-runtide-break-glass-reason", "   "),
            ],
        )
        .await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "blank break-glass reason: {body}"
        );
        send_with_break_glass(
            router,
            "GET",
            &format!("/v1/dreams/{dream_view}"),
            &fixture.admin.key,
            None,
            StatusCode::OK,
        )
        .await;
        let canceled = send_with_break_glass(
            router,
            "POST",
            &format!("/v1/dreams/{dream_view}/cancel"),
            &fixture.admin.key,
            None,
            StatusCode::OK,
        )
        .await;
        assert_eq!(canceled["status"], "canceled");
    } else {
        let canceled = expect_ok(
            router,
            "POST",
            &format!("/v1/dreams/{dream_view}/cancel"),
            &fixture.admin.key,
            None,
        )
        .await;
        assert_eq!(canceled["status"], "canceled");
    }
}

async fn assert_viewer_owner_rbac_denied(fixture: &Fixture) {
    let router = &fixture.router;
    let store = create_memory_store(router, &fixture.owner.key, "viewer-dream-input").await;
    let dream = create_dream(router, &fixture.owner.key, &store).await;
    sqlx::query(
        "UPDATE dreams SET owner_subject_type = 'principal', owner_subject_id = $3 \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&fixture.context.workspace_id)
    .bind(&dream)
    .bind(&fixture.viewer.principal_id)
    .execute(fixture.context.store.pool())
    .await
    .expect("reassign dream owner");
    expect_ok(
        router,
        "GET",
        &format!("/v1/dreams/{dream}"),
        &fixture.viewer.key,
        None,
    )
    .await;
    expect_error(
        router,
        "POST",
        &format!("/v1/dreams/{dream}/cancel"),
        &fixture.viewer.key,
        None,
        StatusCode::FORBIDDEN,
        "permission_error",
    )
    .await;
}

#[tokio::test]
async fn dream_authorization_matrix_across_profiles() {
    for profile in IsolationProfile::ALL {
        let fixture = fixture(profile).await;
        assert_owner_baseline(&fixture, profile).await;
        assert_grants_and_admin(&fixture, profile).await;
        assert_viewer_owner_rbac_denied(&fixture).await;
    }
}

#[tokio::test]
async fn dream_authorization_audit_cross_workspace_and_raw_paths() {
    let fixture = fixture(IsolationProfile::OwnerScoped).await;
    let ws = fixture.context.workspace_id.clone();
    let router = &fixture.router;
    let store = create_memory_store(router, &fixture.owner.key, "audit-dream-input").await;
    let dream = create_dream(router, &fixture.owner.key, &store).await;

    // Raw background/executor paths keep working regardless of profile.
    let raw = fixture
        .context
        .store
        .get_dream(&ws, &dream)
        .await
        .expect("raw dream");
    assert_eq!(raw.id, dream);
    assert!(
        fixture
            .context
            .store
            .list_dreams(&ws, &Default::default(), 50)
            .await
            .expect("raw dream list")
            .iter()
            .any(|row| row.id == dream)
    );
    assert!(
        fixture
            .context
            .store
            .get_memory_store(&ws, &store)
            .await
            .is_ok()
    );
    assert!(
        fixture
            .context
            .store
            .list_memories(&ws, &store, None, None, 50)
            .await
            .is_ok()
    );

    let other = crate::common::TestContext::connect(crate::common::SetupOptions::new(
        true,
        4 * 1024 * 1024,
    ))
    .await;
    let other_router = super::support::router_for(&other, IsolationProfile::OwnerScoped);
    let (status, body) = send(
        &other_router,
        "GET",
        &format!("/v1/dreams/{dream}"),
        Auth::ApiKey(&other.admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

    // Owner self-read and invisible 404 probes are not audited.
    expect_ok(
        router,
        "GET",
        &format!("/v1/dreams/{dream}"),
        &fixture.owner.key,
        None,
    )
    .await;
    assert!(
        audit_rows(&fixture.context.store, &ws, "dream.view", Some(&dream))
            .await
            .is_empty()
    );
    expect_error(
        router,
        "GET",
        &format!("/v1/dreams/{dream}"),
        &fixture.peer.key,
        None,
        StatusCode::NOT_FOUND,
        "not_found_error",
    )
    .await;
    assert!(
        audit_rows(&fixture.context.store, &ws, "dream.view", Some(&dream))
            .await
            .is_empty()
    );

    // Grant allow and visible deny audits.
    set_grant(
        &fixture.context.store,
        &ws,
        "dream",
        &dream,
        "principal",
        &fixture.peer.principal_id,
        VIEWER,
    )
    .await;
    expect_ok(
        router,
        "GET",
        &format!("/v1/dreams/{dream}"),
        &fixture.peer.key,
        None,
    )
    .await;
    let rows = audit_rows(&fixture.context.store, &ws, "dream.view", Some(&dream)).await;
    let grant_row = rows
        .iter()
        .find(|row| row.principal_id.as_deref() == Some(fixture.peer.principal_id.as_str()))
        .expect("grant audit");
    assert_eq!(grant_row.outcome, "allow");
    assert_eq!(grant_row.reason.as_deref(), Some("grant"));
    assert_eq!(grant_row.resource_type.as_deref(), Some("dream"));
    expect_error(
        router,
        "POST",
        &format!("/v1/dreams/{dream}/cancel"),
        &fixture.peer.key,
        None,
        StatusCode::FORBIDDEN,
        "permission_error",
    )
    .await;
    let rows = audit_rows(&fixture.context.store, &ws, "dream.use", Some(&dream)).await;
    assert_eq!(rows.len(), 1, "visible deny audit: {rows:?}");
    assert_eq!(rows[0].outcome, "deny");
    assert_eq!(rows[0].reason.as_deref(), Some("grant"));

    // Admin override point and list audits.
    expect_ok(
        router,
        "GET",
        &format!("/v1/dreams/{dream}"),
        &fixture.admin.key,
        None,
    )
    .await;
    let rows = audit_rows(&fixture.context.store, &ws, "dream.view", Some(&dream)).await;
    assert!(
        rows.iter()
            .any(|row| row.reason.as_deref() == Some("admin_override"))
    );
    expect_ok(
        router,
        "GET",
        "/v1/dreams?limit=2",
        &fixture.admin.key,
        None,
    )
    .await;
    let list_rows = audit_rows(&fixture.context.store, &ws, "dream.list", None).await;
    assert_eq!(list_rows.len(), 1, "admin list audited once: {list_rows:?}");
    assert_eq!(
        list_rows[0]
            .details
            .as_ref()
            .and_then(|d| d.get("operation")),
        Some(&json!("list"))
    );
}
