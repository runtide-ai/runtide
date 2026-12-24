// SPDX-License-Identifier: Apache-2.0

//! Owner-only Workspace archive endpoint and archived Workspace access-gate
//! matrix coverage.

use axum::http::StatusCode;
use serde_json::{Value, json};

use super::{OidcHarness, assert_coded};
use crate::common::{Auth, create_human_member, send};

const ARCHIVE_PATH: &str = "/v1/runtide/admin/workspaces/archive";

async fn create_invitation(router: &axum::Router, key: &str, role: &str) -> (String, String) {
    let (status, issued) = send(
        router,
        "POST",
        "/v1/runtide/admin/invitations",
        Auth::ApiKey(key),
        Some(json!({"role": role})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{issued}");
    (
        issued["id"].as_str().expect("invitation id").to_owned(),
        issued["token"]
            .as_str()
            .expect("invitation token")
            .to_owned(),
    )
}

async fn lookup_state(
    router: &axum::Router,
    token: &str,
    token_owner: &str,
) -> (StatusCode, Value) {
    send(
        router,
        "POST",
        "/v1/runtide/invitations/lookup",
        Auth::Bearer(token_owner),
        Some(json!({"token": token})),
        &[],
    )
    .await
}

async fn accept_invitation(
    router: &axum::Router,
    token: &str,
    token_owner: &str,
) -> (StatusCode, Value) {
    send(
        router,
        "POST",
        "/v1/runtide/invitations/accept",
        Auth::Bearer(token_owner),
        Some(json!({"token": token})),
        &[],
    )
    .await
}

#[tokio::test]
async fn archive_endpoint_is_owner_only_audited_and_not_repeatable() {
    let harness = OidcHarness::new(true).await;
    let router = &harness.router;
    let store = &harness.context.store;
    let admin_key = harness.context.admin_key.clone();
    let workspace_id = harness.context.workspace_id.clone();
    let selector = [("x-runtide-workspace-id", workspace_id.as_str())];

    let owner_principal = create_human_member(
        store,
        &workspace_id,
        &harness.issuer,
        "arch-owner",
        "Archive Owner",
        "owner",
    )
    .await;
    for (subject, display, role) in [
        ("arch-admin", "Archive Admin", "admin"),
        ("arch-developer", "Archive Developer", "developer"),
        ("arch-viewer", "Archive Viewer", "viewer"),
    ] {
        create_human_member(
            store,
            &workspace_id,
            &harness.issuer,
            subject,
            display,
            role,
        )
        .await;
    }
    let owner_token = harness.token("arch-owner", "Archive Owner");
    let admin_token = harness.token("arch-admin", "Archive Admin");
    let developer_token = harness.token("arch-developer", "Archive Developer");
    let viewer_token = harness.token("arch-viewer", "Archive Viewer");

    // A workspace API key whose principal has the admin role but not owner is
    // rejected on the archive route by both RBAC middleware and handler.
    let (status, admin_key_issued) = send(
        router,
        "POST",
        "/v1/runtide/admin/api_keys",
        Auth::ApiKey(&admin_key),
        Some(json!({"scopes": ["workspace_read", "workspace_write", "workspace_admin"]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{admin_key_issued}");
    let admin_role_key = admin_key_issued["key"]
        .as_str()
        .expect("api key")
        .to_owned();
    for (label, auth_token, bearer) in [
        ("human admin", admin_token.as_str(), true),
        ("human developer", developer_token.as_str(), true),
        ("human viewer", viewer_token.as_str(), true),
        ("admin-role API key", admin_role_key.as_str(), false),
    ] {
        let (status, body) = if bearer {
            send(
                router,
                "POST",
                ARCHIVE_PATH,
                Auth::Bearer(auth_token),
                None,
                &selector,
            )
            .await
        } else {
            send(
                router,
                "POST",
                ARCHIVE_PATH,
                Auth::ApiKey(auth_token),
                None,
                &[],
            )
            .await
        };
        assert_eq!(status, StatusCode::FORBIDDEN, "{label}: {body}");
    }

    // A developer API key (no workspace_admin scope) is also rejected.
    let (status, developer_key_issued) = send(
        router,
        "POST",
        "/v1/runtide/admin/api_keys",
        Auth::ApiKey(&admin_key),
        Some(json!({"scopes": ["workspace_read", "workspace_write"]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{developer_key_issued}");
    let developer_key = developer_key_issued["key"]
        .as_str()
        .expect("key")
        .to_owned();
    let (status, body) = send(
        router,
        "POST",
        ARCHIVE_PATH,
        Auth::ApiKey(&developer_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");

    let before = store.get_workspace(&workspace_id).await.expect("workspace");
    assert!(before.archived_at.is_none());

    // Owner human archives the current Workspace; response is the existing
    // workspace projection with archived_at and exactly one audit record.
    let (status, archived) = send(
        router,
        "POST",
        ARCHIVE_PATH,
        Auth::Bearer(&owner_token),
        None,
        &selector,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    assert_eq!(archived["type"], "workspace");
    assert_eq!(archived["id"], workspace_id.as_str());
    assert_eq!(archived["name"], before.name);
    let archived_at = archived["archived_at"]
        .as_str()
        .expect("archived_at timestamp")
        .to_owned();
    let audit: (i64, Option<String>) = sqlx::query_as(
        "SELECT count(*), min(actor) FROM audit_log \
         WHERE workspace_id = $1 AND action = 'workspace.archive'",
    )
    .bind(&workspace_id)
    .fetch_one(store.pool())
    .await
    .expect("archive audit");
    assert_eq!(audit.0, 1);
    assert_eq!(
        audit.1.as_deref(),
        Some(format!("oidc:{owner_principal}:{}", harness.issuer).as_str())
    );

    // Repeated archive requests return 403 workspace_archived and do not
    // rewrite archived_at or append another audit record.
    let (status, repeated) = send(
        router,
        "POST",
        ARCHIVE_PATH,
        Auth::Bearer(&owner_token),
        Some(json!({"ignored": true})),
        &selector,
    )
    .await;
    assert_coded(
        status,
        &repeated,
        StatusCode::FORBIDDEN,
        "workspace_archived",
    );
    let (status, repeated_key) = send(
        router,
        "POST",
        ARCHIVE_PATH,
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_coded(
        status,
        &repeated_key,
        StatusCode::FORBIDDEN,
        "workspace_archived",
    );
    assert!(
        store
            .archive_workspace(&workspace_id, "repeat")
            .await
            .is_err()
    );
    let after = store
        .get_workspace(&workspace_id)
        .await
        .expect("workspace after repeat");
    assert_eq!(
        after.archived_at.map(ma_api::format_timestamp),
        Some(archived_at)
    );
    let audit_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM audit_log \
         WHERE workspace_id = $1 AND action = 'workspace.archive'",
    )
    .bind(&workspace_id)
    .fetch_one(store.pool())
    .await
    .expect("archive audit count");
    assert_eq!(audit_count, 1);

    // Archived admin routes, including rename, reject with workspace_archived.
    for (method, path, body) in [
        ("GET", "/v1/runtide/admin/workspaces".to_owned(), None),
        (
            "PATCH",
            "/v1/runtide/admin/workspaces".to_owned(),
            Some(json!({"name": "renamed-after-archive"})),
        ),
        ("GET", "/v1/runtide/admin/members".to_owned(), None),
        ("GET", "/v1/runtide/admin/invitations".to_owned(), None),
        (
            "POST",
            "/v1/runtide/admin/invitations".to_owned(),
            Some(json!({"role": "developer"})),
        ),
        ("GET", "/v1/runtide/admin/api_keys".to_owned(), None),
    ] {
        let (status, human_archived) = send(
            router,
            method,
            &path,
            Auth::Bearer(&owner_token),
            body.clone(),
            &selector,
        )
        .await;
        assert_coded(
            status,
            &human_archived,
            StatusCode::FORBIDDEN,
            "workspace_archived",
        );
        let (status, key_archived) =
            send(router, method, &path, Auth::ApiKey(&admin_key), body, &[]).await;
        assert_coded(
            status,
            &key_archived,
            StatusCode::FORBIDDEN,
            "workspace_archived",
        );
    }
    let current = store.get_workspace(&workspace_id).await.expect("workspace");
    assert_eq!(current.name, before.name);

    harness.stop().await;
}

#[tokio::test]
async fn archived_workspace_access_and_invitation_precedence_matrix() {
    let harness = OidcHarness::new(true).await;
    let router = &harness.router;
    let store = &harness.context.store;
    let admin_key = harness.context.admin_key.clone();
    let workspace_id = harness.context.workspace_id.clone();
    let selector = [("x-runtide-workspace-id", workspace_id.as_str())];

    let owner_principal = create_human_member(
        store,
        &workspace_id,
        &harness.issuer,
        "gate-owner",
        "Gate Owner",
        "owner",
    )
    .await;
    let developer_principal = create_human_member(
        store,
        &workspace_id,
        &harness.issuer,
        "gate-developer",
        "Gate Developer",
        "developer",
    )
    .await;
    let owner_token = harness.token("gate-owner", "Gate Owner");
    let developer_token = harness.token("gate-developer", "Gate Developer");
    let nonmember_token = harness.token("gate-nonmember", "Gate Nonmember");
    let used_token_owner = harness.token("gate-used", "Gate Used");
    let fresh_token_owner = harness.token("gate-fresh", "Gate Fresh");

    // Create one invitation of each state before archive.
    let (pending_id, pending_token) = create_invitation(router, &admin_key, "developer").await;
    let (expired_id, expired_token) = create_invitation(router, &admin_key, "developer").await;
    sqlx::query(
        "UPDATE workspace_invitations SET expires_at = now() - interval '1 minute' WHERE id = $1",
    )
    .bind(&expired_id)
    .execute(store.pool())
    .await
    .expect("expire invitation");
    let (_, used_token) = create_invitation(router, &admin_key, "developer").await;
    let (status, accepted) = accept_invitation(router, &used_token, &used_token_owner).await;
    assert_eq!(status, StatusCode::OK, "{accepted}");
    let (revoked_id, revoked_token) = create_invitation(router, &admin_key, "developer").await;
    let (status, revoked) = send(
        router,
        "DELETE",
        &format!("/v1/runtide/admin/invitations/{revoked_id}"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{revoked}");

    // Archive through the owner API key (canonical owner service principal).
    let (status, archived) = send(
        router,
        "POST",
        ARCHIVE_PATH,
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    assert!(!archived["archived_at"].is_null());

    // Read-only exceptions for active human members only.
    let (status, list) = send(
        router,
        "GET",
        "/v1/runtide/workspaces",
        Auth::Bearer(&owner_token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{list}");
    assert!(
        list["data"]
            .as_array()
            .expect("workspace list")
            .iter()
            .any(|row| row["id"] == workspace_id.as_str() && !row["archived_at"].is_null())
    );
    let (status, context) = send(
        router,
        "GET",
        "/v1/runtide/context",
        Auth::Bearer(&owner_token),
        None,
        &selector,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{context}");
    assert_eq!(context["workspace"]["id"], workspace_id.as_str());
    assert!(!context["workspace"]["archived_at"].is_null());
    assert_eq!(context["capabilities"]["manage_members"], false);
    assert_eq!(context["capabilities"]["manage_workspace"], false);
    let (status, key_context) = send(
        router,
        "GET",
        "/v1/runtide/context",
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_coded(
        status,
        &key_context,
        StatusCode::FORBIDDEN,
        "workspace_archived",
    );

    // Non-members never learn archive state, on context or data/admin routes.
    let (status, body) = send(
        router,
        "GET",
        "/v1/runtide/context",
        Auth::Bearer(&nonmember_token),
        None,
        &selector,
    )
    .await;
    assert_coded(
        status,
        &body,
        StatusCode::FORBIDDEN,
        "workspace_not_accessible",
    );
    for path in ["/v1/agents", "/v1/runtide/admin/workspaces"] {
        let (status, body) = send(
            router,
            "GET",
            path,
            Auth::Bearer(&nonmember_token),
            None,
            &selector,
        )
        .await;
        assert_coded(
            status,
            &body,
            StatusCode::FORBIDDEN,
            "workspace_not_accessible",
        );
    }

    // Active human members and Workspace API keys are denied archived data/admin
    // routes; member removal is also denied without changing membership.
    let (status, body) = send(
        router,
        "GET",
        "/v1/agents",
        Auth::Bearer(&owner_token),
        None,
        &selector,
    )
    .await;
    assert_coded(status, &body, StatusCode::FORBIDDEN, "workspace_archived");
    let (status, body) = send(
        router,
        "GET",
        "/v1/agents",
        Auth::Bearer(&developer_token),
        None,
        &selector,
    )
    .await;
    assert_coded(status, &body, StatusCode::FORBIDDEN, "workspace_archived");
    let (status, body) = send(
        router,
        "GET",
        "/v1/agents",
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_coded(status, &body, StatusCode::FORBIDDEN, "workspace_archived");
    let (status, body) = send(
        router,
        "DELETE",
        &format!("/v1/runtide/admin/members/{developer_principal}"),
        Auth::Bearer(&owner_token),
        None,
        &selector,
    )
    .await;
    assert_coded(status, &body, StatusCode::FORBIDDEN, "workspace_archived");
    let removed_at: Option<time::OffsetDateTime> = sqlx::query_scalar(
        "SELECT removed_at FROM workspace_memberships \
         WHERE workspace_id = $1 AND principal_id = $2",
    )
    .bind(&workspace_id)
    .bind(&developer_principal)
    .fetch_one(store.pool())
    .await
    .expect("membership state");
    assert!(removed_at.is_none());

    // Invitation lookup/accept precedence: used/revoked/expired precede archive;
    // a valid pending token in an archived Workspace reports/accepts archived.
    let (status, lookup) = lookup_state(router, &pending_token, &fresh_token_owner).await;
    assert_eq!(status, StatusCode::OK, "{lookup}");
    assert_eq!(lookup["state"], "workspace_archived");
    let (status, body) = accept_invitation(router, &pending_token, &fresh_token_owner).await;
    assert_coded(status, &body, StatusCode::CONFLICT, "workspace_archived");

    let (status, lookup) = lookup_state(router, &expired_token, &fresh_token_owner).await;
    assert_eq!(status, StatusCode::OK, "{lookup}");
    assert_eq!(lookup["state"], "expired");
    let (status, body) = accept_invitation(router, &expired_token, &fresh_token_owner).await;
    assert_coded(
        status,
        &body,
        StatusCode::CONFLICT,
        "invitation_unavailable",
    );

    let (status, lookup) = lookup_state(router, &revoked_token, &fresh_token_owner).await;
    assert_eq!(status, StatusCode::OK, "{lookup}");
    assert_eq!(lookup["state"], "revoked");
    let (status, body) = accept_invitation(router, &revoked_token, &fresh_token_owner).await;
    assert_coded(
        status,
        &body,
        StatusCode::CONFLICT,
        "invitation_unavailable",
    );

    let (status, lookup) = lookup_state(router, &used_token, &fresh_token_owner).await;
    assert_eq!(status, StatusCode::OK, "{lookup}");
    assert_eq!(lookup["state"], "used");
    let (status, body) = accept_invitation(router, &used_token, &fresh_token_owner).await;
    assert_coded(
        status,
        &body,
        StatusCode::CONFLICT,
        "invitation_unavailable",
    );

    // Revoking a pending invitation on the archived Workspace is denied.
    let (status, body) = send(
        router,
        "DELETE",
        &format!("/v1/runtide/admin/invitations/{pending_id}"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_coded(status, &body, StatusCode::FORBIDDEN, "workspace_archived");

    // Owner membership/owner identity remained intact throughout.
    let owner_state: (Option<time::OffsetDateTime>, Option<time::OffsetDateTime>) = sqlx::query_as(
        "SELECT m.removed_at, p.disabled_at \
         FROM workspace_memberships m \
         JOIN principals p ON p.workspace_id = m.workspace_id AND p.id = m.principal_id \
         WHERE m.workspace_id = $1 AND m.principal_id = $2 AND p.kind = 'user'",
    )
    .bind(&workspace_id)
    .bind(&owner_principal)
    .fetch_one(store.pool())
    .await
    .expect("owner membership state");
    assert!(owner_state.0.is_none());
    assert!(owner_state.1.is_none());
    harness.stop().await;
}
