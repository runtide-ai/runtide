// SPDX-License-Identifier: Apache-2.0

//! Memory store, memory, and version authorization matrix, grants, list
//! filtering, grant revocation, and structured audit tests.

use axum::http::StatusCode;
use ma_domain::authorization::IsolationProfile;
use serde_json::json;

use super::matrix::{expect_error, expect_ok};
use super::support::{
    BREAK_GLASS, EDITOR, Fixture, MANAGER, OPERATOR, VIEWER, active_grants, collect_paged,
    create_memory, create_memory_store, fixture, revoke_grants, set_grant,
};
use crate::common::{Auth, send};

async fn get_memory_version(
    fixture: &Fixture,
    key: &str,
    store_id: &str,
    memory_id: &str,
) -> String {
    let (status, memory) = send(
        &fixture.router,
        "GET",
        &format!("/v1/memory_stores/{store_id}/memories/{memory_id}"),
        Auth::ApiKey(key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{memory}");
    memory["memory_version_id"]
        .as_str()
        .expect("version id")
        .to_owned()
}

async fn assert_owner_baseline(fixture: &Fixture, profile: IsolationProfile) {
    let router = &fixture.router;
    let store = create_memory_store(router, &fixture.owner.key, "owner-store").await;
    let peer_store = create_memory_store(router, &fixture.peer.key, "peer-store").await;
    let null_store = create_memory_store(router, &fixture.service_key, "null-store").await;
    let memory = create_memory(router, &fixture.owner.key, &store, "/notes/a.md", "alpha").await;
    let version = get_memory_version(fixture, &fixture.owner.key, &store, &memory).await;

    expect_ok(
        router,
        "GET",
        &format!("/v1/memory_stores/{store}"),
        &fixture.owner.key,
        None,
    )
    .await;
    expect_ok(
        router,
        "GET",
        &format!("/v1/memory_stores/{store}/memories"),
        &fixture.owner.key,
        None,
    )
    .await;
    expect_ok(
        router,
        "GET",
        &format!("/v1/memory_stores/{store}/memories/{memory}"),
        &fixture.owner.key,
        None,
    )
    .await;
    expect_ok(
        router,
        "GET",
        &format!("/v1/memory_stores/{store}/memory_versions"),
        &fixture.owner.key,
        None,
    )
    .await;
    expect_ok(
        router,
        "GET",
        &format!("/v1/memory_stores/{store}/memory_versions/{version}"),
        &fixture.owner.key,
        None,
    )
    .await;

    let stores = collect_paged(router, &fixture.owner.key, "/v1/memory_stores", 2).await;
    let unique: std::collections::HashSet<_> = stores.iter().collect();
    assert_eq!(
        unique.len(),
        stores.len(),
        "cursor pages must not duplicate rows"
    );
    assert!(stores.contains(&store));
    assert!(stores.contains(&null_store));
    assert_eq!(
        stores.contains(&peer_store),
        profile == IsolationProfile::WorkspaceShared,
        "peer store list visibility"
    );

    // Peer without a grant: shared profile follows Workspace RBAC; owner-scoped
    // profiles return the invisible-resource 404 on every memory path.
    let shared = profile == IsolationProfile::WorkspaceShared;
    let expected = if shared {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    };
    for uri in [
        format!("/v1/memory_stores/{store}"),
        format!("/v1/memory_stores/{store}/memories"),
        format!("/v1/memory_stores/{store}/memories/{memory}"),
        format!("/v1/memory_stores/{store}/memory_versions"),
        format!("/v1/memory_stores/{store}/memory_versions/{version}"),
    ] {
        let (status, body) = send(
            router,
            "GET",
            &uri,
            Auth::ApiKey(&fixture.peer.key),
            None,
            &[],
        )
        .await;
        assert_eq!(status, expected, "peer {uri}: {body}");
        if !shared {
            assert_eq!(body["error"]["type"], "not_found_error", "{uri}: {body}");
        }
    }
    for (method, uri, body) in [
        (
            "POST",
            format!("/v1/memory_stores/{store}"),
            Some(json!({"name": "peer-edit"})),
        ),
        (
            "POST",
            format!("/v1/memory_stores/{store}/memories"),
            Some(json!({"path": "/peer.md", "content": "no"})),
        ),
        (
            "POST",
            format!("/v1/memory_stores/{store}/memories/{memory}"),
            Some(json!({"content": "no"})),
        ),
        (
            "POST",
            format!("/v1/memory_stores/{store}/memory_versions/{version}/redact"),
            None,
        ),
        (
            "DELETE",
            format!("/v1/memory_stores/{store}/memories/{memory}"),
            None,
        ),
        ("POST", format!("/v1/memory_stores/{store}/archive"), None),
        ("DELETE", format!("/v1/memory_stores/{store}"), None),
    ] {
        let status = if shared {
            StatusCode::OK
        } else {
            StatusCode::NOT_FOUND
        };
        let (actual, response) = send(
            router,
            method,
            &uri,
            Auth::ApiKey(&fixture.peer.key),
            body,
            &[],
        )
        .await;
        assert_eq!(actual, status, "{method} {uri}: {response}");
        if !shared {
            assert_eq!(
                response["error"]["type"], "not_found_error",
                "{uri}: {response}"
            );
        }
    }

    // Owner-null stores are workspace-visible under RBAC for every member and service key.
    for key in [&fixture.peer.key, &fixture.service_key] {
        expect_ok(
            router,
            "GET",
            &format!("/v1/memory_stores/{null_store}"),
            key,
            None,
        )
        .await;
        expect_ok(
            router,
            "GET",
            &format!("/v1/memory_stores/{null_store}/memories"),
            key,
            None,
        )
        .await;
    }
    // Service accounts see owned stores in shared mode and only owner-null or
    // explicitly granted stores in owner-scoped profiles.
    let service_target = if shared { &peer_store } else { &store };
    if shared {
        expect_ok(
            router,
            "GET",
            &format!("/v1/memory_stores/{service_target}"),
            &fixture.service_key,
            None,
        )
        .await;
    } else {
        expect_error(
            router,
            "GET",
            &format!("/v1/memory_stores/{service_target}"),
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

    let store_read = create_memory_store(router, &fixture.owner.key, "read-store").await;
    let memory = create_memory(router, &fixture.owner.key, &store_read, "/read.md", "read").await;
    let version = get_memory_version(fixture, &fixture.owner.key, &store_read, &memory).await;
    set_grant(
        &fixture.context.store,
        ws,
        "memory_store",
        &store_read,
        "principal",
        &fixture.peer.principal_id,
        VIEWER,
    )
    .await;

    if shared {
        expect_ok(
            router,
            "GET",
            &format!("/v1/memory_stores/{store_read}"),
            &fixture.peer.key,
            None,
        )
        .await;
        expect_ok(
            router,
            "POST",
            &format!("/v1/memory_stores/{store_read}"),
            &fixture.peer.key,
            Some(json!({"name": "shared-edit"})),
        )
        .await;
        return;
    }

    // Viewer grant: reads work through every memory path, writes are visibly denied.
    for uri in [
        format!("/v1/memory_stores/{store_read}"),
        format!("/v1/memory_stores/{store_read}/memories"),
        format!("/v1/memory_stores/{store_read}/memories/{memory}"),
        format!("/v1/memory_stores/{store_read}/memory_versions"),
        format!("/v1/memory_stores/{store_read}/memory_versions/{version}"),
    ] {
        expect_ok(router, "GET", &uri, &fixture.peer.key, None).await;
    }
    for (method, uri, body) in [
        (
            "POST",
            format!("/v1/memory_stores/{store_read}"),
            Some(json!({"name": "viewer-no"})),
        ),
        (
            "POST",
            format!("/v1/memory_stores/{store_read}/memories"),
            Some(json!({"path": "/no.md", "content": "no"})),
        ),
        (
            "POST",
            format!("/v1/memory_stores/{store_read}/memories/{memory}"),
            Some(json!({"content": "no"})),
        ),
        (
            "DELETE",
            format!("/v1/memory_stores/{store_read}/memories/{memory}"),
            None,
        ),
        (
            "POST",
            format!("/v1/memory_stores/{store_read}/memory_versions/{version}/redact"),
            None,
        ),
        (
            "POST",
            format!("/v1/memory_stores/{store_read}/archive"),
            None,
        ),
        ("DELETE", format!("/v1/memory_stores/{store_read}"), None),
    ] {
        expect_error(
            router,
            method,
            &uri,
            &fixture.peer.key,
            body,
            StatusCode::FORBIDDEN,
            "permission_error",
        )
        .await;
    }

    // Operator grant: create memory (use) works; edit/delete remain denied.
    let store_use = create_memory_store(router, &fixture.owner.key, "use-store").await;
    set_grant(
        &fixture.context.store,
        ws,
        "memory_store",
        &store_use,
        "principal",
        &fixture.peer.principal_id,
        OPERATOR,
    )
    .await;
    let created = create_memory(router, &fixture.peer.key, &store_use, "/use.md", "use").await;
    expect_error(
        router,
        "POST",
        &format!("/v1/memory_stores/{store_use}/memories/{created}"),
        &fixture.peer.key,
        Some(json!({"content": "operator-no"})),
        StatusCode::FORBIDDEN,
        "permission_error",
    )
    .await;
    expect_error(
        router,
        "POST",
        &format!("/v1/memory_stores/{store_use}/archive"),
        &fixture.peer.key,
        None,
        StatusCode::FORBIDDEN,
        "permission_error",
    )
    .await;

    // Editor grant: update memory, redact version, and update store metadata.
    let store_edit = create_memory_store(router, &fixture.owner.key, "edit-store").await;
    let edit_memory = create_memory(router, &fixture.owner.key, &store_edit, "/e.md", "e").await;
    let edit_version =
        get_memory_version(fixture, &fixture.owner.key, &store_edit, &edit_memory).await;
    set_grant(
        &fixture.context.store,
        ws,
        "memory_store",
        &store_edit,
        "principal",
        &fixture.peer.principal_id,
        EDITOR,
    )
    .await;
    expect_ok(
        router,
        "POST",
        &format!("/v1/memory_stores/{store_edit}/memories/{edit_memory}"),
        &fixture.peer.key,
        Some(json!({"content": "edited"})),
    )
    .await;
    expect_ok(
        router,
        "POST",
        &format!("/v1/memory_stores/{store_edit}/memory_versions/{edit_version}/redact"),
        &fixture.peer.key,
        None,
    )
    .await;
    expect_ok(
        router,
        "POST",
        &format!("/v1/memory_stores/{store_edit}"),
        &fixture.peer.key,
        Some(json!({"name": "edited-store"})),
    )
    .await;
    expect_error(
        router,
        "DELETE",
        &format!("/v1/memory_stores/{store_edit}/memories/{edit_memory}"),
        &fixture.peer.key,
        None,
        StatusCode::FORBIDDEN,
        "permission_error",
    )
    .await;

    // Manager grant: delete memory and delete store; archive/delete revoke grants.
    let store_delete = create_memory_store(router, &fixture.owner.key, "delete-store").await;
    let delete_memory =
        create_memory(router, &fixture.owner.key, &store_delete, "/d.md", "d").await;
    set_grant(
        &fixture.context.store,
        ws,
        "memory_store",
        &store_delete,
        "principal",
        &fixture.peer.principal_id,
        MANAGER,
    )
    .await;
    expect_ok(
        router,
        "DELETE",
        &format!("/v1/memory_stores/{store_delete}/memories/{delete_memory}"),
        &fixture.peer.key,
        None,
    )
    .await;
    expect_ok(
        router,
        "DELETE",
        &format!("/v1/memory_stores/{store_delete}"),
        &fixture.peer.key,
        None,
    )
    .await;
    assert_eq!(
        active_grants(&fixture.context.store, ws, "memory_store", &store_delete).await,
        0,
        "deleting a memory store must revoke active grants"
    );
    let store_archive = create_memory_store(router, &fixture.owner.key, "archive-store").await;
    set_grant(
        &fixture.context.store,
        ws,
        "memory_store",
        &store_archive,
        "principal",
        &fixture.peer.principal_id,
        EDITOR,
    )
    .await;
    expect_ok(
        router,
        "POST",
        &format!("/v1/memory_stores/{store_archive}/archive"),
        &fixture.owner.key,
        None,
    )
    .await;
    assert_eq!(
        active_grants(&fixture.context.store, ws, "memory_store", &store_archive).await,
        0,
        "archiving a memory store must revoke active grants"
    );

    // workspace_members grants apply to human members only and are ignored in strict.
    let store_members = create_memory_store(router, &fixture.owner.key, "members-store").await;
    set_grant(
        &fixture.context.store,
        ws,
        "memory_store",
        &store_members,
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
        &format!("/v1/memory_stores/{store_members}"),
        Auth::ApiKey(&fixture.peer.key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, expected_member, "workspace_members human: {body}");
    let (status, body) = send(
        router,
        "GET",
        &format!("/v1/memory_stores/{store_members}"),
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
    revoke_grants(&fixture.context.store, ws, "memory_store", &store_members).await;

    // Admin visibility and break-glass.
    let admin_status = if strict {
        StatusCode::NOT_FOUND
    } else {
        StatusCode::OK
    };
    let (status, body) = send(
        router,
        "GET",
        &format!("/v1/memory_stores/{store_read}"),
        Auth::ApiKey(&fixture.admin.key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, admin_status, "admin memory view: {body}");
    if strict {
        expect_ok_with_headers(
            router,
            "GET",
            &format!("/v1/memory_stores/{store_read}"),
            &fixture.admin.key,
            None,
        )
        .await;
        let (status, body) = send(
            router,
            "POST",
            &format!("/v1/memory_stores/{store_read}"),
            Auth::ApiKey(&fixture.admin.key),
            Some(json!({"name": "break-glass-edit"})),
            BREAK_GLASS,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "break-glass memory edit: {body}");
    } else {
        expect_ok(
            router,
            "POST",
            &format!("/v1/memory_stores/{store_edit}"),
            &fixture.admin.key,
            Some(json!({"name": "admin-edit"})),
        )
        .await;
    }
}

async fn expect_ok_with_headers(
    router: &axum::Router,
    method: &str,
    uri: &str,
    key: &str,
    body: Option<serde_json::Value>,
) {
    let (status, response) = send(router, method, uri, Auth::ApiKey(key), body, BREAK_GLASS).await;
    assert_eq!(status, StatusCode::OK, "{method} {uri}: {response}");
}

async fn assert_viewer_owner_rbac_denied(fixture: &Fixture) {
    let store = create_memory_store(&fixture.router, &fixture.owner.key, "viewer-store").await;
    sqlx::query(
        "UPDATE memory_stores SET owner_subject_type = 'principal', owner_subject_id = $3 \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&fixture.context.workspace_id)
    .bind(&store)
    .bind(&fixture.viewer.principal_id)
    .execute(fixture.context.store.pool())
    .await
    .expect("reassign store owner");
    expect_ok(
        &fixture.router,
        "GET",
        &format!("/v1/memory_stores/{store}"),
        &fixture.viewer.key,
        None,
    )
    .await;
    expect_error(
        &fixture.router,
        "POST",
        &format!("/v1/memory_stores/{store}"),
        &fixture.viewer.key,
        Some(json!({"name": "viewer-no"})),
        StatusCode::FORBIDDEN,
        "permission_error",
    )
    .await;
}

#[tokio::test]
async fn memory_store_authorization_matrix_across_profiles() {
    for profile in IsolationProfile::ALL {
        let fixture = fixture(profile).await;
        assert_owner_baseline(&fixture, profile).await;
        assert_grants_and_admin(&fixture, profile).await;
        assert_viewer_owner_rbac_denied(&fixture).await;
    }
}
