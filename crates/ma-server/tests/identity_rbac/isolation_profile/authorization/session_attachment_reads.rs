// SPDX-License-Identifier: Apache-2.0

//! Shared session attachment visibility.
//!
//! A shared session never shares its attached files or memory stores. Session
//! resource lists filter hidden attachments, point reads return 404, GitHub
//! repository attachments follow session visibility, and target grants take
//! effect immediately without caching.

use axum::http::StatusCode;
use ma_domain::authorization::IsolationProfile;
use serde_json::Value;

use super::support::{
    BREAK_GLASS, MANAGER, VIEWER, audit_rows, create_memory_store, create_session,
    create_session_with_resources, file_resource, fixture, github_resource, memory_resource,
    revoke_grants, set_grant, upload_file,
};
use crate::common::{Auth, send};

fn resources_data(body: &Value) -> &Vec<Value> {
    body["data"].as_array().expect("resources data")
}

fn has_resource(body: &Value, field: &str, value: &str) -> bool {
    resources_data(body)
        .iter()
        .any(|row| row[field].as_str() == Some(value))
}

async fn get(fixture: &super::support::Fixture, key: &str, uri: &str) -> (StatusCode, Value) {
    send(&fixture.router, "GET", uri, Auth::ApiKey(key), None, &[]).await
}

async fn memory_attachment_id(
    fixture: &super::support::Fixture,
    session_id: &str,
    memory_store_id: &str,
) -> String {
    sqlx::query_scalar(
        "SELECT id FROM session_resources \
         WHERE workspace_id = $1 AND session_id = $2 AND memory_store_id = $3",
    )
    .bind(&fixture.context.workspace_id)
    .bind(session_id)
    .bind(memory_store_id)
    .fetch_one(fixture.context.store.pool())
    .await
    .expect("memory attachment id")
}

async fn assert_shared_session_filters_attachments(profile: IsolationProfile) {
    let fixture = fixture(profile).await;
    let shared = profile == IsolationProfile::WorkspaceShared;
    let ws = fixture.context.workspace_id.clone();
    let file = upload_file(&fixture.router, &fixture.owner.key, "reads.txt").await;
    let read_store = create_memory_store(&fixture.router, &fixture.owner.key, "reads-read").await;
    let write_store = create_memory_store(&fixture.router, &fixture.owner.key, "reads-write").await;
    let created = create_session_with_resources(
        &fixture.router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
        vec![
            file_resource(&file),
            memory_resource(&read_store, Some("read_only")),
            memory_resource(&write_store, Some("read_write")),
            github_resource("https://github.com/example/reads.git", "ghp_reads_secret"),
        ],
    )
    .await;
    assert!(!created.to_string().contains("ghp_reads_secret"));
    let session_id = created["id"].as_str().expect("session id").to_owned();
    let created_resources = created["resources"].as_array().expect("created resources");
    let file_resource_id = created_resources
        .iter()
        .find(|row| row["type"] == "file")
        .and_then(|row| row["id"].as_str())
        .expect("file attachment id")
        .to_owned();
    let github_resource_id = created_resources
        .iter()
        .find(|row| row["type"] == "github_repository")
        .and_then(|row| row["id"].as_str())
        .expect("github attachment id")
        .to_owned();
    let read_attachment = memory_attachment_id(&fixture, &session_id, &read_store).await;
    let write_attachment = memory_attachment_id(&fixture, &session_id, &write_store).await;

    // Owner sees every attachment in every profile.
    let (status, owner_list) = get(
        &fixture,
        &fixture.owner.key,
        &format!("/v1/sessions/{session_id}/resources"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{owner_list}");
    assert_eq!(resources_data(&owner_list).len(), 4, "{owner_list}");
    for uri in [
        format!("/v1/sessions/{session_id}/resources/{file_resource_id}"),
        format!("/v1/sessions/{session_id}/resources/{read_store}"),
        format!("/v1/sessions/{session_id}/resources/{read_attachment}"),
        format!("/v1/sessions/{session_id}/resources/{write_attachment}"),
        format!("/v1/sessions/{session_id}/resources/{github_resource_id}"),
    ] {
        let (status, body) = get(&fixture, &fixture.owner.key, &uri).await;
        assert_eq!(status, StatusCode::OK, "owner {uri}: {body}");
    }

    // Session viewer grant exposes only the GitHub attachment to a collaborator.
    set_grant(
        &fixture.context.store,
        &ws,
        "session",
        &session_id,
        "principal",
        &fixture.peer.principal_id,
        VIEWER,
    )
    .await;
    let (status, peer_list) = get(
        &fixture,
        &fixture.peer.key,
        &format!("/v1/sessions/{session_id}/resources"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{peer_list}");
    if shared {
        assert_eq!(resources_data(&peer_list).len(), 4, "{peer_list}");
    } else {
        assert_eq!(resources_data(&peer_list).len(), 1, "{peer_list}");
        assert!(has_resource(&peer_list, "id", &github_resource_id));
        for (uri, label) in [
            (
                format!("/v1/sessions/{session_id}/resources/{file_resource_id}"),
                "file attachment",
            ),
            (
                format!("/v1/sessions/{session_id}/resources/{read_store}"),
                "read store id",
            ),
            (
                format!("/v1/sessions/{session_id}/resources/{read_attachment}"),
                "read attachment id",
            ),
            (
                format!("/v1/sessions/{session_id}/resources/{write_attachment}"),
                "write attachment id",
            ),
        ] {
            let (status, body) = get(&fixture, &fixture.peer.key, &uri).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "peer {label}: {body}");
            assert_eq!(body["error"]["type"], "not_found_error", "{body}");
        }
        let (status, page) = get(
            &fixture,
            &fixture.peer.key,
            &format!("/v1/sessions/{session_id}/resources?limit=1"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{page}");
        assert_eq!(resources_data(&page).len(), 1, "{page}");
        assert!(page["next_page"].is_null(), "{page}");
        let (status, session) = get(
            &fixture,
            &fixture.peer.key,
            &format!("/v1/sessions/{session_id}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{session}");
        let embedded = session["resources"].as_array().expect("session resources");
        assert_eq!(embedded.len(), 1, "{session}");
        assert_eq!(
            embedded[0]["id"].as_str(),
            Some(github_resource_id.as_str())
        );
        let (status, listed) = get(&fixture, &fixture.peer.key, "/v1/sessions?limit=20").await;
        assert_eq!(status, StatusCode::OK, "{listed}");
        let row = listed["data"]
            .as_array()
            .expect("sessions data")
            .iter()
            .find(|row| row["id"].as_str() == Some(session_id.as_str()))
            .expect("session listed");
        assert_eq!(row["resources"].as_array().expect("resources").len(), 1);
    }
    let (status, github) = get(
        &fixture,
        &fixture.peer.key,
        &format!("/v1/sessions/{session_id}/resources/{github_resource_id}"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{github}");

    // Session manager grant still does not grant attached targets.
    set_grant(
        &fixture.context.store,
        &ws,
        "session",
        &session_id,
        "principal",
        &fixture.peer.principal_id,
        MANAGER,
    )
    .await;
    let (status, manager_list) = get(
        &fixture,
        &fixture.peer.key,
        &format!("/v1/sessions/{session_id}/resources"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{manager_list}");
    assert_eq!(
        resources_data(&manager_list).len(),
        if shared { 4 } else { 1 },
        "{manager_list}"
    );

    if !shared {
        // Independent target grants take effect immediately and revoke immediately.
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
        let (status, listed) = get(
            &fixture,
            &fixture.peer.key,
            &format!("/v1/sessions/{session_id}/resources"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{listed}");
        assert_eq!(resources_data(&listed).len(), 2, "{listed}");
        assert!(has_resource(&listed, "file_id", &file));
        assert!(has_resource(&listed, "id", &github_resource_id));
        let (status, point) = get(
            &fixture,
            &fixture.peer.key,
            &format!("/v1/sessions/{session_id}/resources/{file_resource_id}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{point}");
        let (status, session) = get(
            &fixture,
            &fixture.peer.key,
            &format!("/v1/sessions/{session_id}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{session}");
        assert_eq!(session["resources"].as_array().expect("resources").len(), 2);
        let rows = audit_rows(&fixture.context.store, &ws, "file.view", Some(&file)).await;
        assert!(
            rows.iter()
                .any(|row| row.outcome == "allow" && row.reason.as_deref() == Some("grant")),
            "file point grant audit missing: {rows:?}"
        );
        let list_rows = audit_rows(&fixture.context.store, &ws, "file.list", None).await;
        assert!(
            list_rows
                .iter()
                .any(|row| row.outcome == "allow" && row.reason.as_deref() == Some("grant")),
            "file attachment list grant audit missing: {list_rows:?}"
        );

        revoke_grants(&fixture.context.store, &ws, "file", &file).await;
        let (status, revoked_list) = get(
            &fixture,
            &fixture.peer.key,
            &format!("/v1/sessions/{session_id}/resources"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{revoked_list}");
        assert_eq!(resources_data(&revoked_list).len(), 1, "{revoked_list}");
        let (status, body) = get(
            &fixture,
            &fixture.peer.key,
            &format!("/v1/sessions/{session_id}/resources/{file_resource_id}"),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

        set_grant(
            &fixture.context.store,
            &ws,
            "memory_store",
            &read_store,
            "principal",
            &fixture.peer.principal_id,
            VIEWER,
        )
        .await;
        set_grant(
            &fixture.context.store,
            &ws,
            "memory_store",
            &write_store,
            "principal",
            &fixture.peer.principal_id,
            VIEWER,
        )
        .await;
        let (status, memory_list) = get(
            &fixture,
            &fixture.peer.key,
            &format!("/v1/sessions/{session_id}/resources"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{memory_list}");
        assert_eq!(resources_data(&memory_list).len(), 3, "{memory_list}");
        assert!(has_resource(&memory_list, "memory_store_id", &read_store));
        assert!(has_resource(&memory_list, "memory_store_id", &write_store));
        for store_id in [&read_store, &write_store] {
            let (status, body) = get(
                &fixture,
                &fixture.peer.key,
                &format!("/v1/sessions/{session_id}/resources/{store_id}"),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "memory {store_id}: {body}");
        }
        let point_rows = audit_rows(
            &fixture.context.store,
            &ws,
            "memory_store.view",
            Some(&read_store),
        )
        .await;
        assert!(
            point_rows
                .iter()
                .any(|row| row.outcome == "allow" && row.reason.as_deref() == Some("grant")),
            "memory attachment point grant audit missing: {point_rows:?}"
        );
        let list_rows = audit_rows(&fixture.context.store, &ws, "memory_store.list", None).await;
        assert!(
            list_rows
                .iter()
                .any(|row| row.outcome == "allow" && row.reason.as_deref() == Some("grant")),
            "memory attachment list grant audit missing: {list_rows:?}"
        );
    }

    // Service principals see owner sessions only through explicit grants and
    // never receive workspace_members expansion.
    let service_status = if shared {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    };
    let (status, body) = get(
        &fixture,
        &fixture.service_key,
        &format!("/v1/sessions/{session_id}"),
    )
    .await;
    assert_eq!(status, service_status, "{body}");
    let (status, body) = get(
        &fixture,
        &fixture.service_key,
        &format!("/v1/sessions/{session_id}/resources"),
    )
    .await;
    assert_eq!(status, service_status, "{body}");
    if shared {
        assert_eq!(resources_data(&body).len(), 4, "{body}");
    }
}

#[tokio::test]
async fn shared_session_attachments_require_independent_target_grants() {
    for profile in IsolationProfile::ALL {
        assert_shared_session_filters_attachments(profile).await;
    }
}

#[tokio::test]
async fn attachment_visibility_covers_admin_owner_null_and_break_glass() {
    let owner_scoped = fixture(IsolationProfile::OwnerScoped).await;
    let file = upload_file(
        &owner_scoped.router,
        &owner_scoped.owner.key,
        "admin-read.txt",
    )
    .await;
    let store = create_memory_store(
        &owner_scoped.router,
        &owner_scoped.owner.key,
        "admin-read-store",
    )
    .await;
    let created = create_session_with_resources(
        &owner_scoped.router,
        &owner_scoped.owner.key,
        &owner_scoped.agent_id,
        &owner_scoped.environment_id,
        vec![
            file_resource(&file),
            memory_resource(&store, Some("read_only")),
            github_resource("https://github.com/example/admin.git", "ghp_admin"),
        ],
    )
    .await;
    let session_id = created["id"].as_str().expect("session id").to_owned();
    let file_attachment = created["resources"]
        .as_array()
        .expect("resources")
        .iter()
        .find(|row| row["type"] == "file")
        .and_then(|row| row["id"].as_str())
        .expect("file attachment id")
        .to_owned();

    // Implicit audited admin override sees all attachments in owner_scoped.
    let (status, list) = get(
        &owner_scoped,
        &owner_scoped.admin.key,
        &format!("/v1/sessions/{session_id}/resources"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{list}");
    assert_eq!(resources_data(&list).len(), 3, "{list}");
    let (status, point) = get(
        &owner_scoped,
        &owner_scoped.admin.key,
        &format!("/v1/sessions/{session_id}/resources/{file_attachment}"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{point}");
    let rows = audit_rows(
        &owner_scoped.context.store,
        &owner_scoped.context.workspace_id,
        "file.view",
        Some(&file),
    )
    .await;
    assert!(
        rows.iter()
            .any(|row| row.outcome == "allow" && row.reason.as_deref() == Some("admin_override")),
        "admin attachment audit missing: {rows:?}"
    );

    // Owner-null attachments stay visible to ordinary members in every profile.
    let service_file = upload_file(
        &owner_scoped.router,
        &owner_scoped.service_key,
        "null-read.txt",
    )
    .await;
    let service_store = create_memory_store(
        &owner_scoped.router,
        &owner_scoped.service_key,
        "null-read-store",
    )
    .await;
    let null_session = create_session(
        &owner_scoped.router,
        &owner_scoped.service_key,
        &owner_scoped.agent_id,
        &owner_scoped.environment_id,
    )
    .await;
    let (status, body) = send(
        &owner_scoped.router,
        "POST",
        &format!("/v1/sessions/{null_session}/resources"),
        Auth::ApiKey(&owner_scoped.service_key),
        Some(file_resource(&service_file)),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = send(
        &owner_scoped.router,
        "POST",
        &format!("/v1/sessions/{null_session}/resources"),
        Auth::ApiKey(&owner_scoped.service_key),
        Some(memory_resource(&service_store, Some("read_only"))),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, list) = get(
        &owner_scoped,
        &owner_scoped.peer.key,
        &format!("/v1/sessions/{null_session}/resources"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{list}");
    assert_eq!(resources_data(&list).len(), 2, "{list}");

    // Strict profile: without break-glass an admin sees only GitHub; with the
    // header and reason it sees every attachment.
    let strict = fixture(IsolationProfile::OwnerScopedStrict).await;
    let strict_file = upload_file(&strict.router, &strict.owner.key, "strict-read.txt").await;
    let strict_store = create_memory_store(&strict.router, &strict.owner.key, "strict-store").await;
    let created = create_session_with_resources(
        &strict.router,
        &strict.owner.key,
        &strict.agent_id,
        &strict.environment_id,
        vec![
            file_resource(&strict_file),
            memory_resource(&strict_store, Some("read_only")),
            github_resource("https://github.com/example/strict.git", "ghp_strict"),
        ],
    )
    .await;
    let session_id = created["id"].as_str().expect("session id").to_owned();
    set_grant(
        &strict.context.store,
        &strict.context.workspace_id,
        "session",
        &session_id,
        "principal",
        &strict.admin.principal_id,
        VIEWER,
    )
    .await;
    let (status, list) = get(
        &strict,
        &strict.admin.key,
        &format!("/v1/sessions/{session_id}/resources"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{list}");
    assert_eq!(resources_data(&list).len(), 1, "{list}");
    let (status, list) = send(
        &strict.router,
        "GET",
        &format!("/v1/sessions/{session_id}/resources"),
        Auth::ApiKey(&strict.admin.key),
        None,
        BREAK_GLASS,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{list}");
    assert_eq!(resources_data(&list).len(), 3, "{list}");
}
