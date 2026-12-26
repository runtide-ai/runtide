// SPDX-License-Identifier: Apache-2.0

//! Session creation and deployment resource target authorization.
//!
//! Creating a session with attached resources validates the caller's action on
//! each file or memory-store target before any row is written: file and
//! read-only memory mounts require `view`, writable memory mounts require
//! `use`, invisible targets return 404, visible targets lacking the action
//! return 403, and rejected requests leave no session or resource rows.

use axum::http::StatusCode;
use ma_domain::authorization::IsolationProfile;
use serde_json::{Value, json};

use super::matrix::expect_error;
use super::support::{
    BREAK_GLASS, EDITOR, Fixture, MANAGER, OPERATOR, VIEWER, audit_rows, create_memory_store,
    file_resource, file_resource_at, fixture, github_resource, memory_resource, revoke_grants,
    router_for, session_rows, set_grant, upload_file,
};
use crate::common::{Auth, SetupOptions, TestContext, send};

fn session_body(agent_id: &str, environment_id: &str, resources: Vec<Value>) -> Value {
    json!({"agent": agent_id, "environment_id": environment_id, "resources": resources})
}

async fn post_session(
    fixture: &Fixture,
    key: &str,
    resources: Vec<Value>,
    headers: &[(&str, &str)],
) -> (StatusCode, Value) {
    send(
        &fixture.router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(key),
        Some(session_body(
            &fixture.agent_id,
            &fixture.environment_id,
            resources,
        )),
        headers,
    )
    .await
}

async fn expect_rejected_without_side_effects(
    fixture: &Fixture,
    key: &str,
    resources: Vec<Value>,
    headers: &[(&str, &str)],
    status: StatusCode,
    kind: &str,
) {
    let ws = fixture.context.workspace_id.clone();
    let sessions_before = session_rows(&fixture.context.store, &ws).await;
    let resources_before: i64 =
        sqlx::query_scalar("SELECT count(*) FROM session_resources WHERE workspace_id = $1")
            .bind(&ws)
            .fetch_one(fixture.context.store.pool())
            .await
            .expect("resource count");
    let (actual, body) = post_session(fixture, key, resources, headers).await;
    assert_eq!(actual, status, "{body}");
    assert_eq!(body["error"]["type"], kind, "{body}");
    assert_eq!(
        session_rows(&fixture.context.store, &ws).await,
        sessions_before,
        "rejected mount must not create a session: {body}"
    );
    let resources_after: i64 =
        sqlx::query_scalar("SELECT count(*) FROM session_resources WHERE workspace_id = $1")
            .bind(&ws)
            .fetch_one(fixture.context.store.pool())
            .await
            .expect("resource count");
    assert_eq!(
        resources_after, resources_before,
        "rejected mount must not create a resource row: {body}"
    );
}

async fn assert_baseline_and_owner_null(profile: IsolationProfile) {
    let fixture = fixture(profile).await;
    let owner_file = upload_file(&fixture.router, &fixture.owner.key, "owner.txt").await;
    let owner_read = create_memory_store(&fixture.router, &fixture.owner.key, "owner-read").await;
    let owner_write = create_memory_store(&fixture.router, &fixture.owner.key, "owner-write").await;
    let service_file = upload_file(&fixture.router, &fixture.service_key, "service.txt").await;
    let service_store =
        create_memory_store(&fixture.router, &fixture.service_key, "service-store").await;

    // Owner self-mounts (file view + memory view/use) succeed with no target
    // authorization audit rows.
    let (status, created) = post_session(
        &fixture,
        &fixture.owner.key,
        vec![
            file_resource(&owner_file),
            memory_resource(&owner_read, Some("read_only")),
            memory_resource(&owner_write, Some("read_write")),
        ],
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    assert_eq!(created["resources"].as_array().expect("resources").len(), 3);
    for resource in [&owner_file, &owner_write] {
        assert!(
            audit_rows(
                &fixture.context.store,
                &fixture.context.workspace_id,
                "file.view",
                Some(resource)
            )
            .await
            .is_empty()
        );
    }
    assert!(
        audit_rows(
            &fixture.context.store,
            &fixture.context.workspace_id,
            "memory_store.use",
            Some(&owner_write)
        )
        .await
        .is_empty()
    );

    // Service-principal (owner-null) targets are workspace-visible in every
    // profile and are not audited as non-owner access.
    let (status, created) = post_session(
        &fixture,
        &fixture.peer.key,
        vec![
            file_resource(&service_file),
            memory_resource(&service_store, Some("read_write")),
        ],
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    assert!(
        audit_rows(
            &fixture.context.store,
            &fixture.context.workspace_id,
            "file.view",
            Some(&service_file)
        )
        .await
        .is_empty()
    );
    assert!(
        audit_rows(
            &fixture.context.store,
            &fixture.context.workspace_id,
            "memory_store.use",
            Some(&service_store)
        )
        .await
        .is_empty()
    );

    // Default omitted access is `read_write`, so a non-owner without a store
    // grant is rejected; explicit read_only still requires target visibility.
    let shared = profile == IsolationProfile::WorkspaceShared;
    let expected = if shared {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    };
    let (status, body) = post_session(
        &fixture,
        &fixture.peer.key,
        vec![memory_resource(&owner_write, None)],
        &[],
    )
    .await;
    assert_eq!(status, expected, "default writable mount: {body}");

    let human_target_status = if shared {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    };
    for (resources, label, expected) in [
        (
            vec![file_resource(&owner_file)],
            "owner file",
            human_target_status,
        ),
        (
            vec![memory_resource(&owner_read, Some("read_only"))],
            "owner read-only store",
            human_target_status,
        ),
        (
            vec![memory_resource(&owner_write, Some("read_write"))],
            "owner writable store",
            human_target_status,
        ),
        (
            vec![file_resource(&service_file)],
            "owner-null service file",
            StatusCode::OK,
        ),
    ] {
        let (actual, body) = post_session(&fixture, &fixture.service_key, resources, &[]).await;
        // Service keys see owner-null resources and never own human resources.
        assert_eq!(actual, expected, "service {label}: {body}");
    }

    // Cross-Workspace targets are 404 in every profile.
    let other = TestContext::connect(SetupOptions::default()).await;
    let other_router = router_for(&other, IsolationProfile::OwnerScoped);
    let foreign_file = upload_file(&other_router, &other.admin_key, "foreign.txt").await;
    let foreign_store = create_memory_store(&other_router, &other.admin_key, "foreign").await;
    for resources in [
        vec![file_resource(&foreign_file)],
        vec![memory_resource(&foreign_store, Some("read_only"))],
    ] {
        expect_rejected_without_side_effects(
            &fixture,
            &fixture.peer.key,
            resources,
            &[],
            StatusCode::NOT_FOUND,
            "not_found_error",
        )
        .await;
    }
}

async fn assert_grants_and_roles(profile: IsolationProfile) {
    let fixture = fixture(profile).await;
    let shared = profile == IsolationProfile::WorkspaceShared;
    let strict = profile == IsolationProfile::OwnerScopedStrict;
    let ws = fixture.context.workspace_id.clone();

    // No grant: non-owner peer sees only session visibility; owned targets are
    // invisible in owner-scoped profiles.
    let file = upload_file(&fixture.router, &fixture.owner.key, "granted.txt").await;
    let read_store = create_memory_store(&fixture.router, &fixture.owner.key, "granted-read").await;
    let write_store =
        create_memory_store(&fixture.router, &fixture.owner.key, "granted-write").await;
    let (status, body) =
        post_session(&fixture, &fixture.peer.key, vec![file_resource(&file)], &[]).await;
    assert_eq!(
        status,
        if shared {
            StatusCode::OK
        } else {
            StatusCode::NOT_FOUND
        },
        "no-grant file: {body}"
    );

    // Every built-in role grants file `view` for a read-only mount.
    for role in [VIEWER, OPERATOR, EDITOR, MANAGER] {
        set_grant(
            &fixture.context.store,
            &ws,
            "file",
            &file,
            "principal",
            &fixture.peer.principal_id,
            role,
        )
        .await;
        let (status, body) =
            post_session(&fixture, &fixture.peer.key, vec![file_resource(&file)], &[]).await;
        assert_eq!(status, StatusCode::OK, "file {role}: {body}");
        set_grant(
            &fixture.context.store,
            &ws,
            "memory_store",
            &read_store,
            "principal",
            &fixture.peer.principal_id,
            role,
        )
        .await;
        let (status, body) = post_session(
            &fixture,
            &fixture.peer.key,
            vec![memory_resource(&read_store, Some("read_only"))],
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::OK, "read-only {role}: {body}");
    }

    // Writable memory mounts require `use`: viewer is visible but denied 403;
    // operator/editor/manager succeed.
    for (role, expected) in [
        (
            VIEWER,
            if shared {
                StatusCode::OK
            } else {
                StatusCode::FORBIDDEN
            },
        ),
        (OPERATOR, StatusCode::OK),
        (EDITOR, StatusCode::OK),
        (MANAGER, StatusCode::OK),
    ] {
        set_grant(
            &fixture.context.store,
            &ws,
            "memory_store",
            &write_store,
            "principal",
            &fixture.peer.principal_id,
            role,
        )
        .await;
        if expected == StatusCode::FORBIDDEN {
            expect_rejected_without_side_effects(
                &fixture,
                &fixture.peer.key,
                vec![memory_resource(&write_store, Some("read_write"))],
                &[],
                expected,
                "permission_error",
            )
            .await;
        } else {
            let (status, body) = post_session(
                &fixture,
                &fixture.peer.key,
                vec![memory_resource(&write_store, Some("read_write"))],
                &[],
            )
            .await;
            assert_eq!(status, expected, "writable {role}: {body}");
        }
    }
    revoke_grants(&fixture.context.store, &ws, "file", &file).await;

    // `workspace_members` grants apply in owner_scoped, are ignored in strict,
    // and never apply to service-account principals.
    let members_file = upload_file(&fixture.router, &fixture.owner.key, "members.txt").await;
    let members_store =
        create_memory_store(&fixture.router, &fixture.owner.key, "members-store").await;
    set_grant(
        &fixture.context.store,
        &ws,
        "file",
        &members_file,
        "workspace_members",
        &ws,
        VIEWER,
    )
    .await;
    set_grant(
        &fixture.context.store,
        &ws,
        "memory_store",
        &members_store,
        "workspace_members",
        &ws,
        OPERATOR,
    )
    .await;
    let human_status = if strict {
        StatusCode::NOT_FOUND
    } else {
        StatusCode::OK
    };
    let (status, body) = post_session(
        &fixture,
        &fixture.peer.key,
        vec![file_resource(&members_file)],
        &[],
    )
    .await;
    assert_eq!(status, human_status, "workspace_members file: {body}");
    let (status, body) = post_session(
        &fixture,
        &fixture.peer.key,
        vec![memory_resource(&members_store, Some("read_write"))],
        &[],
    )
    .await;
    assert_eq!(status, human_status, "workspace_members memory: {body}");
    let service_status = if shared {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    };
    let (status, body) = post_session(
        &fixture,
        &fixture.service_key,
        vec![file_resource(&members_file)],
        &[],
    )
    .await;
    assert_eq!(status, service_status, "service workspace_members: {body}");

    // Admin implicit override in owner_scoped; strict requires break-glass and
    // returns 404 without it.
    let admin_file = upload_file(&fixture.router, &fixture.owner.key, "admin.txt").await;
    let admin_status = if strict {
        StatusCode::NOT_FOUND
    } else {
        StatusCode::OK
    };
    if strict {
        expect_rejected_without_side_effects(
            &fixture,
            &fixture.admin.key,
            vec![file_resource(&admin_file)],
            &[],
            StatusCode::NOT_FOUND,
            "not_found_error",
        )
        .await;
    } else {
        let (status, body) = post_session(
            &fixture,
            &fixture.admin.key,
            vec![file_resource(&admin_file)],
            &[],
        )
        .await;
        assert_eq!(status, admin_status, "admin file: {body}");
    }
    if strict {
        let (status, body) = post_session(
            &fixture,
            &fixture.admin.key,
            vec![file_resource(&admin_file)],
            BREAK_GLASS,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "break-glass file: {body}");
    }
}

async fn assert_validation_errors_and_mixed_resources(profile: IsolationProfile) {
    let fixture = fixture(profile).await;
    let shared = profile == IsolationProfile::WorkspaceShared;
    let ws = fixture.context.workspace_id.clone();

    // Archived memory stores keep the existing 400 rejection after visibility
    // is settled; invisible targets stay 404 for non-owners.
    let archived_store = create_memory_store(&fixture.router, &fixture.owner.key, "archived").await;
    let (status, body) = send(
        &fixture.router,
        "POST",
        &format!("/v1/memory_stores/{archived_store}/archive"),
        Auth::ApiKey(&fixture.owner.key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = post_session(
        &fixture,
        &fixture.owner.key,
        vec![memory_resource(&archived_store, Some("read_only"))],
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "owner archived: {body}");
    assert_eq!(body["error"]["type"], "invalid_request_error", "{body}");
    let peer_status = if shared {
        StatusCode::BAD_REQUEST
    } else {
        StatusCode::NOT_FOUND
    };
    let (status, body) = post_session(
        &fixture,
        &fixture.peer.key,
        vec![memory_resource(&archived_store, Some("read_only"))],
        &[],
    )
    .await;
    assert_eq!(status, peer_status, "peer archived: {body}");
    set_grant(
        &fixture.context.store,
        &ws,
        "memory_store",
        &archived_store,
        "principal",
        &fixture.peer.principal_id,
        VIEWER,
    )
    .await;
    let (status, body) = post_session(
        &fixture,
        &fixture.peer.key,
        vec![memory_resource(&archived_store, Some("read_only"))],
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "grant archived: {body}");
    assert_eq!(body["error"]["type"], "invalid_request_error", "{body}");

    // Duplicate memory store inputs and overlapping mounts remain conflicts.
    let duplicate_store =
        create_memory_store(&fixture.router, &fixture.owner.key, "duplicate").await;
    expect_rejected_without_side_effects(
        &fixture,
        &fixture.owner.key,
        vec![
            memory_resource(&duplicate_store, Some("read_only")),
            memory_resource(&duplicate_store, Some("read_only")),
        ],
        &[],
        StatusCode::CONFLICT,
        "conflict_error",
    )
    .await;
    let first = upload_file(&fixture.router, &fixture.owner.key, "first.txt").await;
    let second = upload_file(&fixture.router, &fixture.owner.key, "second.txt").await;
    expect_rejected_without_side_effects(
        &fixture,
        &fixture.owner.key,
        vec![
            file_resource_at(&first, "/workspace/shared"),
            file_resource_at(&second, "/workspace/shared"),
        ],
        &[],
        StatusCode::CONFLICT,
        "conflict_error",
    )
    .await;

    // Mixed valid + invalid targets fail atomically with no session/resources.
    let peer_file = upload_file(&fixture.router, &fixture.peer.key, "peer.txt").await;
    let owner_hidden = upload_file(&fixture.router, &fixture.owner.key, "hidden.txt").await;
    if shared {
        let (status, body) = post_session(
            &fixture,
            &fixture.peer.key,
            vec![file_resource(&peer_file), file_resource(&owner_hidden)],
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::OK, "shared mixed: {body}");
    } else {
        expect_rejected_without_side_effects(
            &fixture,
            &fixture.peer.key,
            vec![file_resource(&peer_file), file_resource(&owner_hidden)],
            &[],
            StatusCode::NOT_FOUND,
            "not_found_error",
        )
        .await;
    }
    let allowed_store = create_memory_store(&fixture.router, &fixture.owner.key, "allowed").await;
    let denied_store = create_memory_store(&fixture.router, &fixture.owner.key, "denied").await;
    set_grant(
        &fixture.context.store,
        &ws,
        "memory_store",
        &allowed_store,
        "principal",
        &fixture.peer.principal_id,
        VIEWER,
    )
    .await;
    set_grant(
        &fixture.context.store,
        &ws,
        "memory_store",
        &denied_store,
        "principal",
        &fixture.peer.principal_id,
        VIEWER,
    )
    .await;
    let mixed = vec![
        memory_resource(&allowed_store, Some("read_only")),
        memory_resource(&denied_store, Some("read_write")),
    ];
    if shared {
        let (status, body) = post_session(&fixture, &fixture.peer.key, mixed, &[]).await;
        assert_eq!(status, StatusCode::OK, "shared mixed memory: {body}");
    } else {
        expect_rejected_without_side_effects(
            &fixture,
            &fixture.peer.key,
            mixed,
            &[],
            StatusCode::FORBIDDEN,
            "permission_error",
        )
        .await;
    }

    // Multiple mixed resource kinds, including a GitHub repository with no
    // target privacy ACL, mount together and keep the token out of responses.
    let multiple_file = upload_file(&fixture.router, &fixture.owner.key, "multiple.txt").await;
    let multiple_store =
        create_memory_store(&fixture.router, &fixture.owner.key, "multiple-store").await;
    let (status, created) = post_session(
        &fixture,
        &fixture.owner.key,
        vec![
            file_resource(&multiple_file),
            memory_resource(&multiple_store, Some("read_write")),
            github_resource("https://github.com/example/mounts.git", "ghp_mount_secret"),
        ],
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    assert_eq!(created["resources"].as_array().expect("resources").len(), 3);
    assert!(!created.to_string().contains("ghp_mount_secret"));
}

#[tokio::test]
async fn session_create_mount_targets_follow_profile_visibility() {
    for profile in IsolationProfile::ALL {
        assert_baseline_and_owner_null(profile).await;
        assert_grants_and_roles(profile).await;
        assert_validation_errors_and_mixed_resources(profile).await;
    }
}

#[tokio::test]
async fn session_create_mount_denials_keep_existing_validation_precedence() {
    let fixture = fixture(IsolationProfile::OwnerScoped).await;
    let ws = fixture.context.workspace_id.clone();
    let file = upload_file(&fixture.router, &fixture.owner.key, "precedence.txt").await;

    // Missing mount_path and access shape errors remain 400 before target
    // authorization, even for an invisible target.
    let (status, body) = send(
        &fixture.router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(&fixture.peer.key),
        Some(session_body(
            &fixture.agent_id,
            &fixture.environment_id,
            vec![json!({"type": "file", "file_id": file, "mount_path": "relative"})],
        )),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    // Unknown resource kinds stay 400 through request validation.
    let (status, body) = send(
        &fixture.router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(&fixture.peer.key),
        Some(session_body(
            &fixture.agent_id,
            &fixture.environment_id,
            vec![json!({"type": "secret"})],
        )),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    // A hidden target on a missing session still returns 404 and writes no row.
    expect_error(
        &fixture.router,
        "POST",
        "/v1/sessions/sesn_missing/resources",
        &fixture.owner.key,
        Some(file_resource(&file)),
        StatusCode::NOT_FOUND,
        "not_found_error",
    )
    .await;
    let _ = ws;
}
