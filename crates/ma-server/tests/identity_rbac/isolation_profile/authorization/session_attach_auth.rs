// SPDX-License-Identifier: Apache-2.0

//! Session resource attachment target authorization.
//!
//! `POST /v1/sessions/{id}/resources` requires session `use` and then the
//! caller's own action on the target file or memory store. Failures leave the
//! session revision and resource rows unchanged.

use axum::http::StatusCode;
use ma_domain::authorization::IsolationProfile;
use serde_json::Value;

use super::support::{
    BREAK_GLASS, Fixture, MANAGER, OPERATOR, VIEWER, audit_rows, create_memory_store,
    create_session, file_resource, fixture, memory_resource, session_resource_rows, set_grant,
    upload_file,
};
use crate::common::{Auth, send};

async fn attach(
    fixture: &Fixture,
    key: &str,
    session_id: &str,
    body: Value,
    headers: &[(&str, &str)],
) -> (StatusCode, Value) {
    send(
        &fixture.router,
        "POST",
        &format!("/v1/sessions/{session_id}/resources"),
        Auth::ApiKey(key),
        Some(body),
        headers,
    )
    .await
}

async fn session_revision(fixture: &Fixture, session_id: &str) -> i64 {
    sqlx::query_scalar("SELECT revision FROM sessions WHERE workspace_id = $1 AND id = $2")
        .bind(&fixture.context.workspace_id)
        .bind(session_id)
        .fetch_one(fixture.context.store.pool())
        .await
        .expect("session revision")
}

async fn expect_attach_rejected(
    fixture: &Fixture,
    key: &str,
    session_id: &str,
    body: Value,
    headers: &[(&str, &str)],
    status: StatusCode,
    kind: &str,
) {
    let rows_before = session_resource_rows(
        &fixture.context.store,
        &fixture.context.workspace_id,
        session_id,
    )
    .await;
    let revision_before = session_revision(fixture, session_id).await;
    let (actual, response) = attach(fixture, key, session_id, body, headers).await;
    assert_eq!(actual, status, "{response}");
    assert_eq!(response["error"]["type"], kind, "{response}");
    assert_eq!(
        session_resource_rows(
            &fixture.context.store,
            &fixture.context.workspace_id,
            session_id
        )
        .await,
        rows_before,
        "rejected attach must not insert a resource row: {response}"
    );
    assert_eq!(
        session_revision(fixture, session_id).await,
        revision_before,
        "rejected attach must not bump session revision: {response}"
    );
}

async fn owner_session_with_grant(fixture: &Fixture, role: &str) -> String {
    let session = create_session(
        &fixture.router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    set_grant(
        &fixture.context.store,
        &fixture.context.workspace_id,
        "session",
        &session,
        "principal",
        &fixture.peer.principal_id,
        role,
    )
    .await;
    session
}

async fn assert_baseline_and_session_use(profile: IsolationProfile) {
    let fixture = fixture(profile).await;
    let shared = profile == IsolationProfile::WorkspaceShared;
    let ws = fixture.context.workspace_id.clone();
    let file = upload_file(&fixture.router, &fixture.owner.key, "attach-owner.txt").await;
    let read_store = create_memory_store(&fixture.router, &fixture.owner.key, "attach-read").await;
    let write_store =
        create_memory_store(&fixture.router, &fixture.owner.key, "attach-write").await;

    // Owner self-attach succeeds with no target audit rows.
    let session = create_session(
        &fixture.router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let (status, body) = attach(
        &fixture,
        &fixture.owner.key,
        &session,
        file_resource(&file),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = attach(
        &fixture,
        &fixture.owner.key,
        &session,
        memory_resource(&write_store, Some("read_write")),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        session_resource_rows(&fixture.context.store, &ws, &session).await,
        2
    );
    assert!(
        audit_rows(&fixture.context.store, &ws, "file.view", Some(&file))
            .await
            .is_empty()
    );
    assert!(
        audit_rows(
            &fixture.context.store,
            &ws,
            "memory_store.use",
            Some(&write_store)
        )
        .await
        .is_empty()
    );

    // Session `use` alone never grants the attached target: hidden targets are
    // 404 in owner-scoped profiles and shared follows existing Workspace RBAC.
    let session = owner_session_with_grant(&fixture, OPERATOR).await;
    let hidden_status = if shared {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    };
    for body in [
        file_resource(&file),
        memory_resource(&read_store, Some("read_only")),
        memory_resource(&write_store, Some("read_write")),
    ] {
        if shared {
            let (status, response) = attach(&fixture, &fixture.peer.key, &session, body, &[]).await;
            assert_eq!(status, StatusCode::OK, "{response}");
        } else {
            expect_attach_rejected(
                &fixture,
                &fixture.peer.key,
                &session,
                body,
                &[],
                hidden_status,
                "not_found_error",
            )
            .await;
        }
    }

    // A collaborator may attach resources it can itself view, including
    // owner-null targets, and session use audit remains unchanged.
    let session = owner_session_with_grant(&fixture, OPERATOR).await;
    let peer_file = upload_file(&fixture.router, &fixture.peer.key, "attach-peer.txt").await;
    let null_file = upload_file(&fixture.router, &fixture.service_key, "attach-null.txt").await;
    let (status, body) = attach(
        &fixture,
        &fixture.peer.key,
        &session,
        file_resource(&peer_file),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = attach(
        &fixture,
        &fixture.peer.key,
        &session,
        file_resource(&null_file),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let rows = audit_rows(&fixture.context.store, &ws, "session.use", Some(&session)).await;
    if shared {
        assert!(
            rows.is_empty(),
            "workspace_shared grant access is not audited: {rows:?}"
        );
    } else {
        assert!(
            rows.iter()
                .any(|row| row.outcome == "allow" && row.reason.as_deref() == Some("grant")),
            "session use grant audit missing: {rows:?}"
        );
    }
    // Peer owns its uploaded file; attaching it is owner self-access.
    assert!(
        audit_rows(&fixture.context.store, &ws, "file.view", Some(&peer_file))
            .await
            .is_empty()
    );
    assert!(
        audit_rows(&fixture.context.store, &ws, "file.view", Some(&null_file))
            .await
            .is_empty()
    );

    // Manager grant on the session still does not grant hidden targets.
    if !shared {
        let session = owner_session_with_grant(&fixture, MANAGER).await;
        expect_attach_rejected(
            &fixture,
            &fixture.peer.key,
            &session,
            file_resource(&file),
            &[],
            StatusCode::NOT_FOUND,
            "not_found_error",
        )
        .await;
    }

    // Session viewer grant lacks `use` even when the target itself is granted.
    let viewer_session = create_session(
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
        &viewer_session,
        "principal",
        &fixture.peer.principal_id,
        VIEWER,
    )
    .await;
    let granted_file = upload_file(&fixture.router, &fixture.owner.key, "viewer-target.txt").await;
    set_grant(
        &fixture.context.store,
        &ws,
        "file",
        &granted_file,
        "principal",
        &fixture.peer.principal_id,
        VIEWER,
    )
    .await;
    if shared {
        let (status, body) = attach(
            &fixture,
            &fixture.peer.key,
            &viewer_session,
            file_resource(&granted_file),
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
    } else {
        expect_attach_rejected(
            &fixture,
            &fixture.peer.key,
            &viewer_session,
            file_resource(&granted_file),
            &[],
            StatusCode::FORBIDDEN,
            "permission_error",
        )
        .await;
    }
}

async fn assert_target_grants(profile: IsolationProfile) {
    let fixture = fixture(profile).await;
    let shared = profile == IsolationProfile::WorkspaceShared;
    let strict = profile == IsolationProfile::OwnerScopedStrict;
    let ws = fixture.context.workspace_id.clone();
    let file = upload_file(&fixture.router, &fixture.owner.key, "grant-file.txt").await;
    let read_store = create_memory_store(&fixture.router, &fixture.owner.key, "grant-read").await;
    let write_store = create_memory_store(&fixture.router, &fixture.owner.key, "grant-write").await;

    // Operator session + file viewer grant allows attach and audits the target.
    let session = owner_session_with_grant(&fixture, OPERATOR).await;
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
    let (status, body) = attach(
        &fixture,
        &fixture.peer.key,
        &session,
        file_resource(&file),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let rows = audit_rows(&fixture.context.store, &ws, "file.view", Some(&file)).await;
    if shared {
        assert!(
            rows.is_empty(),
            "workspace_shared grant access is not audited: {rows:?}"
        );
    } else {
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].outcome, "allow");
        assert_eq!(rows[0].reason.as_deref(), Some("grant"));
    }

    // Memory viewer grant allows read-only mount but denies writable mount 403
    // in owner-scoped profiles (shared ignores grants).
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
    let session = owner_session_with_grant(&fixture, OPERATOR).await;
    let (status, body) = attach(
        &fixture,
        &fixture.peer.key,
        &session,
        memory_resource(&read_store, Some("read_only")),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let session = owner_session_with_grant(&fixture, OPERATOR).await;
    if shared {
        let (status, body) = attach(
            &fixture,
            &fixture.peer.key,
            &session,
            memory_resource(&write_store, Some("read_write")),
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
    } else {
        expect_attach_rejected(
            &fixture,
            &fixture.peer.key,
            &session,
            memory_resource(&write_store, Some("read_write")),
            &[],
            StatusCode::FORBIDDEN,
            "permission_error",
        )
        .await;
        let rows = audit_rows(
            &fixture.context.store,
            &ws,
            "memory_store.use",
            Some(&write_store),
        )
        .await;
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].outcome, "deny");
        assert_eq!(rows[0].isolation_action.as_deref(), Some("access_denied"));
    }

    // Memory operator grant allows a writable mount.
    set_grant(
        &fixture.context.store,
        &ws,
        "memory_store",
        &write_store,
        "principal",
        &fixture.peer.principal_id,
        OPERATOR,
    )
    .await;
    let session = owner_session_with_grant(&fixture, OPERATOR).await;
    let (status, body) = attach(
        &fixture,
        &fixture.peer.key,
        &session,
        memory_resource(&write_store, Some("read_write")),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // workspace_members grant applies in owner_scoped, is ignored in strict.
    let members_file = upload_file(&fixture.router, &fixture.owner.key, "members-file.txt").await;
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
    let session = owner_session_with_grant(&fixture, OPERATOR).await;
    if shared || !strict {
        let (status, body) = attach(
            &fixture,
            &fixture.peer.key,
            &session,
            file_resource(&members_file),
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
    } else {
        expect_attach_rejected(
            &fixture,
            &fixture.peer.key,
            &session,
            file_resource(&members_file),
            &[],
            StatusCode::NOT_FOUND,
            "not_found_error",
        )
        .await;
    }

    // Archived memory stores keep the existing 400 INVALID_request once visible.
    let archived =
        create_memory_store(&fixture.router, &fixture.owner.key, "attach-archived").await;
    let (status, body) = send(
        &fixture.router,
        "POST",
        &format!("/v1/memory_stores/{archived}/archive"),
        Auth::ApiKey(&fixture.owner.key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let session = create_session(
        &fixture.router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    expect_attach_rejected(
        &fixture,
        &fixture.owner.key,
        &session,
        memory_resource(&archived, Some("read_only")),
        &[],
        StatusCode::BAD_REQUEST,
        "invalid_request_error",
    )
    .await;
    let session = owner_session_with_grant(&fixture, OPERATOR).await;
    expect_attach_rejected(
        &fixture,
        &fixture.peer.key,
        &session,
        memory_resource(&archived, Some("read_only")),
        &[],
        if shared {
            StatusCode::BAD_REQUEST
        } else {
            StatusCode::NOT_FOUND
        },
        if shared {
            "invalid_request_error"
        } else {
            "not_found_error"
        },
    )
    .await;
}

async fn assert_admin_attach(profile: IsolationProfile) {
    let fixture = fixture(profile).await;
    let shared = profile == IsolationProfile::WorkspaceShared;
    let strict = profile == IsolationProfile::OwnerScopedStrict;
    let file = upload_file(&fixture.router, &fixture.owner.key, "admin-attach.txt").await;
    let session = create_session(
        &fixture.router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    if strict {
        expect_attach_rejected(
            &fixture,
            &fixture.admin.key,
            &session,
            file_resource(&file),
            &[],
            StatusCode::NOT_FOUND,
            "not_found_error",
        )
        .await;
        let (status, body) = attach(
            &fixture,
            &fixture.admin.key,
            &session,
            file_resource(&file),
            BREAK_GLASS,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
    } else {
        let (status, body) = attach(
            &fixture,
            &fixture.admin.key,
            &session,
            file_resource(&file),
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    if !shared && !strict {
        let rows = audit_rows(
            &fixture.context.store,
            &fixture.context.workspace_id,
            "file.view",
            Some(&file),
        )
        .await;
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].reason.as_deref(), Some("admin_override"));
        assert_eq!(rows[0].isolation_action.as_deref(), Some("owner_view"));
    }
}

#[tokio::test]
async fn session_attach_targets_follow_profile_and_session_use() {
    for profile in IsolationProfile::ALL {
        assert_baseline_and_session_use(profile).await;
        assert_target_grants(profile).await;
        assert_admin_attach(profile).await;
    }
}
