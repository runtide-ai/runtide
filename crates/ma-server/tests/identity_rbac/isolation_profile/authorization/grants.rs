// SPDX-License-Identifier: Apache-2.0

use axum::Router;
use axum::http::StatusCode;
use ma_domain::authorization::IsolationProfile;
use serde_json::{Value, json};

use super::matrix::{Resources, expect_error, expect_ok};
use super::support::{
    EDITOR, Fixture, MANAGER, OPERATOR, VIEWER, attach_file, create_session, primary_thread_id,
    revoke_grants, set_grant, upload_file,
};
use crate::common::{Auth, send};

async fn send_with_headers(
    router: &Router,
    method: &str,
    uri: &str,
    auth: Auth<'_>,
    body: Option<Value>,
    headers: &[(&str, &str)],
) -> (StatusCode, Value) {
    send(router, method, uri, auth, body, headers).await
}

pub(super) async fn assert_grant_matrix(
    fixture: &Fixture,
    r: &Resources,
    profile: IsolationProfile,
) {
    let router = &fixture.router;
    let strict = profile == IsolationProfile::OwnerScopedStrict;
    let ws = &fixture.context.workspace_id;
    if profile == IsolationProfile::WorkspaceShared {
        // Ownership and grants never filter workspace_shared decisions; RBAC governs.
        set_grant(
            &fixture.context.store,
            ws,
            "session",
            &r.s_read,
            "principal",
            &fixture.peer.principal_id,
            VIEWER,
        )
        .await;
        expect_ok(
            router,
            "GET",
            &format!("/v1/sessions/{}", r.s_read),
            &fixture.peer.key,
            None,
        )
        .await;
        expect_ok(
            router,
            "POST",
            &format!("/v1/sessions/{}", r.s_read),
            &fixture.peer.key,
            Some(json!({"title": "shared-grant-ignored"})),
        )
        .await;
        expect_ok(
            router,
            "GET",
            &format!("/v1/files/{}", r.f_read),
            &fixture.peer.key,
            None,
        )
        .await;
        expect_ok(
            router,
            "GET",
            &format!("/v1/sessions/{}", r.s_read),
            &fixture.service_key,
            None,
        )
        .await;
        expect_ok(
            router,
            "DELETE",
            &format!("/v1/files/{}", r.f_delete),
            &fixture.peer.key,
            None,
        )
        .await;
        expect_ok(
            router,
            "GET",
            &format!("/v1/sessions/{}", r.s_read),
            &fixture.admin.key,
            None,
        )
        .await;
        return;
    }

    // Session view grants: viewer can read bypass paths but not the attached file.
    set_grant(
        &fixture.context.store,
        ws,
        "session",
        &r.s_read,
        "principal",
        &fixture.peer.principal_id,
        VIEWER,
    )
    .await;
    expect_ok(
        router,
        "GET",
        &format!("/v1/sessions/{}", r.s_read),
        &fixture.peer.key,
        None,
    )
    .await;
    expect_ok(
        router,
        "GET",
        &format!("/v1/sessions/{}/events", r.s_read),
        &fixture.peer.key,
        None,
    )
    .await;
    expect_ok(
        router,
        "GET",
        &format!("/v1/sessions/{}/threads/{}", r.s_read, r.thread_id),
        &fixture.peer.key,
        None,
    )
    .await;
    expect_error(
        router,
        "GET",
        &format!("/v1/sessions/{}/resources/{}", r.s_read, r.resource_id),
        &fixture.peer.key,
        None,
        StatusCode::NOT_FOUND,
        "not_found_error",
    )
    .await;
    let listed = expect_ok(
        router,
        "GET",
        &format!("/v1/sessions/{}/resources", r.s_read),
        &fixture.peer.key,
        None,
    )
    .await;
    assert_eq!(
        listed["data"].as_array().expect("resources data").len(),
        0,
        "shared session must not expose an unattached-grant file: {listed}"
    );
    expect_error(
        router,
        "GET",
        &format!("/v1/files/{}", r.f_read),
        &fixture.peer.key,
        None,
        StatusCode::NOT_FOUND,
        "not_found_error",
    )
    .await;
    expect_error(
        router,
        "POST",
        &format!("/v1/sessions/{}", r.s_read),
        &fixture.peer.key,
        Some(json!({"title": "no"})),
        StatusCode::FORBIDDEN,
        "permission_error",
    )
    .await;
    expect_error(
        router,
        "POST",
        &format!("/v1/sessions/{}/events", r.s_read),
        &fixture.peer.key,
        Some(json!({"events": [{"type": "user.interrupt"}]})),
        StatusCode::FORBIDDEN,
        "permission_error",
    )
    .await;
    expect_error(
        router,
        "DELETE",
        &format!("/v1/sessions/{}", r.s_read),
        &fixture.peer.key,
        None,
        StatusCode::FORBIDDEN,
        "permission_error",
    )
    .await;
    expect_error(
        router,
        "POST",
        &format!("/v1/sessions/{}/threads/{}/archive", r.s_read, r.thread_id),
        &fixture.peer.key,
        None,
        StatusCode::FORBIDDEN,
        "permission_error",
    )
    .await;
    expect_error(
        router,
        "POST",
        &format!("/v1/sessions/{}/resources", r.s_read),
        &fixture.peer.key,
        Some(json!({"type": "file", "file_id": r.f_extra})),
        StatusCode::FORBIDDEN,
        "permission_error",
    )
    .await;
    expect_error(
        router,
        "DELETE",
        &format!("/v1/sessions/{}/resources/{}", r.s_read, r.resource_id),
        &fixture.peer.key,
        None,
        StatusCode::FORBIDDEN,
        "permission_error",
    )
    .await;

    // Use grant: operator can send events and mutate resources.
    set_grant(
        &fixture.context.store,
        ws,
        "session",
        &r.s_use,
        "principal",
        &fixture.peer.principal_id,
        OPERATOR,
    )
    .await;
    expect_ok(
        router,
        "POST",
        &format!("/v1/sessions/{}/events", r.s_use),
        &fixture.peer.key,
        Some(json!({"events": [{"type": "user.interrupt"}]})),
    )
    .await;
    let f_attach = upload_file(router, &fixture.peer.key, "attached.txt").await;
    let (status, attached) = attach_file(router, &fixture.peer.key, &r.s_use, &f_attach).await;
    assert_eq!(status, StatusCode::OK, "{attached}");
    let new_resource = attached["id"].as_str().expect("resource id").to_owned();
    let (status, updated) = send(
        router,
        "POST",
        &format!("/v1/sessions/{}/resources/{}", r.s_use, new_resource),
        Auth::ApiKey(&fixture.peer.key),
        Some(json!({"authorization_token": "token"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{updated}");
    expect_ok(
        router,
        "DELETE",
        &format!("/v1/sessions/{}/resources/{}", r.s_use, new_resource),
        &fixture.peer.key,
        None,
    )
    .await;

    // Edit grant: editor can PATCH and reach thread archive; operator cannot.
    set_grant(
        &fixture.context.store,
        ws,
        "session",
        &r.s_edit,
        "principal",
        &fixture.peer.principal_id,
        EDITOR,
    )
    .await;
    expect_ok(
        router,
        "POST",
        &format!("/v1/sessions/{}", r.s_edit),
        &fixture.peer.key,
        Some(json!({"title": "editor-edit"})),
    )
    .await;
    let edit_thread = primary_thread_id(&fixture.context.store, ws, &r.s_edit).await;
    let (status, archive) = send(
        router,
        "POST",
        &format!("/v1/sessions/{}/threads/{}/archive", r.s_edit, edit_thread),
        Auth::ApiKey(&fixture.peer.key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{archive}");
    set_grant(
        &fixture.context.store,
        ws,
        "session",
        &r.s_edit,
        "principal",
        &fixture.peer.principal_id,
        OPERATOR,
    )
    .await;
    expect_error(
        router,
        "POST",
        &format!("/v1/sessions/{}", r.s_edit),
        &fixture.peer.key,
        Some(json!({"title": "operator-no"})),
        StatusCode::FORBIDDEN,
        "permission_error",
    )
    .await;

    // Delete grant: manager can delete; editor cannot.
    set_grant(
        &fixture.context.store,
        ws,
        "session",
        &r.s_delete,
        "principal",
        &fixture.peer.principal_id,
        MANAGER,
    )
    .await;
    expect_ok(
        router,
        "DELETE",
        &format!("/v1/sessions/{}", r.s_delete),
        &fixture.peer.key,
        None,
    )
    .await;
    let s_delete2 = create_session(
        router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    set_grant(
        &fixture.context.store,
        ws,
        "session",
        &s_delete2,
        "principal",
        &fixture.peer.principal_id,
        EDITOR,
    )
    .await;
    expect_error(
        router,
        "DELETE",
        &format!("/v1/sessions/{s_delete2}"),
        &fixture.peer.key,
        None,
        StatusCode::FORBIDDEN,
        "permission_error",
    )
    .await;

    // File grants: viewer reads metadata/content; manager deletes; editor delete denied.
    set_grant(
        &fixture.context.store,
        ws,
        "file",
        &r.f_read,
        "principal",
        &fixture.peer.principal_id,
        VIEWER,
    )
    .await;
    expect_ok(
        router,
        "GET",
        &format!("/v1/files/{}", r.f_read),
        &fixture.peer.key,
        None,
    )
    .await;
    expect_ok(
        router,
        "GET",
        &format!("/v1/files/{}/content", r.f_read),
        &fixture.peer.key,
        None,
    )
    .await;
    set_grant(
        &fixture.context.store,
        ws,
        "file",
        &r.f_delete,
        "principal",
        &fixture.peer.principal_id,
        MANAGER,
    )
    .await;
    expect_ok(
        router,
        "DELETE",
        &format!("/v1/files/{}", r.f_delete),
        &fixture.peer.key,
        None,
    )
    .await;
    let f_delete2 = upload_file(router, &fixture.owner.key, "delete2.txt").await;
    set_grant(
        &fixture.context.store,
        ws,
        "file",
        &f_delete2,
        "principal",
        &fixture.peer.principal_id,
        EDITOR,
    )
    .await;
    expect_error(
        router,
        "DELETE",
        &format!("/v1/files/{f_delete2}"),
        &fixture.peer.key,
        None,
        StatusCode::FORBIDDEN,
        "permission_error",
    )
    .await;

    // workspace_members grants: human members receive them, service principals do not,
    // and strict profiles ignore legacy workspace_members grants on owned resources.
    let s_members = create_session(
        router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    set_grant(
        &fixture.context.store,
        ws,
        "session",
        &s_members,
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
        &format!("/v1/sessions/{s_members}"),
        Auth::ApiKey(&fixture.peer.key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, expected_member, "workspace_members human: {body}");
    let (status, body) = send(
        router,
        "GET",
        &format!("/v1/sessions/{s_members}"),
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
    revoke_grants(&fixture.context.store, ws, "session", &s_members).await;

    // Admin visibility and break-glass.
    let admin_get = if strict {
        StatusCode::NOT_FOUND
    } else {
        StatusCode::OK
    };
    let (status, body) = send(
        router,
        "GET",
        &format!("/v1/sessions/{}", r.s_read),
        Auth::ApiKey(&fixture.admin.key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, admin_get, "admin view: {body}");
    if strict {
        let (status, body) = send_with_headers(
            router,
            "GET",
            &format!("/v1/sessions/{}", r.s_read),
            Auth::ApiKey(&fixture.admin.key),
            None,
            &[
                ("x-runtide-break-glass", "true"),
                ("x-runtide-break-glass-reason", "  incident-7  "),
            ],
        )
        .await;
        assert_eq!(status, StatusCode::OK, "break-glass admin view: {body}");
        let (status, body) = send_with_headers(
            router,
            "GET",
            &format!("/v1/sessions/{}", r.s_read),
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
            "blank reason ignored: {body}"
        );
        let (status, body) = send_with_headers(
            router,
            "GET",
            &format!("/v1/sessions/{}", r.s_read),
            Auth::ApiKey(&fixture.admin.key),
            None,
            &[("x-runtide-break-glass", "true")],
        )
        .await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "missing reason ignored: {body}"
        );
        let (status, body) = send_with_headers(
            router,
            "POST",
            &format!("/v1/sessions/{}", r.s_edit),
            Auth::ApiKey(&fixture.admin.key),
            Some(json!({"title": "admin-bg"})),
            &[
                ("x-runtide-break-glass", "true"),
                ("x-runtide-break-glass-reason", "incident-8"),
            ],
        )
        .await;
        assert_eq!(status, StatusCode::OK, "break-glass admin edit: {body}");
    } else if profile == IsolationProfile::OwnerScoped {
        expect_ok(
            router,
            "POST",
            &format!("/v1/sessions/{}", r.s_edit),
            &fixture.admin.key,
            Some(json!({"title": "admin-override"})),
        )
        .await;
    }
}
