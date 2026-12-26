// SPDX-License-Identifier: Apache-2.0

use axum::Router;
use axum::http::StatusCode;
use ma_domain::authorization::IsolationProfile;
use serde_json::{Value, json};

use super::support::{
    Fixture, attach_file, create_session, fixture, primary_thread_id, upload_file,
};
use crate::common::{Auth, raw_send, send};

pub(super) async fn expect(
    router: &Router,
    method: &str,
    uri: &str,
    key: &str,
    body: Option<Value>,
    status: StatusCode,
    headers: &[(&str, &str)],
) -> Value {
    let (actual, response) = send(router, method, uri, Auth::ApiKey(key), body, headers).await;
    assert_eq!(actual, status, "{method} {uri}: {response}");
    response
}

pub(super) async fn expect_ok(
    router: &Router,
    method: &str,
    uri: &str,
    key: &str,
    body: Option<Value>,
) -> Value {
    expect(router, method, uri, key, body, StatusCode::OK, &[]).await
}

pub(super) async fn expect_error(
    router: &Router,
    method: &str,
    uri: &str,
    key: &str,
    body: Option<Value>,
    status: StatusCode,
    kind: &str,
) -> Value {
    let response = expect(router, method, uri, key, body, status, &[]).await;
    assert_eq!(response["type"], "error", "{method} {uri}: {response}");
    assert_eq!(
        response["error"]["type"], kind,
        "{method} {uri}: {response}"
    );
    response
}

async fn stream_status(
    router: &Router,
    uri: &str,
    key: &str,
    headers: &[(&str, &str)],
) -> StatusCode {
    let response = raw_send(router, "GET", uri, Auth::ApiKey(key), None, headers).await;
    let status = response.status();
    drop(response);
    status
}

async fn list_all_sessions(router: &Router, key: &str, limit: u32) -> Vec<String> {
    let mut page: Option<String> = None;
    let mut ids = Vec::new();
    loop {
        let uri = match &page {
            Some(cursor) => format!("/v1/sessions?limit={limit}&page={cursor}"),
            None => format!("/v1/sessions?limit={limit}"),
        };
        let body = expect_ok(router, "GET", &uri, key, None).await;
        for row in body["data"].as_array().expect("sessions data") {
            ids.push(row["id"].as_str().expect("session id").to_owned());
        }
        match body["next_page"].as_str() {
            Some(next) => page = Some(next.to_owned()),
            None => break,
        }
    }
    ids
}

async fn list_all_files(router: &Router, key: &str) -> Vec<String> {
    let mut page: Option<String> = None;
    let mut ids = Vec::new();
    loop {
        let uri = match &page {
            Some(cursor) => format!("/v1/files?after_id={cursor}&limit=2"),
            None => "/v1/files?limit=2".to_owned(),
        };
        let body = expect_ok(router, "GET", &uri, key, None).await;
        for row in body["data"].as_array().expect("files data") {
            ids.push(row["id"].as_str().expect("file id").to_owned());
        }
        if body["has_more"] == false {
            break;
        }
        page = body["last_id"].as_str().map(str::to_owned);
    }
    ids
}

pub(super) struct Resources {
    pub(super) s_read: String,
    pub(super) s_use: String,
    pub(super) s_edit: String,
    pub(super) s_delete: String,
    pub(super) s_extra1: String,
    pub(super) s_extra2: String,
    pub(super) s_peer: String,
    pub(super) s_null: String,
    pub(super) s_admin: String,
    pub(super) f_read: String,
    pub(super) f_delete: String,
    pub(super) f_extra: String,
    pub(super) f_null: String,
    pub(super) f_peer: String,
    pub(super) f_admin: String,
    pub(super) resource_id: String,
    pub(super) thread_id: String,
}

pub(super) async fn seed(fixture: &Fixture) -> Resources {
    let s_read = create_session(
        &fixture.router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let s_use = create_session(
        &fixture.router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let s_edit = create_session(
        &fixture.router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let s_delete = create_session(
        &fixture.router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let s_extra1 = create_session(
        &fixture.router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let s_extra2 = create_session(
        &fixture.router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let s_peer = create_session(
        &fixture.router,
        &fixture.peer.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let s_null = create_session(
        &fixture.router,
        &fixture.service_key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let s_admin = create_session(
        &fixture.router,
        &fixture.admin.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let f_read = upload_file(&fixture.router, &fixture.owner.key, "read.txt").await;
    let f_delete = upload_file(&fixture.router, &fixture.owner.key, "delete.txt").await;
    let f_extra = upload_file(&fixture.router, &fixture.owner.key, "extra.txt").await;
    let f_null = upload_file(&fixture.router, &fixture.service_key, "null.txt").await;
    let f_peer = upload_file(&fixture.router, &fixture.peer.key, "peer.txt").await;
    let f_admin = upload_file(&fixture.router, &fixture.admin.key, "admin.txt").await;
    let (status, attached) =
        attach_file(&fixture.router, &fixture.owner.key, &s_read, &f_read).await;
    assert_eq!(status, StatusCode::OK, "{attached}");
    let resource_id = attached["id"].as_str().expect("resource id").to_owned();
    let thread_id = primary_thread_id(
        &fixture.context.store,
        &fixture.context.workspace_id,
        &s_read,
    )
    .await;
    Resources {
        s_read,
        s_use,
        s_edit,
        s_delete,
        s_extra1,
        s_extra2,
        s_peer,
        s_null,
        s_admin,
        f_read,
        f_delete,
        f_extra,
        f_null,
        f_peer,
        f_admin,
        resource_id,
        thread_id,
    }
}

async fn assert_owner_baseline_and_lists(
    fixture: &Fixture,
    r: &Resources,
    profile: IsolationProfile,
) {
    let router = &fixture.router;
    let shared = profile == IsolationProfile::WorkspaceShared;
    for uri in [
        format!("/v1/sessions/{}", r.s_read),
        format!("/v1/sessions/{}/events", r.s_read),
        format!("/v1/sessions/{}/threads", r.s_read),
        format!("/v1/sessions/{}/threads/{}", r.s_read, r.thread_id),
        format!("/v1/sessions/{}/threads/{}/events", r.s_read, r.thread_id),
        format!("/v1/sessions/{}/resources", r.s_read),
        format!("/v1/sessions/{}/resources/{}", r.s_read, r.resource_id),
    ] {
        expect_ok(router, "GET", &uri, &fixture.owner.key, None).await;
    }
    expect_ok(
        router,
        "GET",
        &format!("/v1/files/{}", r.f_read),
        &fixture.owner.key,
        None,
    )
    .await;
    expect_ok(
        router,
        "GET",
        &format!("/v1/files/{}/content", r.f_read),
        &fixture.owner.key,
        None,
    )
    .await;
    assert_eq!(
        stream_status(
            router,
            &format!("/v1/sessions/{}/events/stream?replay=1", r.s_read),
            &fixture.owner.key,
            &[]
        )
        .await,
        StatusCode::OK
    );
    assert_eq!(
        stream_status(
            router,
            &format!("/v1/sessions/{}/events/stream", r.s_read),
            &fixture.owner.key,
            &[("last-event-id", "0")]
        )
        .await,
        StatusCode::OK
    );
    assert_eq!(
        stream_status(
            router,
            &format!(
                "/v1/sessions/{}/threads/{}/stream?replay=1",
                r.s_read, r.thread_id
            ),
            &fixture.owner.key,
            &[]
        )
        .await,
        StatusCode::OK
    );
    let sessions = list_all_sessions(router, &fixture.owner.key, 2).await;
    let mut sorted = sessions.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(
        sorted.len(),
        sessions.len(),
        "cursor pages must not duplicate rows"
    );
    for expected in [
        &r.s_read,
        &r.s_use,
        &r.s_edit,
        &r.s_delete,
        &r.s_extra1,
        &r.s_extra2,
        &r.s_null,
    ] {
        assert!(sessions.contains(expected), "owner list missing {expected}");
    }
    assert_eq!(
        sessions.contains(&r.s_peer),
        shared,
        "peer session list visibility"
    );
    assert_eq!(
        sessions.contains(&r.s_admin),
        shared,
        "admin session list visibility"
    );
    let files = list_all_files(router, &fixture.owner.key).await;
    for expected in [&r.f_read, &r.f_delete, &r.f_extra, &r.f_null] {
        assert!(
            files.contains(expected),
            "owner file list missing {expected}"
        );
    }
    assert_eq!(
        files.contains(&r.f_peer),
        shared,
        "peer file list visibility"
    );
    assert_eq!(
        files.contains(&r.f_admin),
        shared,
        "admin file list visibility"
    );
}

async fn assert_no_grant_peer(fixture: &Fixture, r: &Resources, profile: IsolationProfile) {
    let router = &fixture.router;
    let shared = profile == IsolationProfile::WorkspaceShared;
    let expected = if shared {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    };
    let kind = if shared { "success" } else { "not_found_error" };
    for uri in [
        format!("/v1/sessions/{}", r.s_read),
        format!("/v1/sessions/{}/events", r.s_read),
        format!("/v1/sessions/{}/threads", r.s_read),
        format!("/v1/sessions/{}/threads/{}", r.s_read, r.thread_id),
        format!("/v1/sessions/{}/threads/{}/events", r.s_read, r.thread_id),
        format!("/v1/sessions/{}/resources", r.s_read),
        format!("/v1/sessions/{}/resources/{}", r.s_read, r.resource_id),
        format!("/v1/files/{}", r.f_read),
        format!("/v1/files/{}/content", r.f_read),
    ] {
        let body = expect(router, "GET", &uri, &fixture.peer.key, None, expected, &[]).await;
        if !shared {
            assert_eq!(body["type"], "error", "{uri}: {body}");
            assert_eq!(body["error"]["type"], kind, "{uri}: {body}");
        }
    }
    for uri in [
        format!("/v1/sessions/{}/events/stream?replay=1", r.s_read),
        format!("/v1/sessions/{}/events/stream", r.s_read),
        format!(
            "/v1/sessions/{}/threads/{}/stream?replay=1",
            r.s_read, r.thread_id
        ),
    ] {
        let headers: &[(&str, &str)] = if uri.contains("replay=1") {
            &[]
        } else {
            &[("last-event-id", "0")]
        };
        let status = stream_status(router, &uri, &fixture.peer.key, headers).await;
        assert_eq!(status, expected, "{uri}");
    }
    if shared {
        expect_ok(
            router,
            "POST",
            &format!("/v1/sessions/{}/events", r.s_use),
            &fixture.peer.key,
            Some(json!({"events": [{"type": "user.interrupt"}]})),
        )
        .await;
        expect_ok(
            router,
            "POST",
            &format!("/v1/sessions/{}", r.s_edit),
            &fixture.peer.key,
            Some(json!({"title": "shared-peer-edit"})),
        )
        .await;
        let s_shared_archive = create_session(
            router,
            &fixture.peer.key,
            &fixture.agent_id,
            &fixture.environment_id,
        )
        .await;
        expect_ok(
            router,
            "POST",
            &format!("/v1/sessions/{s_shared_archive}/archive"),
            &fixture.peer.key,
            None,
        )
        .await;
    } else {
        for (method, uri, body) in [
            (
                "POST",
                format!("/v1/sessions/{}/events", r.s_use),
                Some(json!({"events": [{"type": "user.interrupt"}]})),
            ),
            (
                "POST",
                format!("/v1/sessions/{}", r.s_edit),
                Some(json!({"title": "denied"})),
            ),
            ("POST", format!("/v1/sessions/{}/archive", r.s_edit), None),
            ("DELETE", format!("/v1/sessions/{}", r.s_delete), None),
            ("DELETE", format!("/v1/files/{}", r.f_delete), None),
        ] {
            expect_error(
                router,
                method,
                &uri,
                &fixture.peer.key,
                body,
                StatusCode::NOT_FOUND,
                "not_found_error",
            )
            .await;
        }
    }
}

async fn assert_owner_null_visibility(fixture: &Fixture, r: &Resources, profile: IsolationProfile) {
    let router = &fixture.router;
    let shared = profile == IsolationProfile::WorkspaceShared;
    for key in [&fixture.peer.key, &fixture.service_key] {
        expect_ok(
            router,
            "GET",
            &format!("/v1/sessions/{}", r.s_null),
            key,
            None,
        )
        .await;
        expect_ok(
            router,
            "GET",
            &format!("/v1/sessions/{}/events", r.s_null),
            key,
            None,
        )
        .await;
        expect_ok(
            router,
            "GET",
            &format!("/v1/sessions/{}/threads", r.s_null),
            key,
            None,
        )
        .await;
        expect_ok(router, "GET", &format!("/v1/files/{}", r.f_null), key, None).await;
        expect_ok(
            router,
            "GET",
            &format!("/v1/files/{}/content", r.f_null),
            key,
            None,
        )
        .await;
    }
    // Service accounts see only owner-null or granted resources, never workspace_members grants.
    if shared {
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
            "GET",
            &format!("/v1/files/{}", r.f_read),
            &fixture.service_key,
            None,
        )
        .await;
    } else {
        expect_error(
            router,
            "GET",
            &format!("/v1/sessions/{}", r.s_read),
            &fixture.service_key,
            None,
            StatusCode::NOT_FOUND,
            "not_found_error",
        )
        .await;
        expect_error(
            router,
            "GET",
            &format!("/v1/files/{}", r.f_read),
            &fixture.service_key,
            None,
            StatusCode::NOT_FOUND,
            "not_found_error",
        )
        .await;
    }
}

async fn assert_viewer_owner_rbac_denied(fixture: &Fixture, _profile: IsolationProfile) {
    let router = &fixture.router;
    let s_viewer = create_session(
        router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let f_viewer = upload_file(router, &fixture.owner.key, "viewer.txt").await;
    sqlx::query("UPDATE sessions SET owner_subject_type = 'principal', owner_subject_id = $3 WHERE workspace_id = $1 AND id = $2")
        .bind(&fixture.context.workspace_id).bind(&s_viewer).bind(&fixture.viewer.principal_id)
        .execute(fixture.context.store.pool()).await.expect("reassign session owner");
    sqlx::query("UPDATE files SET owner_subject_type = 'principal', owner_subject_id = $3 WHERE workspace_id = $1 AND id = $2")
        .bind(&fixture.context.workspace_id).bind(&f_viewer).bind(&fixture.viewer.principal_id)
        .execute(fixture.context.store.pool()).await.expect("reassign file owner");
    expect_ok(
        router,
        "GET",
        &format!("/v1/sessions/{s_viewer}"),
        &fixture.viewer.key,
        None,
    )
    .await;
    expect_ok(
        router,
        "GET",
        &format!("/v1/files/{f_viewer}"),
        &fixture.viewer.key,
        None,
    )
    .await;
    // Workspace RBAC rejects viewer writes in every profile regardless of ownership.
    expect_error(
        router,
        "POST",
        &format!("/v1/sessions/{s_viewer}"),
        &fixture.viewer.key,
        Some(json!({"title": "no"})),
        StatusCode::FORBIDDEN,
        "permission_error",
    )
    .await;
    expect_error(
        router,
        "DELETE",
        &format!("/v1/files/{f_viewer}"),
        &fixture.viewer.key,
        None,
        StatusCode::FORBIDDEN,
        "permission_error",
    )
    .await;
}

#[tokio::test]
async fn sessions_and_files_authorization_matrix_across_profiles() {
    for profile in IsolationProfile::ALL {
        let fixture = fixture(profile).await;
        let r = seed(&fixture).await;
        assert_owner_baseline_and_lists(&fixture, &r, profile).await;
        assert_no_grant_peer(&fixture, &r, profile).await;
        assert_owner_null_visibility(&fixture, &r, profile).await;
        super::grants::assert_grant_matrix(&fixture, &r, profile).await;
        assert_viewer_owner_rbac_denied(&fixture, profile).await;
    }
}
