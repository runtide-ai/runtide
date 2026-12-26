// SPDX-License-Identifier: Apache-2.0

use axum::http::StatusCode;
use ma_domain::authorization::BUILTIN_VIEWER_ROLE;
use ma_domain::authorization::IsolationProfile;
use serde_json::{Value, json};

use super::support::{audit_rows, create_session, fixture, set_grant, upload_file};
use crate::common::{Auth, send};

const BREAK_GLASS: &[(&str, &str)] = &[
    ("x-runtide-break-glass", "true"),
    ("x-runtide-break-glass-reason", "  incident-42  "),
];

async fn expect_status(
    router: &axum::Router,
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

#[tokio::test]
async fn point_access_audits_override_break_glass_grant_and_visible_denial() {
    let owner_scoped = fixture(IsolationProfile::OwnerScoped).await;
    let ws = &owner_scoped.context.workspace_id;
    let router = &owner_scoped.router;
    let session = create_session(
        router,
        &owner_scoped.owner.key,
        &owner_scoped.agent_id,
        &owner_scoped.environment_id,
    )
    .await;
    let file = upload_file(router, &owner_scoped.owner.key, "audit.txt").await;

    // Owner self-read is not audited.
    expect_status(
        router,
        "GET",
        &format!("/v1/sessions/{session}"),
        &owner_scoped.owner.key,
        None,
        StatusCode::OK,
        &[],
    )
    .await;
    assert!(
        audit_rows(
            &owner_scoped.context.store,
            ws,
            "session.view",
            Some(&session)
        )
        .await
        .is_empty()
    );
    // Owner-null normal Workspace access is not audited.
    let null_session = create_session(
        router,
        &owner_scoped.service_key,
        &owner_scoped.agent_id,
        &owner_scoped.environment_id,
    )
    .await;
    expect_status(
        router,
        "GET",
        &format!("/v1/sessions/{null_session}"),
        &owner_scoped.peer.key,
        None,
        StatusCode::OK,
        &[],
    )
    .await;
    assert!(
        audit_rows(
            &owner_scoped.context.store,
            ws,
            "session.view",
            Some(&null_session)
        )
        .await
        .is_empty()
    );
    // Invisible-resource 404 is not audited.
    expect_status(
        router,
        "GET",
        &format!("/v1/sessions/{session}"),
        &owner_scoped.peer.key,
        None,
        StatusCode::NOT_FOUND,
        &[],
    )
    .await;
    assert!(
        audit_rows(
            &owner_scoped.context.store,
            ws,
            "session.view",
            Some(&session)
        )
        .await
        .is_empty()
    );

    // Implicit admin override in owner_scoped.
    expect_status(
        router,
        "GET",
        &format!("/v1/sessions/{session}"),
        &owner_scoped.admin.key,
        None,
        StatusCode::OK,
        &[],
    )
    .await;
    let rows = audit_rows(
        &owner_scoped.context.store,
        ws,
        "session.view",
        Some(&session),
    )
    .await;
    assert_eq!(
        rows.len(),
        1,
        "admin override must audit exactly once: {rows:?}"
    );
    let row = &rows[0];
    assert_eq!(row.outcome, "allow");
    assert_eq!(row.isolation_action.as_deref(), Some("owner_view"));
    assert_eq!(row.reason.as_deref(), Some("admin_override"));
    assert_eq!(
        row.principal_id.as_deref(),
        Some(owner_scoped.admin.principal_id.as_str())
    );
    assert!(
        row.user_id.is_some(),
        "human admin audit must record user_id"
    );
    assert_eq!(row.subject_type.as_deref(), Some("principal"));
    assert_eq!(
        row.subject_id.as_deref(),
        Some(owner_scoped.owner.principal_id.as_str())
    );
    assert!(
        row.request_id.is_some(),
        "audit must correlate with request id"
    );
    assert_eq!(row.resource_type.as_deref(), Some("session"));
    assert_eq!(row.resource_id.as_deref(), Some(session.as_str()));

    // Grant allow audit.
    set_grant(
        &owner_scoped.context.store,
        ws,
        "session",
        &session,
        "principal",
        &owner_scoped.peer.principal_id,
        BUILTIN_VIEWER_ROLE,
    )
    .await;
    expect_status(
        router,
        "GET",
        &format!("/v1/sessions/{session}"),
        &owner_scoped.peer.key,
        None,
        StatusCode::OK,
        &[],
    )
    .await;
    let rows = audit_rows(
        &owner_scoped.context.store,
        ws,
        "session.view",
        Some(&session),
    )
    .await;
    let grant_row = rows
        .iter()
        .find(|row| row.principal_id.as_deref() == Some(owner_scoped.peer.principal_id.as_str()))
        .expect("grant audit");
    assert_eq!(grant_row.outcome, "allow");
    assert_eq!(grant_row.isolation_action.as_deref(), Some("owner_view"));
    assert_eq!(grant_row.reason.as_deref(), Some("grant"));
    assert!(grant_row.user_id.is_some());
    assert!(grant_row.request_id.is_some());

    // Explicit visible denial audit (viewer grant cannot edit).
    expect_status(
        router,
        "POST",
        &format!("/v1/sessions/{session}"),
        &owner_scoped.peer.key,
        Some(json!({"title": "no"})),
        StatusCode::FORBIDDEN,
        &[],
    )
    .await;
    let rows = audit_rows(
        &owner_scoped.context.store,
        ws,
        "session.edit",
        Some(&session),
    )
    .await;
    assert_eq!(rows.len(), 1, "visible deny must audit: {rows:?}");
    let deny = &rows[0];
    assert_eq!(deny.outcome, "deny");
    assert_eq!(deny.isolation_action.as_deref(), Some("access_denied"));
    assert_eq!(deny.reason.as_deref(), Some("grant"));
    assert_eq!(
        deny.principal_id.as_deref(),
        Some(owner_scoped.peer.principal_id.as_str())
    );
    assert_eq!(
        deny.subject_id.as_deref(),
        Some(owner_scoped.owner.principal_id.as_str())
    );

    // File grant allow and deny audits.
    set_grant(
        &owner_scoped.context.store,
        ws,
        "file",
        &file,
        "principal",
        &owner_scoped.peer.principal_id,
        BUILTIN_VIEWER_ROLE,
    )
    .await;
    expect_status(
        router,
        "GET",
        &format!("/v1/files/{file}"),
        &owner_scoped.peer.key,
        None,
        StatusCode::OK,
        &[],
    )
    .await;
    let rows = audit_rows(&owner_scoped.context.store, ws, "file.view", Some(&file)).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].outcome, "allow");
    assert_eq!(rows[0].reason.as_deref(), Some("grant"));
    expect_status(
        router,
        "DELETE",
        &format!("/v1/files/{file}"),
        &owner_scoped.peer.key,
        None,
        StatusCode::FORBIDDEN,
        &[],
    )
    .await;
    let rows = audit_rows(&owner_scoped.context.store, ws, "file.delete", Some(&file)).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].outcome, "deny");
    assert_eq!(rows[0].reason.as_deref(), Some("grant"));

    // Strict break-glass audit includes the header reason and ignores invalid headers.
    let strict = fixture(IsolationProfile::OwnerScopedStrict).await;
    let strict_ws = &strict.context.workspace_id;
    let strict_router = &strict.router;
    let strict_session = create_session(
        strict_router,
        &strict.owner.key,
        &strict.agent_id,
        &strict.environment_id,
    )
    .await;
    expect_status(
        strict_router,
        "GET",
        &format!("/v1/sessions/{strict_session}"),
        &strict.admin.key,
        None,
        StatusCode::NOT_FOUND,
        &[],
    )
    .await;
    assert!(
        audit_rows(
            &strict.context.store,
            strict_ws,
            "session.view",
            Some(&strict_session)
        )
        .await
        .is_empty()
    );
    expect_status(
        strict_router,
        "GET",
        &format!("/v1/sessions/{strict_session}"),
        &strict.admin.key,
        None,
        StatusCode::NOT_FOUND,
        &[("x-runtide-break-glass", "true")],
    )
    .await;
    expect_status(
        strict_router,
        "GET",
        &format!("/v1/sessions/{strict_session}"),
        &strict.admin.key,
        None,
        StatusCode::NOT_FOUND,
        &[
            ("x-runtide-break-glass", "true"),
            ("x-runtide-break-glass-reason", "  "),
        ],
    )
    .await;
    expect_status(
        strict_router,
        "GET",
        &format!("/v1/sessions/{strict_session}"),
        &strict.admin.key,
        None,
        StatusCode::OK,
        BREAK_GLASS,
    )
    .await;
    let rows = audit_rows(
        &strict.context.store,
        strict_ws,
        "session.view",
        Some(&strict_session),
    )
    .await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].outcome, "allow");
    assert_eq!(rows[0].isolation_action.as_deref(), Some("break_glass"));
    assert_eq!(rows[0].reason.as_deref(), Some("break_glass"));
    assert_eq!(
        rows[0]
            .details
            .as_ref()
            .and_then(|details| details.get("break_glass_reason")),
        Some(&json!("incident-42"))
    );
}

#[tokio::test]
async fn list_access_audits_once_with_filter_context_and_skips_private_owners() {
    let scoped = fixture(IsolationProfile::OwnerScoped).await;
    let ws = &scoped.context.workspace_id;
    let router = &scoped.router;
    let owner_session = create_session(
        router,
        &scoped.owner.key,
        &scoped.agent_id,
        &scoped.environment_id,
    )
    .await;
    let null_session = create_session(
        router,
        &scoped.service_key,
        &scoped.agent_id,
        &scoped.environment_id,
    )
    .await;
    let owner_file = upload_file(router, &scoped.owner.key, "owner-list.txt").await;
    let null_file = upload_file(router, &scoped.service_key, "null-list.txt").await;
    let _ = (null_session, null_file);

    // Owner list containing only self and owner-null rows is not audited.
    let body = expect_status(
        router,
        "GET",
        "/v1/sessions?limit=50",
        &scoped.owner.key,
        None,
        StatusCode::OK,
        &[],
    )
    .await;
    assert!(
        body["data"]
            .as_array()
            .expect("sessions")
            .iter()
            .any(|row| row["id"] == owner_session)
    );
    assert!(
        audit_rows(&scoped.context.store, ws, "session.list", None)
            .await
            .is_empty()
    );
    expect_status(
        router,
        "GET",
        "/v1/files?limit=50",
        &scoped.owner.key,
        None,
        StatusCode::OK,
        &[],
    )
    .await;
    assert!(
        audit_rows(&scoped.context.store, ws, "file.list", None)
            .await
            .is_empty()
    );

    // Admin override list writes one row with filter context even for many resources.
    let before = audit_rows(&scoped.context.store, ws, "session.list", None)
        .await
        .len();
    expect_status(
        router,
        "GET",
        "/v1/sessions?limit=2&include_archived=true",
        &scoped.admin.key,
        None,
        StatusCode::OK,
        &[],
    )
    .await;
    let rows = audit_rows(&scoped.context.store, ws, "session.list", None).await;
    assert_eq!(
        rows.len(),
        before + 1,
        "admin list must emit exactly one audit row: {rows:?}"
    );
    let admin = rows
        .iter()
        .find(|row| row.principal_id.as_deref() == Some(scoped.admin.principal_id.as_str()))
        .expect("admin list audit");
    assert_eq!(admin.outcome, "allow");
    assert_eq!(admin.isolation_action.as_deref(), Some("owner_view"));
    assert_eq!(admin.reason.as_deref(), Some("admin_override"));
    assert_eq!(admin.resource_type.as_deref(), Some("session"));
    assert!(
        admin.resource_id.is_none(),
        "list audit has no single resource id"
    );
    assert!(admin.request_id.is_some());
    let details = admin.details.as_ref().expect("filter context");
    assert_eq!(details["operation"], "list");
    assert_eq!(details["limit"], 2);
    assert_eq!(details["include_archived"], true);

    // Grant-backed list audit fires once when a returned row is backed by a grant.
    set_grant(
        &scoped.context.store,
        ws,
        "session",
        &owner_session,
        "principal",
        &scoped.peer.principal_id,
        BUILTIN_VIEWER_ROLE,
    )
    .await;
    expect_status(
        router,
        "GET",
        "/v1/sessions?limit=50",
        &scoped.peer.key,
        None,
        StatusCode::OK,
        &[],
    )
    .await;
    let rows = audit_rows(&scoped.context.store, ws, "session.list", None).await;
    let grant_rows: Vec<_> = rows
        .iter()
        .filter(|row| row.principal_id.as_deref() == Some(scoped.peer.principal_id.as_str()))
        .collect();
    assert_eq!(
        grant_rows.len(),
        1,
        "grant list audit must be one row: {grant_rows:?}"
    );
    assert_eq!(grant_rows[0].outcome, "allow");
    assert_eq!(grant_rows[0].reason.as_deref(), Some("grant"));
    assert_eq!(
        grant_rows[0].isolation_action.as_deref(),
        Some("owner_view")
    );
    assert_eq!(
        grant_rows[0]
            .details
            .as_ref()
            .and_then(|details| details.get("operation")),
        Some(&json!("list"))
    );

    // File list grant audit.
    set_grant(
        &scoped.context.store,
        ws,
        "file",
        &owner_file,
        "principal",
        &scoped.peer.principal_id,
        BUILTIN_VIEWER_ROLE,
    )
    .await;
    expect_status(
        router,
        "GET",
        "/v1/files?limit=50",
        &scoped.peer.key,
        None,
        StatusCode::OK,
        &[],
    )
    .await;
    let rows = audit_rows(&scoped.context.store, ws, "file.list", None).await;
    assert_eq!(rows.len(), 1, "file list grant audit: {rows:?}");
    assert_eq!(rows[0].reason.as_deref(), Some("grant"));
    assert_eq!(
        rows[0]
            .details
            .as_ref()
            .and_then(|details| details.get("operation")),
        Some(&json!("list"))
    );

    // Strict break-glass list audit.
    let strict = fixture(IsolationProfile::OwnerScopedStrict).await;
    let strict_ws = &strict.context.workspace_id;
    let strict_router = &strict.router;
    create_session(
        strict_router,
        &strict.owner.key,
        &strict.agent_id,
        &strict.environment_id,
    )
    .await;
    expect_status(
        strict_router,
        "GET",
        "/v1/sessions?limit=10",
        &strict.admin.key,
        None,
        StatusCode::OK,
        BREAK_GLASS,
    )
    .await;
    let rows = audit_rows(&strict.context.store, strict_ws, "session.list", None).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].outcome, "allow");
    assert_eq!(rows[0].isolation_action.as_deref(), Some("break_glass"));
    assert_eq!(rows[0].reason.as_deref(), Some("break_glass"));
    assert_eq!(
        rows[0]
            .details
            .as_ref()
            .and_then(|details| details.get("break_glass_reason")),
        Some(&json!("incident-42"))
    );
}
