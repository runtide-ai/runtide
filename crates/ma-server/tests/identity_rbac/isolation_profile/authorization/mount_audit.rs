// SPDX-License-Identifier: Apache-2.0

//! Structured audit rows for session mount target authorization.

use axum::http::StatusCode;
use ma_domain::authorization::IsolationProfile;
use serde_json::{Value, json};

use super::support::{
    BREAK_GLASS, OPERATOR, VIEWER, audit_rows, create_memory_store, file_resource, fixture,
    memory_resource, set_grant, upload_file,
};
use crate::common::{Auth, send};

async fn post_session(
    fixture: &super::support::Fixture,
    key: &str,
    resources: Vec<Value>,
    headers: &[(&str, &str)],
) -> (StatusCode, Value) {
    send(
        &fixture.router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(key),
        Some(json!({
            "agent": fixture.agent_id,
            "environment_id": fixture.environment_id,
            "resources": resources,
        })),
        headers,
    )
    .await
}

#[tokio::test]
async fn session_create_mount_allows_and_denials_are_audited() {
    let fixture = fixture(IsolationProfile::OwnerScoped).await;
    let ws = fixture.context.workspace_id.clone();

    let granted_file = upload_file(&fixture.router, &fixture.owner.key, "audit-grant.txt").await;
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
    let (status, body) = post_session(
        &fixture,
        &fixture.peer.key,
        vec![file_resource(&granted_file)],
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let rows = audit_rows(
        &fixture.context.store,
        &ws,
        "file.view",
        Some(&granted_file),
    )
    .await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].outcome, "allow");
    assert_eq!(rows[0].reason.as_deref(), Some("grant"));
    assert_eq!(rows[0].isolation_action.as_deref(), Some("owner_view"));
    assert_eq!(
        rows[0].principal_id.as_deref(),
        Some(fixture.peer.principal_id.as_str())
    );
    assert_eq!(
        rows[0].subject_id.as_deref(),
        Some(fixture.owner.principal_id.as_str())
    );

    let own_file = upload_file(&fixture.router, &fixture.owner.key, "audit-own.txt").await;
    let (status, body) = post_session(
        &fixture,
        &fixture.owner.key,
        vec![file_resource(&own_file)],
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(
        audit_rows(&fixture.context.store, &ws, "file.view", Some(&own_file))
            .await
            .is_empty()
    );

    let granted_store =
        create_memory_store(&fixture.router, &fixture.owner.key, "audit-store").await;
    set_grant(
        &fixture.context.store,
        &ws,
        "memory_store",
        &granted_store,
        "principal",
        &fixture.peer.principal_id,
        OPERATOR,
    )
    .await;
    let (status, body) = post_session(
        &fixture,
        &fixture.peer.key,
        vec![memory_resource(&granted_store, Some("read_write"))],
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let rows = audit_rows(
        &fixture.context.store,
        &ws,
        "memory_store.use",
        Some(&granted_store),
    )
    .await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].reason.as_deref(), Some("grant"));
    assert_eq!(rows[0].isolation_action.as_deref(), Some("owner_view"));

    // Viewer denial on a writable mount writes a visible deny audit row.
    let viewer_store =
        create_memory_store(&fixture.router, &fixture.owner.key, "audit-viewer").await;
    set_grant(
        &fixture.context.store,
        &ws,
        "memory_store",
        &viewer_store,
        "principal",
        &fixture.peer.principal_id,
        VIEWER,
    )
    .await;
    let (status, body) = post_session(
        &fixture,
        &fixture.peer.key,
        vec![memory_resource(&viewer_store, Some("read_write"))],
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let rows = audit_rows(
        &fixture.context.store,
        &ws,
        "memory_store.use",
        Some(&viewer_store),
    )
    .await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].outcome, "deny");
    assert_eq!(rows[0].isolation_action.as_deref(), Some("access_denied"));

    // Admin implicit override is audited in owner_scoped.
    let admin_file = upload_file(&fixture.router, &fixture.owner.key, "audit-admin.txt").await;
    let (status, body) = post_session(
        &fixture,
        &fixture.admin.key,
        vec![file_resource(&admin_file)],
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let rows = audit_rows(&fixture.context.store, &ws, "file.view", Some(&admin_file)).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].reason.as_deref(), Some("admin_override"));
    assert_eq!(rows[0].isolation_action.as_deref(), Some("owner_view"));

    // Owner-null targets are not audited as non-owner access.
    let null_file = upload_file(&fixture.router, &fixture.service_key, "audit-null.txt").await;
    let (status, body) = post_session(
        &fixture,
        &fixture.service_key,
        vec![file_resource(&null_file)],
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(
        audit_rows(&fixture.context.store, &ws, "file.view", Some(&null_file))
            .await
            .is_empty()
    );

    // Strict profile: invisible without break-glass (no audit), allowed and
    // audited with a valid break-glass header and reason.
    let strict = super::support::fixture(IsolationProfile::OwnerScopedStrict).await;
    let strict_ws = strict.context.workspace_id.clone();
    let strict_file = upload_file(&strict.router, &strict.owner.key, "strict.txt").await;
    let (status, body) = post_session(
        &strict,
        &strict.admin.key,
        vec![file_resource(&strict_file)],
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert!(
        audit_rows(
            &strict.context.store,
            &strict_ws,
            "file.view",
            Some(&strict_file)
        )
        .await
        .is_empty()
    );
    let (status, body) = post_session(
        &strict,
        &strict.admin.key,
        vec![file_resource(&strict_file)],
        BREAK_GLASS,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let rows = audit_rows(
        &strict.context.store,
        &strict_ws,
        "file.view",
        Some(&strict_file),
    )
    .await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].reason.as_deref(), Some("break_glass"));
    assert_eq!(rows[0].isolation_action.as_deref(), Some("break_glass"));
    assert_eq!(
        rows[0]
            .details
            .as_ref()
            .and_then(|details| details.get("break_glass_reason"))
            .and_then(Value::as_str),
        Some("incident-99")
    );
}
