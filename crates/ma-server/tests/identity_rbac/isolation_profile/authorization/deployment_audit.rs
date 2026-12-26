// SPDX-License-Identifier: Apache-2.0

//! Deployment and deployment-run authorization audit, cross-workspace, and
//! inherited run visibility tests.

use axum::http::StatusCode;
use ma_domain::authorization::IsolationProfile;
use serde_json::json;

use super::deployment_resources::{create_run, send_with_break_glass};
use super::matrix::{expect_error, expect_ok};
use super::support::{
    EDITOR, VIEWER, audit_rows, create_deployment, create_memory_store, file_resource, fixture,
    memory_resource, set_grant, upload_file,
};
use crate::common::{Auth, send};

#[tokio::test]
async fn deployment_authorization_audit_cross_workspace_and_run_inheritance() {
    let fixture = fixture(IsolationProfile::OwnerScoped).await;
    let ws = fixture.context.workspace_id.clone();
    let router = &fixture.router;
    let dep = create_deployment(
        router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
        "audit-dep",
    )
    .await;
    let run = create_run(router, &fixture.owner.key, &dep).await;

    let other = crate::common::TestContext::connect(crate::common::SetupOptions::new(
        true,
        4 * 1024 * 1024,
    ))
    .await;
    let other_router = super::support::router_for(&other, IsolationProfile::OwnerScoped);
    for uri in [
        format!("/v1/deployments/{dep}"),
        format!("/v1/deployment_runs/{run}"),
    ] {
        let (status, body) = send(
            &other_router,
            "GET",
            &uri,
            Auth::ApiKey(&other.admin_key),
            None,
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{uri}: {body}");
    }

    // Owner self-read and invisible 404 probes are not audited.
    expect_ok(
        router,
        "GET",
        &format!("/v1/deployments/{dep}"),
        &fixture.owner.key,
        None,
    )
    .await;
    assert!(
        audit_rows(&fixture.context.store, &ws, "deployment.view", Some(&dep))
            .await
            .is_empty()
    );
    expect_error(
        router,
        "GET",
        &format!("/v1/deployment_runs/{run}"),
        &fixture.peer.key,
        None,
        StatusCode::NOT_FOUND,
        "not_found_error",
    )
    .await;
    assert!(
        audit_rows(&fixture.context.store, &ws, "deployment.view", Some(&dep))
            .await
            .is_empty()
    );

    // Grant allow audit on the parent deployment for direct and run-inherited reads.
    set_grant(
        &fixture.context.store,
        &ws,
        "deployment",
        &dep,
        "principal",
        &fixture.peer.principal_id,
        VIEWER,
    )
    .await;
    expect_ok(
        router,
        "GET",
        &format!("/v1/deployment_runs/{run}"),
        &fixture.peer.key,
        None,
    )
    .await;
    let rows = audit_rows(&fixture.context.store, &ws, "deployment.view", Some(&dep)).await;
    let grant_row = rows
        .iter()
        .find(|row| row.principal_id.as_deref() == Some(fixture.peer.principal_id.as_str()))
        .expect("run read inherits deployment grant audit");
    assert_eq!(grant_row.outcome, "allow");
    assert_eq!(grant_row.reason.as_deref(), Some("grant"));
    assert_eq!(grant_row.resource_type.as_deref(), Some("deployment"));

    // Visible deny audit for a granted viewer attempting edit.
    expect_error(
        router,
        "POST",
        &format!("/v1/deployments/{dep}"),
        &fixture.peer.key,
        Some(json!({"name": "denied"})),
        StatusCode::FORBIDDEN,
        "permission_error",
    )
    .await;
    let rows = audit_rows(&fixture.context.store, &ws, "deployment.edit", Some(&dep)).await;
    assert_eq!(rows.len(), 1, "visible deny audit: {rows:?}");
    assert_eq!(rows[0].outcome, "deny");
    assert_eq!(rows[0].reason.as_deref(), Some("grant"));

    // Admin override list audit for deployments and deployment runs.
    expect_ok(
        router,
        "GET",
        "/v1/deployments?limit=2",
        &fixture.admin.key,
        None,
    )
    .await;
    expect_ok(
        router,
        "GET",
        "/v1/deployment_runs?limit=2",
        &fixture.admin.key,
        None,
    )
    .await;
    let list_rows = audit_rows(&fixture.context.store, &ws, "deployment.list", None).await;
    assert_eq!(
        list_rows.len(),
        2,
        "one audit row per list request: {list_rows:?}"
    );
    let operations: Vec<_> = list_rows
        .iter()
        .filter_map(|row| {
            row.details
                .as_ref()
                .and_then(|d| d.get("operation"))
                .and_then(|v| v.as_str())
        })
        .collect();
    assert!(operations.contains(&"list"), "{list_rows:?}");
    assert!(operations.contains(&"deployment_run_list"), "{list_rows:?}");
    assert!(
        list_rows
            .iter()
            .all(|row| row.reason.as_deref() == Some("admin_override"))
    );

    // Strict break-glass point audit.
    let strict = super::support::fixture(IsolationProfile::OwnerScopedStrict).await;
    let strict_ws = strict.context.workspace_id.clone();
    let strict_dep = create_deployment(
        &strict.router,
        &strict.owner.key,
        &strict.agent_id,
        &strict.environment_id,
        "strict-dep",
    )
    .await;
    let (status, body) = send(
        &strict.router,
        "GET",
        &format!("/v1/deployments/{strict_dep}"),
        Auth::ApiKey(&strict.admin.key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    send_with_break_glass(
        &strict.router,
        "GET",
        &format!("/v1/deployments/{strict_dep}"),
        &strict.admin.key,
        None,
        StatusCode::OK,
    )
    .await;
    let rows = audit_rows(
        &strict.context.store,
        &strict_ws,
        "deployment.view",
        Some(&strict_dep),
    )
    .await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].isolation_action.as_deref(), Some("break_glass"));
    assert_eq!(rows[0].reason.as_deref(), Some("break_glass"));
    assert_eq!(
        rows[0]
            .details
            .as_ref()
            .and_then(|d| d.get("break_glass_reason")),
        Some(&json!("incident-99"))
    );
}

#[tokio::test]
async fn deployment_target_allow_audits_survive_later_validation_failure() {
    let fixture = fixture(IsolationProfile::OwnerScoped).await;
    let ws = fixture.context.workspace_id.clone();
    let router = &fixture.router;
    let file = upload_file(router, &fixture.owner.key, "target.txt").await;
    let store = create_memory_store(router, &fixture.owner.key, "target-store").await;
    let (status, response) = send(
        router,
        "POST",
        &format!("/v1/memory_stores/{store}/archive"),
        Auth::ApiKey(&fixture.owner.key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "archive store: {response}");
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
    set_grant(
        &fixture.context.store,
        &ws,
        "memory_store",
        &store,
        "principal",
        &fixture.peer.principal_id,
        VIEWER,
    )
    .await;

    let count_deployments = || async {
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM deployments WHERE workspace_id = $1")
            .bind(&ws)
            .fetch_one(fixture.context.store.pool())
            .await
            .expect("deployment count")
    };
    let before = count_deployments().await;
    let resources = vec![
        file_resource(&file),
        memory_resource(&store, Some("read_only")),
    ];
    let (status, response) = send(
        router,
        "POST",
        "/v1/deployments",
        Auth::ApiKey(&fixture.peer.key),
        Some(json!({
            "name": "audit-dep",
            "agent": fixture.agent_id,
            "environment_id": fixture.environment_id,
            "initial_events": [{
                "type": "user.message",
                "content": [{"type": "text", "text": "start"}]
            }],
            "resources": resources,
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{response}");
    assert_eq!(
        response["error"]["type"], "invalid_request_error",
        "{response}"
    );
    assert_eq!(count_deployments().await, before);
    for (action, resource_id) in [("file.view", &file), ("memory_store.view", &store)] {
        let rows = audit_rows(&fixture.context.store, &ws, action, Some(resource_id)).await;
        assert!(
            rows.iter().any(|row| row.principal_id.as_deref()
                == Some(fixture.peer.principal_id.as_str())
                && row.outcome == "allow"),
            "archived target validation must not roll back prior target allow audits: {rows:?}"
        );
    }

    // The update path keeps target allow audits when parent edit succeeds but
    // replacement target validation fails.
    let deployment = create_deployment(
        router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
        "target-update",
    )
    .await;
    set_grant(
        &fixture.context.store,
        &ws,
        "deployment",
        &deployment,
        "principal",
        &fixture.peer.principal_id,
        EDITOR,
    )
    .await;
    let update_file = upload_file(router, &fixture.owner.key, "update-target.txt").await;
    set_grant(
        &fixture.context.store,
        &ws,
        "file",
        &update_file,
        "principal",
        &fixture.peer.principal_id,
        VIEWER,
    )
    .await;
    let (status, response) = send(
        router,
        "POST",
        &format!("/v1/deployments/{deployment}"),
        Auth::ApiKey(&fixture.peer.key),
        Some(json!({
            "resources": [
                file_resource(&update_file),
                memory_resource(&store, Some("read_only")),
            ],
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{response}");
    let rows = audit_rows(&fixture.context.store, &ws, "file.view", Some(&update_file)).await;
    assert!(
        rows.iter().any(|row| row.principal_id.as_deref()
            == Some(fixture.peer.principal_id.as_str())
            && row.outcome == "allow"),
        "update target validation must not roll back target allow audits: {rows:?}"
    );
}
