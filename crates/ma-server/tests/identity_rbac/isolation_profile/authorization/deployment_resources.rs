// SPDX-License-Identifier: Apache-2.0

//! Deployment and deployment-run authorization matrix, parent-deployment run
//! inheritance, grants, pagination, grant revocation, and structured audit tests.

use axum::http::StatusCode;
use ma_domain::authorization::IsolationProfile;
use serde_json::json;

use super::matrix::{expect_error, expect_ok};
use super::support::{
    BREAK_GLASS, EDITOR, Fixture, MANAGER, OPERATOR, VIEWER, active_grants, collect_paged,
    create_deployment, fixture, revoke_grants, set_grant,
};
use crate::common::{Auth, send};

async fn run_deployment(router: &axum::Router, key: &str, id: &str, status: StatusCode) -> String {
    let (actual, body) = send(
        router,
        "POST",
        &format!("/v1/deployments/{id}/run"),
        Auth::ApiKey(key),
        None,
        &[],
    )
    .await;
    assert_eq!(actual, status, "run deployment {id}: {body}");
    body["id"].as_str().map(str::to_owned).unwrap_or_default()
}

pub(super) async fn create_run(router: &axum::Router, key: &str, deployment_id: &str) -> String {
    let run_id = run_deployment(router, key, deployment_id, StatusCode::OK).await;
    assert!(run_id.starts_with("drun_"), "run id: {run_id}");
    run_id
}

pub(super) async fn send_with_break_glass(
    router: &axum::Router,
    method: &str,
    uri: &str,
    key: &str,
    body: Option<serde_json::Value>,
    status: StatusCode,
) -> serde_json::Value {
    let (actual, response) = send(router, method, uri, Auth::ApiKey(key), body, BREAK_GLASS).await;
    assert_eq!(actual, status, "{method} {uri}: {response}");
    response
}

async fn assert_owner_baseline(fixture: &Fixture, profile: IsolationProfile) {
    let router = &fixture.router;
    let shared = profile == IsolationProfile::WorkspaceShared;
    let owner_dep = create_deployment(
        router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
        "owner-dep",
    )
    .await;
    let peer_dep = create_deployment(
        router,
        &fixture.peer.key,
        &fixture.agent_id,
        &fixture.environment_id,
        "peer-dep",
    )
    .await;
    let null_dep = create_deployment(
        router,
        &fixture.service_key,
        &fixture.agent_id,
        &fixture.environment_id,
        "null-dep",
    )
    .await;
    let owner_run = create_run(router, &fixture.owner.key, &owner_dep).await;
    let peer_run = create_run(router, &fixture.peer.key, &peer_dep).await;
    let null_run = create_run(router, &fixture.service_key, &null_dep).await;

    expect_ok(
        router,
        "GET",
        &format!("/v1/deployments/{owner_dep}"),
        &fixture.owner.key,
        None,
    )
    .await;
    let deployments = collect_paged(router, &fixture.owner.key, "/v1/deployments", 2).await;
    let unique: std::collections::HashSet<_> = deployments.iter().collect();
    assert_eq!(
        unique.len(),
        deployments.len(),
        "cursor pages must not duplicate rows"
    );
    assert!(deployments.contains(&owner_dep));
    assert!(deployments.contains(&null_dep));
    assert_eq!(
        deployments.contains(&peer_dep),
        shared,
        "peer deployment list visibility"
    );

    // Deployment runs inherit the parent deployment predicate.
    expect_ok(
        router,
        "GET",
        &format!("/v1/deployment_runs/{owner_run}"),
        &fixture.owner.key,
        None,
    )
    .await;
    let runs = collect_paged(router, &fixture.owner.key, "/v1/deployment_runs", 2).await;
    let unique_runs: std::collections::HashSet<_> = runs.iter().collect();
    assert_eq!(
        unique_runs.len(),
        runs.len(),
        "run cursor pages must not duplicate rows"
    );
    assert!(runs.contains(&owner_run));
    assert!(runs.contains(&null_run));
    assert_eq!(runs.contains(&peer_run), shared, "peer run list visibility");

    // Non-owner without grant: 404 in owner-scoped; shared follows Workspace RBAC.
    let expected = if shared {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    };
    for (method, uri, body) in [
        ("GET", format!("/v1/deployments/{owner_dep}"), None),
        ("GET", format!("/v1/deployment_runs/{owner_run}"), None),
        (
            "POST",
            format!("/v1/deployments/{owner_dep}"),
            Some(json!({"name": "peer-edit"})),
        ),
        ("POST", format!("/v1/deployments/{owner_dep}/pause"), None),
        ("POST", format!("/v1/deployments/{owner_dep}/unpause"), None),
        ("POST", format!("/v1/deployments/{owner_dep}/run"), None),
        ("POST", format!("/v1/deployments/{owner_dep}/archive"), None),
    ] {
        let (status, response) = send(
            router,
            method,
            &uri,
            Auth::ApiKey(&fixture.peer.key),
            body,
            &[],
        )
        .await;
        assert_eq!(status, expected, "{method} {uri}: {response}");
        if !shared {
            assert_eq!(
                response["error"]["type"], "not_found_error",
                "{uri}: {response}"
            );
        }
    }

    // Owner-null deployments and their runs are workspace-visible; peers can run them.
    for key in [&fixture.peer.key, &fixture.service_key] {
        expect_ok(
            router,
            "GET",
            &format!("/v1/deployments/{null_dep}"),
            key,
            None,
        )
        .await;
        expect_ok(
            router,
            "GET",
            &format!("/v1/deployment_runs/{null_run}"),
            key,
            None,
        )
        .await;
    }
    create_run(router, &fixture.peer.key, &null_dep).await;
    if shared {
        expect_ok(
            router,
            "GET",
            &format!("/v1/deployments/{owner_dep}"),
            &fixture.service_key,
            None,
        )
        .await;
        expect_ok(
            router,
            "GET",
            &format!("/v1/deployment_runs/{owner_run}"),
            &fixture.service_key,
            None,
        )
        .await;
    } else {
        expect_error(
            router,
            "GET",
            &format!("/v1/deployments/{owner_dep}"),
            &fixture.service_key,
            None,
            StatusCode::NOT_FOUND,
            "not_found_error",
        )
        .await;
        expect_error(
            router,
            "GET",
            &format!("/v1/deployment_runs/{owner_run}"),
            &fixture.service_key,
            None,
            StatusCode::NOT_FOUND,
            "not_found_error",
        )
        .await;
    }
}

async fn assert_grants(fixture: &Fixture, profile: IsolationProfile) {
    let router = &fixture.router;
    let ws = &fixture.context.workspace_id;
    let shared = profile == IsolationProfile::WorkspaceShared;
    let strict = profile == IsolationProfile::OwnerScopedStrict;
    let dep_view = create_deployment(
        router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
        "view-dep",
    )
    .await;
    let view_run = create_run(router, &fixture.owner.key, &dep_view).await;
    set_grant(
        &fixture.context.store,
        ws,
        "deployment",
        &dep_view,
        "principal",
        &fixture.peer.principal_id,
        VIEWER,
    )
    .await;
    if shared {
        expect_ok(
            router,
            "GET",
            &format!("/v1/deployments/{dep_view}"),
            &fixture.peer.key,
            None,
        )
        .await;
        expect_ok(
            router,
            "GET",
            &format!("/v1/deployment_runs/{view_run}"),
            &fixture.peer.key,
            None,
        )
        .await;
        return;
    }

    // Viewer grant: deployment and run reads work; all writes are visibly denied.
    expect_ok(
        router,
        "GET",
        &format!("/v1/deployments/{dep_view}"),
        &fixture.peer.key,
        None,
    )
    .await;
    expect_ok(
        router,
        "GET",
        &format!("/v1/deployment_runs/{view_run}"),
        &fixture.peer.key,
        None,
    )
    .await;
    for (method, uri, body) in [
        (
            "POST",
            format!("/v1/deployments/{dep_view}"),
            Some(json!({"name": "viewer-no"})),
        ),
        ("POST", format!("/v1/deployments/{dep_view}/pause"), None),
        ("POST", format!("/v1/deployments/{dep_view}/unpause"), None),
        ("POST", format!("/v1/deployments/{dep_view}/archive"), None),
        ("POST", format!("/v1/deployments/{dep_view}/run"), None),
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

    // Operator grant: run (use) works; edit remains denied.
    let dep_use = create_deployment(
        router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
        "use-dep",
    )
    .await;
    set_grant(
        &fixture.context.store,
        ws,
        "deployment",
        &dep_use,
        "principal",
        &fixture.peer.principal_id,
        OPERATOR,
    )
    .await;
    create_run(router, &fixture.peer.key, &dep_use).await;
    expect_error(
        router,
        "POST",
        &format!("/v1/deployments/{dep_use}"),
        &fixture.peer.key,
        Some(json!({"name": "operator-no"})),
        StatusCode::FORBIDDEN,
        "permission_error",
    )
    .await;

    // Editor grant: update, pause, and unpause work.
    let dep_edit = create_deployment(
        router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
        "edit-dep",
    )
    .await;
    set_grant(
        &fixture.context.store,
        ws,
        "deployment",
        &dep_edit,
        "principal",
        &fixture.peer.principal_id,
        EDITOR,
    )
    .await;
    expect_ok(
        router,
        "POST",
        &format!("/v1/deployments/{dep_edit}"),
        &fixture.peer.key,
        Some(json!({"name": "edited-dep"})),
    )
    .await;
    expect_ok(
        router,
        "POST",
        &format!("/v1/deployments/{dep_edit}/pause"),
        &fixture.peer.key,
        None,
    )
    .await;
    expect_ok(
        router,
        "POST",
        &format!("/v1/deployments/{dep_edit}/unpause"),
        &fixture.peer.key,
        None,
    )
    .await;

    // Manager grant: update and archive; archive revokes active grants.
    let dep_archive = create_deployment(
        router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
        "archive-dep",
    )
    .await;
    let archive_run = create_run(router, &fixture.owner.key, &dep_archive).await;
    set_grant(
        &fixture.context.store,
        ws,
        "deployment",
        &dep_archive,
        "principal",
        &fixture.peer.principal_id,
        MANAGER,
    )
    .await;
    expect_ok(
        router,
        "POST",
        &format!("/v1/deployments/{dep_archive}"),
        &fixture.peer.key,
        Some(json!({"name": "manager-dep"})),
    )
    .await;
    expect_ok(
        router,
        "POST",
        &format!("/v1/deployments/{dep_archive}/archive"),
        &fixture.peer.key,
        None,
    )
    .await;
    assert_eq!(
        active_grants(&fixture.context.store, ws, "deployment", &dep_archive).await,
        0,
        "archiving a deployment must revoke active grants"
    );
    expect_error(
        router,
        "GET",
        &format!("/v1/deployments/{dep_archive}"),
        &fixture.peer.key,
        None,
        StatusCode::NOT_FOUND,
        "not_found_error",
    )
    .await;
    expect_error(
        router,
        "GET",
        &format!("/v1/deployment_runs/{archive_run}"),
        &fixture.peer.key,
        None,
        StatusCode::NOT_FOUND,
        "not_found_error",
    )
    .await;

    // workspace_members grants: human members only, ignored in strict.
    let dep_members = create_deployment(
        router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
        "members-dep",
    )
    .await;
    set_grant(
        &fixture.context.store,
        ws,
        "deployment",
        &dep_members,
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
        &format!("/v1/deployments/{dep_members}"),
        Auth::ApiKey(&fixture.peer.key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, expected_member, "workspace_members human: {body}");
    let (status, body) = send(
        router,
        "GET",
        &format!("/v1/deployments/{dep_members}"),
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
    revoke_grants(&fixture.context.store, ws, "deployment", &dep_members).await;
}

async fn assert_admin_and_viewer_owner(fixture: &Fixture, profile: IsolationProfile) {
    let router = &fixture.router;
    let strict = profile == IsolationProfile::OwnerScopedStrict;
    let dep = create_deployment(
        router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
        "admin-dep",
    )
    .await;
    let admin_status = if strict {
        StatusCode::NOT_FOUND
    } else {
        StatusCode::OK
    };
    let (status, body) = send(
        router,
        "GET",
        &format!("/v1/deployments/{dep}"),
        Auth::ApiKey(&fixture.admin.key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, admin_status, "admin deployment view: {body}");
    if strict {
        let (status, body) = send(
            router,
            "GET",
            &format!("/v1/deployments/{dep}"),
            Auth::ApiKey(&fixture.admin.key),
            None,
            &[
                ("x-runtide-break-glass", "true"),
                ("x-runtide-break-glass-reason", " "),
            ],
        )
        .await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "blank break-glass reason: {body}"
        );
        send_with_break_glass(
            router,
            "GET",
            &format!("/v1/deployments/{dep}"),
            &fixture.admin.key,
            None,
            StatusCode::OK,
        )
        .await;
        let updated = send_with_break_glass(
            router,
            "POST",
            &format!("/v1/deployments/{dep}"),
            &fixture.admin.key,
            Some(json!({"name": "break-glass-dep"})),
            StatusCode::OK,
        )
        .await;
        assert_eq!(updated["name"], "break-glass-dep");
    } else {
        let updated = expect_ok(
            router,
            "POST",
            &format!("/v1/deployments/{dep}"),
            &fixture.admin.key,
            Some(json!({"name": "admin-dep-edited"})),
        )
        .await;
        assert_eq!(updated["name"], "admin-dep-edited");
    }

    // Viewer owner still cannot write under Workspace RBAC.
    let viewer_dep = create_deployment(
        router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
        "viewer-dep",
    )
    .await;
    let viewer_run = create_run(router, &fixture.owner.key, &viewer_dep).await;
    sqlx::query(
        "UPDATE deployments SET owner_subject_type = 'principal', owner_subject_id = $3 \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&fixture.context.workspace_id)
    .bind(&viewer_dep)
    .bind(&fixture.viewer.principal_id)
    .execute(fixture.context.store.pool())
    .await
    .expect("reassign deployment owner");
    expect_ok(
        router,
        "GET",
        &format!("/v1/deployments/{viewer_dep}"),
        &fixture.viewer.key,
        None,
    )
    .await;
    expect_ok(
        router,
        "GET",
        &format!("/v1/deployment_runs/{viewer_run}"),
        &fixture.viewer.key,
        None,
    )
    .await;
    expect_error(
        router,
        "POST",
        &format!("/v1/deployments/{viewer_dep}"),
        &fixture.viewer.key,
        Some(json!({"name": "viewer-no"})),
        StatusCode::FORBIDDEN,
        "permission_error",
    )
    .await;
}

#[tokio::test]
async fn deployment_and_run_authorization_matrix_across_profiles() {
    for profile in IsolationProfile::ALL {
        let fixture = fixture(profile).await;
        assert_owner_baseline(&fixture, profile).await;
        assert_grants(&fixture, profile).await;
        assert_admin_and_viewer_owner(&fixture, profile).await;
    }
}
