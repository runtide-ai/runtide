// SPDX-License-Identifier: Apache-2.0

//! OIDC cutover HTTP/DB coverage: workspace-selected OIDC selector/claim and
//! membership errors, archived-Workspace gating, and the 0056 disabled-principal
//! fixture invariant. Mounted from the shared Workspace Identity OIDC harness.

use axum::http::StatusCode;
use ma_api::ids::{IdPrefix, new_id};
use serde_json::json;
use time::OffsetDateTime;

use crate::common::{Auth, create_human_member, send};

use super::{OidcHarness, assert_coded};

fn workspace_token(harness: &OidcHarness, subject: &str, workspace_claim: Option<&str>) -> String {
    let now = OffsetDateTime::now_utc().unix_timestamp();
    let mut claims = json!({
        "iss": harness.issuer,
        "aud": harness.audience,
        "sub": subject,
        "name": "OIDC Human",
        "email": format!("{subject}@example.test"),
        "exp": now + 300,
        "nbf": now - 10,
    });
    if let Some(workspace_id) = workspace_claim {
        claims["workspace_id"] = json!(workspace_id);
    }
    crate::sign_oidc_token(&claims, Some(&harness.kid))
}

#[tokio::test]
async fn workspace_selected_oidc_selector_claim_assertion_and_membership_errors() {
    let harness = OidcHarness::new(true).await;
    let router = &harness.router;
    let store = &harness.context.store;
    let workspace_a = harness.context.workspace_id.clone();
    let admin_key = harness.context.admin_key.clone();

    let workspace_b = new_id(IdPrefix::Workspace);
    let (_, issued_b) = store
        .bootstrap_workspace(&workspace_b, &new_id(IdPrefix::ApiKey), &workspace_b, true)
        .await
        .expect("bootstrap workspace B");
    let key_b = issued_b.key;

    create_human_member(
        store,
        &workspace_a,
        &harness.issuer,
        "oidc-owner",
        "Owner",
        "owner",
    )
    .await;
    create_human_member(
        store,
        &workspace_a,
        &harness.issuer,
        "oidc-admin",
        "Admin",
        "admin",
    )
    .await;
    create_human_member(
        store,
        &workspace_a,
        &harness.issuer,
        "oidc-developer",
        "Developer",
        "developer",
    )
    .await;
    create_human_member(
        store,
        &workspace_a,
        &harness.issuer,
        "oidc-viewer",
        "Viewer",
        "viewer",
    )
    .await;

    let owner_token = workspace_token(&harness, "oidc-owner", None);
    let selector = [("x-runtide-workspace-id", workspace_a.as_str())];

    // Selector overrides a workspace claim; the claim is the default.
    let claimed_b = workspace_token(&harness, "oidc-owner", Some(&workspace_b));
    let (status, body) = send(
        router,
        "GET",
        "/v1/agents",
        Auth::Bearer(&claimed_b),
        None,
        &selector,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = send(
        router,
        "GET",
        "/v1/agents",
        Auth::Bearer(&claimed_b),
        None,
        &[],
    )
    .await;
    assert_coded(
        status,
        &body,
        StatusCode::FORBIDDEN,
        "workspace_not_accessible",
    );
    let claimed_a = workspace_token(&harness, "oidc-owner", Some(&workspace_a));
    let (status, body) = send(
        router,
        "GET",
        "/v1/agents",
        Auth::Bearer(&claimed_a),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // Missing selection and assertion-only requests never create a selection.
    let (status, body) = send(
        router,
        "GET",
        "/v1/agents",
        Auth::Bearer(&owner_token),
        None,
        &[],
    )
    .await;
    assert_coded(
        status,
        &body,
        StatusCode::BAD_REQUEST,
        "workspace_selection_required",
    );
    let (status, body) = send(
        router,
        "GET",
        "/v1/agents",
        Auth::Bearer(&owner_token),
        None,
        &[("anthropic-workspace-id", workspace_a.as_str())],
    )
    .await;
    assert_coded(
        status,
        &body,
        StatusCode::BAD_REQUEST,
        "workspace_selection_required",
    );
    let (status, body) = send(
        router,
        "GET",
        "/v1/agents",
        Auth::Bearer(&owner_token),
        None,
        &[
            ("x-runtide-workspace-id", workspace_a.as_str()),
            ("anthropic-workspace-id", workspace_b.as_str()),
        ],
    )
    .await;
    assert_coded(
        status,
        &body,
        StatusCode::FORBIDDEN,
        "workspace_not_accessible",
    );
    let (status, body) = send(
        router,
        "GET",
        "/v1/agents",
        Auth::Bearer(&owner_token),
        None,
        &[
            ("x-runtide-workspace-id", workspace_a.as_str()),
            ("anthropic-workspace-id", workspace_a.as_str()),
        ],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // The selector is non-authorizing: non-members and unknown workspaces fail.
    let nonmember_token = workspace_token(&harness, "oidc-nonmember", None);
    let (status, body) = send(
        router,
        "GET",
        "/v1/agents",
        Auth::Bearer(&nonmember_token),
        None,
        &selector,
    )
    .await;
    assert_coded(
        status,
        &body,
        StatusCode::FORBIDDEN,
        "workspace_not_accessible",
    );
    let (status, body) = send(
        router,
        "GET",
        "/v1/agents",
        Auth::Bearer(&owner_token),
        None,
        &[("x-runtide-workspace-id", "ws_missing_oidc")],
    )
    .await;
    assert_coded(
        status,
        &body,
        StatusCode::FORBIDDEN,
        "workspace_not_accessible",
    );

    // Cross-Workspace resource lookup remains 404 not_found_error.
    let (status, agent_b) = send(
        router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&key_b),
        Some(json!({"name": "workspace-b-agent", "model": "claude-sonnet-4-6"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent_b}");
    let agent_b_id = agent_b["id"].as_str().expect("agent id");
    let (status, body) = send(
        router,
        "GET",
        &format!("/v1/agents/{agent_b_id}"),
        Auth::Bearer(&owner_token),
        None,
        &selector,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

    // Removed and disabled memberships are both workspace_not_accessible.
    let removed_principal = create_human_member(
        store,
        &workspace_a,
        &harness.issuer,
        "oidc-removed",
        "Removed",
        "developer",
    )
    .await;
    let (status, removed) = send(
        router,
        "DELETE",
        &format!("/v1/runtide/admin/members/{removed_principal}"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{removed}");
    let removed_token = workspace_token(&harness, "oidc-removed", None);
    let (status, body) = send(
        router,
        "GET",
        "/v1/agents",
        Auth::Bearer(&removed_token),
        None,
        &selector,
    )
    .await;
    assert_coded(
        status,
        &body,
        StatusCode::FORBIDDEN,
        "workspace_not_accessible",
    );
    let disabled_principal = create_human_member(
        store,
        &workspace_a,
        &harness.issuer,
        "oidc-disabled",
        "Disabled",
        "developer",
    )
    .await;
    // Disabled principals are historical: the 0056 invariant requires their
    // membership to record the removal as well.
    sqlx::query("UPDATE principals SET disabled_at = now() WHERE id = $1")
        .bind(&disabled_principal)
        .execute(store.pool())
        .await
        .expect("disable principal");
    sqlx::query("UPDATE workspace_memberships SET removed_at = now() WHERE principal_id = $1")
        .bind(&disabled_principal)
        .execute(store.pool())
        .await
        .expect("remove membership matching disabled principal");
    let disabled_state: (bool, bool) = sqlx::query_as(
        "SELECT p.disabled_at IS NOT NULL, m.removed_at IS NOT NULL \
         FROM principals p \
         JOIN workspace_memberships m \
           ON m.workspace_id = p.workspace_id AND m.principal_id = p.id \
         WHERE p.id = $1",
    )
    .bind(&disabled_principal)
    .fetch_one(store.pool())
    .await
    .expect("disabled principal membership state");
    assert_eq!(
        disabled_state,
        (true, true),
        "disabled principal fixture must satisfy the 0056 membership invariant"
    );
    let disabled_token = workspace_token(&harness, "oidc-disabled", None);
    let (status, body) = send(
        router,
        "GET",
        "/v1/agents",
        Auth::Bearer(&disabled_token),
        None,
        &selector,
    )
    .await;
    assert_coded(
        status,
        &body,
        StatusCode::FORBIDDEN,
        "workspace_not_accessible",
    );
    // Membership roles drive admin access; token role claims never grant roles.
    let admin_token = workspace_token(&harness, "oidc-admin", None);
    let developer_token = workspace_token(&harness, "oidc-developer", None);
    let viewer_token = workspace_token(&harness, "oidc-viewer", None);
    let (status, body) = send(
        router,
        "GET",
        "/v1/runtide/admin/workspaces",
        Auth::Bearer(&admin_token),
        None,
        &selector,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = send(
        router,
        "GET",
        "/v1/runtide/admin/members",
        Auth::Bearer(&admin_token),
        None,
        &selector,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = send(
        router,
        "GET",
        "/v1/runtide/admin/members",
        Auth::Bearer(&developer_token),
        None,
        &selector,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let (status, body) = send(
        router,
        "GET",
        "/v1/runtide/admin/workspaces",
        Auth::Bearer(&viewer_token),
        None,
        &selector,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let (status, body) = send(
        router,
        "GET",
        "/v1/agents",
        Auth::Bearer(&viewer_token),
        None,
        &selector,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    harness.stop().await;
}

#[tokio::test]
async fn archived_workspace_gate_blocks_human_and_key_data_routes_but_keeps_context() {
    let harness = OidcHarness::new(true).await;
    let router = &harness.router;
    let store = &harness.context.store;
    let workspace_id = harness.context.workspace_id.clone();
    let admin_key = harness.context.admin_key.clone();
    create_human_member(
        store,
        &workspace_id,
        &harness.issuer,
        "oidc-archive-owner",
        "Archive Owner",
        "owner",
    )
    .await;
    let owner_token = workspace_token(&harness, "oidc-archive-owner", None);
    let selector = [("x-runtide-workspace-id", workspace_id.as_str())];

    let (status, body) = send(
        router,
        "GET",
        "/v1/agents",
        Auth::Bearer(&owner_token),
        None,
        &selector,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, workspace) = send(
        router,
        "GET",
        "/v1/runtide/admin/workspaces",
        Auth::Bearer(&owner_token),
        None,
        &selector,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{workspace}");

    sqlx::query("UPDATE workspaces SET archived_at = now() WHERE id = $1")
        .bind(&workspace_id)
        .execute(store.pool())
        .await
        .expect("archive workspace");

    for (method, path, body) in [
        ("GET", "/v1/agents".to_owned(), None),
        (
            "POST",
            "/v1/agents".to_owned(),
            Some(json!({"name": "denied", "model": "claude-sonnet-4-6"})),
        ),
        ("GET", "/v1/runtide/admin/workspaces".to_owned(), None),
        (
            "POST",
            "/v1/runtide/admin/invitations".to_owned(),
            Some(json!({"role": "developer"})),
        ),
    ] {
        let (status, archived) = send(
            router,
            method,
            &path,
            Auth::Bearer(&owner_token),
            body,
            &selector,
        )
        .await;
        assert_coded(
            status,
            &archived,
            StatusCode::FORBIDDEN,
            "workspace_archived",
        );
    }

    // Workspace API keys also fail the archive gate on data/admin routes.
    for path in ["/v1/agents", "/v1/runtide/admin/workspaces"] {
        let (status, archived) =
            send(router, "GET", path, Auth::ApiKey(&admin_key), None, &[]).await;
        assert_coded(
            status,
            &archived,
            StatusCode::FORBIDDEN,
            "workspace_archived",
        );
    }

    // Non-members never learn archive state; membership is checked first.
    let nonmember_token = workspace_token(&harness, "oidc-archive-nonmember", None);
    let (status, body) = send(
        router,
        "GET",
        "/v1/agents",
        Auth::Bearer(&nonmember_token),
        None,
        &selector,
    )
    .await;
    assert_coded(
        status,
        &body,
        StatusCode::FORBIDDEN,
        "workspace_not_accessible",
    );

    // Context and workspace list stay read-only readable for active members.
    let (status, context) = send(
        router,
        "GET",
        "/v1/runtide/context",
        Auth::Bearer(&owner_token),
        None,
        &selector,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{context}");
    assert_eq!(context["auth_source"], "oidc");
    assert!(!context["workspace"]["archived_at"].is_null());
    assert_eq!(context["capabilities"]["manage_members"], false);
    let (status, list) = send(
        router,
        "GET",
        "/v1/runtide/workspaces",
        Auth::Bearer(&owner_token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{list}");
    assert!(
        list["data"]
            .as_array()
            .expect("workspace list")
            .iter()
            .any(|row| row["id"] == workspace_id.as_str() && !row["archived_at"].is_null())
    );
    let (status, key_context) = send(
        router,
        "GET",
        "/v1/runtide/context",
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_coded(
        status,
        &key_context,
        StatusCode::FORBIDDEN,
        "workspace_archived",
    );
    harness.stop().await;
}
