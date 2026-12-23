// SPDX-License-Identifier: Apache-2.0

//! Canonical Admin principal query filtering, workspace isolation, and removed
//! alias checks.

mod runtime_settings;

use axum::http::StatusCode;
use ma_api::ids::{IdPrefix, new_id};
use serde_json::json;

use crate::common::{Auth, SetupOptions, TestServer, assert_error, send};
use crate::support::db::unique;

/// Creates an active mapped human owner member for `issuer` plus an active
/// human owner membership peer, so membership-based owner guards consider the
/// workspace to retain an active human owner.
pub(crate) async fn create_oidc_owner_with_active_human_peer(
    store: &ma_store::Store,
    workspace_id: &str,
    issuer: &str,
) -> String {
    let oidc_principal_id = crate::common::create_human_member(
        store,
        workspace_id,
        issuer,
        "oidc-owner-sub",
        "OIDC Owner",
        "owner",
    )
    .await;
    let human_subject = unique("human-owner-subject");
    crate::common::create_human_member(
        store,
        workspace_id,
        issuer,
        &human_subject,
        "Active Human Owner",
        "owner",
    )
    .await;
    oidc_principal_id
}

#[tokio::test]
async fn canonical_principal_filters_isolation_and_removed_aliases() {
    let server = TestServer::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let router = &server.router;
    let admin_key = &server.admin_key;
    let workspace_id = &server.workspace_id;

    let (status, listed) = send(
        router,
        "GET",
        "/v1/runtide/admin/principals",
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    let bootstrap_principal = listed["data"]
        .as_array()
        .expect("principals data")
        .iter()
        .find(|principal| principal["kind"] == "service_account")
        .expect("bootstrap principal");

    let (status, filtered) = send(
        router,
        "GET",
        "/v1/runtide/admin/principals?kind=service_account",
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{filtered}");
    let service_accounts = filtered["data"].as_array().expect("service account data");
    assert!(!service_accounts.is_empty());
    assert!(
        service_accounts
            .iter()
            .all(|principal| principal["kind"] == "service_account")
    );
    assert!(
        service_accounts
            .iter()
            .any(|principal| principal["id"] == bootstrap_principal["id"])
    );

    let alice_issuer = format!("https://issuer-{}.example", unique("canonical"));
    let alice_subject = unique("alice");
    let alice_id = new_id(IdPrefix::Principal);
    sqlx::query(
        "INSERT INTO principals \
         (id, organization_id, workspace_id, kind, display_name, \
          identity_provider, external_subject) \
         VALUES ($1, 'org_default', $2, 'user', 'Alice Example', $3, $4)",
    )
    .bind(&alice_id)
    .bind(workspace_id)
    .bind(&alice_issuer)
    .bind(&alice_subject)
    .execute(server.store.pool())
    .await
    .expect("seed mapped user");
    sqlx::query(
        "INSERT INTO principal_roles (principal_id, workspace_id, role) \
         VALUES ($1, $2, 'developer')",
    )
    .bind(&alice_id)
    .bind(workspace_id)
    .execute(server.store.pool())
    .await
    .expect("seed mapped user role");
    let alice_id = alice_id.as_str();
    let (status, users_only) = send(
        router,
        "GET",
        "/v1/runtide/admin/principals?kind=user",
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{users_only}");
    let user_rows = users_only["data"].as_array().expect("user data");
    assert!(
        user_rows
            .iter()
            .any(|principal| principal["id"] == alice_id)
    );
    assert!(
        user_rows
            .iter()
            .all(|principal| principal["kind"] == "user")
    );

    let (status, system_principal) = send(
        router,
        "POST",
        "/v1/runtide/admin/principals",
        Auth::ApiKey(admin_key),
        Some(json!({"kind": "system", "display_name": "Scheduler", "role": "viewer"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{system_principal}");
    let system_id = system_principal["id"].as_str().expect("system id");
    let (status, systems_only) = send(
        router,
        "GET",
        "/v1/runtide/admin/principals?kind=system",
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{systems_only}");
    let system_rows = systems_only["data"].as_array().expect("system data");
    assert!(
        system_rows
            .iter()
            .all(|principal| principal["kind"] == "system")
    );
    assert!(
        system_rows
            .iter()
            .any(|principal| principal["id"] == system_id)
    );

    for bad_query in [
        "/v1/runtide/admin/principals?kind=bogus",
        "/v1/runtide/admin/principals?kind=user&kind=service_account",
        "/v1/runtide/admin/principals?unknown=1",
    ] {
        let (status, body) =
            send(router, "GET", bad_query, Auth::ApiKey(admin_key), None, &[]).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad_query}: {body}");
    }

    let (status, bad_body) = send(
        router,
        "POST",
        "/v1/runtide/admin/principals",
        Auth::ApiKey(admin_key),
        Some(json!({"kind": "robot"})),
        &[],
    )
    .await;
    assert_error(
        status,
        StatusCode::BAD_REQUEST,
        &bad_body,
        "invalid_request_error",
        "principal kind must be user, service_account, or system",
    );

    for (method, path) in [
        ("GET", "/v1/runtide/admin/service_accounts".to_owned()),
        (
            "POST",
            format!("/v1/runtide/admin/principals/{alice_id}/disable"),
        ),
        (
            "POST",
            format!("/v1/runtide/admin/principals/{alice_id}/roles/admin/revoke"),
        ),
        (
            "GET",
            format!("/v1/runtide/admin/workspaces/{workspace_id}/principals"),
        ),
        (
            "GET",
            format!("/v1/runtide/admin/workspaces/{workspace_id}/audit_log"),
        ),
        ("POST", "/v1/runtide/admin/workspaces/archive".to_owned()),
    ] {
        let (status, body) = send(router, method, &path, Auth::ApiKey(admin_key), None, &[]).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{method} {path}: {body}");
    }

    let (status, issued) = send(
        router,
        "POST",
        "/v1/runtide/admin/api_keys",
        Auth::ApiKey(admin_key),
        Some(json!({"scopes": ["workspace_read"]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{issued}");
    let key_id = issued["id"].as_str().expect("key id");
    let (status, removed_workspace_key) = send(
        router,
        "DELETE",
        &format!("/v1/runtide/admin/workspaces/{workspace_id}/api-keys/{key_id}"),
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{removed_workspace_key}");

    let other = TestServer::connect(SetupOptions::new(true, 1024 * 1024)).await;
    let (status, other_principal) = send(
        &other.router,
        "POST",
        "/v1/runtide/admin/principals",
        Auth::ApiKey(&other.admin_key),
        Some(json!({"kind": "system", "display_name": "Other Workspace", "role": "viewer"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{other_principal}");
    let other_principal_id = other_principal["id"].as_str().expect("other principal id");
    let (status, current_principals) = send(
        router,
        "GET",
        "/v1/runtide/admin/principals",
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{current_principals}");
    assert!(
        current_principals["data"]
            .as_array()
            .expect("principals data")
            .iter()
            .all(|principal| principal["id"] != other_principal_id)
    );
    let (status, body) = send(
        router,
        "GET",
        &format!(
            "/v1/runtide/admin/workspaces/{}/principals",
            other.workspace_id
        ),
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
}
