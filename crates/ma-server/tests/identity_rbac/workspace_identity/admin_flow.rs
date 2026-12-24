// SPDX-License-Identifier: Apache-2.0

use axum::http::StatusCode;
use serde_json::json;

use crate::common::{Auth, send, send_with_headers};

use super::{OidcHarness, assert_coded};

#[tokio::test]
async fn admin_members_invitations_and_archived_workspace_flow() {
    let harness = OidcHarness::new(true).await;
    let router = &harness.router;
    let admin_key = &harness.context.admin_key;
    let workspace_id = harness.context.workspace_id.clone();
    let alice_token = harness.token("identity-member-alice", "Alice Member");
    let bob_token = harness.token("identity-member-bob", "Bob Member");
    let carol_token = harness.token("identity-member-carol", "Carol Member");
    let dave_token = harness.token("identity-member-dave", "Dave Member");

    // Admin invitation creation is secret issuance: coded idempotency rejection,
    // initial owner bootstrap, no token in list.
    let (status, empty) = send(
        router,
        "GET",
        "/v1/runtide/admin/invitations",
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{empty}");
    assert_eq!(empty["data"], json!([]));
    let (status, bad_role) = send(
        router,
        "POST",
        "/v1/runtide/admin/invitations",
        Auth::ApiKey(admin_key),
        Some(json!({"role": "viewer"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{bad_role}");
    let (status, coded_idem) = send(
        router,
        "POST",
        "/v1/runtide/admin/invitations",
        Auth::ApiKey(admin_key),
        Some(json!({"role": "owner"})),
        &[("idempotency-key", "identity-invite-1")],
    )
    .await;
    assert_coded(
        status,
        &coded_idem,
        StatusCode::BAD_REQUEST,
        "idempotency_not_supported",
    );

    let (status, headers, issued) = send_with_headers(
        router,
        "POST",
        "/v1/runtide/admin/invitations",
        Auth::ApiKey(admin_key),
        Some(json!({"role": "owner"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{issued}");
    assert_eq!(
        headers
            .get("cache-control")
            .and_then(|value| value.to_str().ok()),
        Some("no-store")
    );
    let owner_token = issued["token"]
        .as_str()
        .expect("invitation token")
        .to_owned();
    let owner_invitation_id = issued["id"].as_str().expect("invitation id").to_owned();
    let (status, _headers, listed) = send_with_headers(
        router,
        "GET",
        "/v1/runtide/admin/invitations",
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    let rows = listed["data"].as_array().expect("invitation list");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["id"], owner_invitation_id.as_str());
    assert_eq!(rows[0]["role"], "owner");
    assert_eq!(rows[0]["status"], "pending");
    assert_eq!(
        rows[0]["created_by_display_name"],
        "Workspace service principal"
    );
    assert!(!listed.to_string().contains(&owner_token));

    // Admin service principal cannot bootstrap owner invitations and gets
    // owner_bootstrap_required for non-owner invitations while zero human owners.
    let (status, admin_service) = send(
        router,
        "POST",
        "/v1/runtide/admin/principals",
        Auth::ApiKey(admin_key),
        Some(json!({"kind": "service_account", "display_name": "Admin Svc", "role": "admin"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{admin_service}");
    let admin_service_id = admin_service["id"]
        .as_str()
        .expect("admin svc id")
        .to_owned();
    let (status, admin_service_key) = send(
        router,
        "POST",
        &format!("/v1/runtide/admin/principals/{admin_service_id}/api_keys"),
        Auth::ApiKey(admin_key),
        Some(json!({"scopes": ["workspace_read", "workspace_write", "workspace_admin"]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{admin_service_key}");
    let admin_service_secret = admin_service_key["key"]
        .as_str()
        .expect("admin service key")
        .to_owned();
    let (status, bootstrap_req) = send(
        router,
        "POST",
        "/v1/runtide/admin/invitations",
        Auth::ApiKey(&admin_service_secret),
        Some(json!({"role": "developer"})),
        &[],
    )
    .await;
    assert_coded(
        status,
        &bootstrap_req,
        StatusCode::CONFLICT,
        "owner_bootstrap_required",
    );
    let (status, _) = send(
        router,
        "POST",
        "/v1/runtide/admin/invitations",
        Auth::ApiKey(&admin_service_secret),
        Some(json!({"role": "owner"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Lookup is non-consuming and state-aware; accept consumes once.
    let (status, unknown) = send(
        router,
        "POST",
        "/v1/runtide/invitations/lookup",
        Auth::Bearer(&alice_token),
        Some(json!({"token": "not-a-real-token"})),
        &[],
    )
    .await;
    assert_coded(
        status,
        &unknown,
        StatusCode::CONFLICT,
        "invitation_unavailable",
    );
    let (status, lookup_one) = send(
        router,
        "POST",
        "/v1/runtide/invitations/lookup",
        Auth::Bearer(&alice_token),
        Some(json!({"token": owner_token})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{lookup_one}");
    assert_eq!(lookup_one["state"], "pending");
    assert_eq!(lookup_one["role"], "owner");
    let (status, lookup_two) = send(
        router,
        "POST",
        "/v1/runtide/invitations/lookup",
        Auth::Bearer(&alice_token),
        Some(json!({"token": owner_token})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{lookup_two}");
    assert_eq!(lookup_two["state"], "pending");
    let (status, idem_lookup) = send(
        router,
        "POST",
        "/v1/runtide/invitations/lookup",
        Auth::Bearer(&alice_token),
        Some(json!({"token": owner_token})),
        &[("idempotency-key", "identity-lookup-1")],
    )
    .await;
    assert_coded(
        status,
        &idem_lookup,
        StatusCode::BAD_REQUEST,
        "idempotency_not_supported",
    );
    let (status, idem_accept) = send(
        router,
        "POST",
        "/v1/runtide/invitations/accept",
        Auth::Bearer(&alice_token),
        Some(json!({"token": owner_token})),
        &[("idempotency-key", "identity-accept-1")],
    )
    .await;
    assert_coded(
        status,
        &idem_accept,
        StatusCode::BAD_REQUEST,
        "idempotency_not_supported",
    );
    let (status, accepted) = send(
        router,
        "POST",
        "/v1/runtide/invitations/accept",
        Auth::Bearer(&alice_token),
        Some(json!({"token": owner_token})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{accepted}");
    assert_eq!(accepted["role"], "owner");
    assert_eq!(accepted["workspace_id"], workspace_id.as_str());
    let owner_principal = accepted["principal_id"]
        .as_str()
        .expect("owner principal")
        .to_owned();
    let (status, owner_principal_key) = send(
        router,
        "POST",
        &format!("/v1/runtide/admin/principals/{owner_principal}/api_keys"),
        Auth::ApiKey(admin_key),
        Some(json!({"scopes": ["workspace_read", "workspace_write", "workspace_admin"]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{owner_principal_key}");
    let owner_principal_secret = owner_principal_key["key"].as_str().unwrap().to_owned();
    let (status, bound_context) = send(
        router,
        "GET",
        "/v1/runtide/context",
        Auth::ApiKey(&owner_principal_secret),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{bound_context}");
    assert_eq!(bound_context["auth_source"], "workspace_api_key");
    assert!(bound_context["user"].is_null());
    assert_eq!(bound_context["principal"]["id"], owner_principal.as_str());
    assert_eq!(bound_context["principal"]["kind"], "user");
    assert_eq!(bound_context["principal"]["roles"], json!(["owner"]));
    let (status, used) = send(
        router,
        "POST",
        "/v1/runtide/invitations/lookup",
        Auth::Bearer(&alice_token),
        Some(json!({"token": owner_token})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{used}");
    assert_eq!(used["state"], "used");
    let (status, reused) = send(
        router,
        "POST",
        "/v1/runtide/invitations/accept",
        Auth::Bearer(&alice_token),
        Some(json!({"token": owner_token})),
        &[],
    )
    .await;
    assert_coded(
        status,
        &reused,
        StatusCode::CONFLICT,
        "invitation_unavailable",
    );
    let (status, second_owner) = send(
        router,
        "POST",
        "/v1/runtide/admin/invitations",
        Auth::ApiKey(admin_key),
        Some(json!({"role": "owner"})),
        &[],
    )
    .await;
    assert_coded(
        status,
        &second_owner,
        StatusCode::CONFLICT,
        "owner_invitation_not_allowed",
    );

    // Member list is owner/admin-only and excludes service accounts.
    let (status, members) = send(
        router,
        "GET",
        "/v1/runtide/admin/members",
        Auth::ApiKey(&admin_service_secret),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{members}");
    let member_rows = members["data"].as_array().expect("members");
    assert_eq!(member_rows.len(), 1);
    assert_eq!(member_rows[0]["principal_id"], owner_principal.as_str());
    assert_eq!(member_rows[0]["roles"], json!(["owner"]));
    let (status, developer_key) = send(
        router,
        "POST",
        "/v1/runtide/admin/api_keys",
        Auth::ApiKey(admin_key),
        Some(json!({"scopes": ["workspace_read", "workspace_write"]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{developer_key}");
    let developer_secret = developer_key["key"].as_str().expect("dev key").to_owned();
    let (status, denied_members) = send(
        router,
        "GET",
        "/v1/runtide/admin/members",
        Auth::ApiKey(&developer_secret),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied_members}");

    // Invite developer + admin; verify accept, admin role matrix, low-level guards.
    let (status, developer_invite) = send(
        router,
        "POST",
        "/v1/runtide/admin/invitations",
        Auth::ApiKey(admin_key),
        Some(json!({"role": "developer"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{developer_invite}");
    let dev_token = developer_invite["token"].as_str().unwrap().to_owned();
    let (status, bob_joined) = send(
        router,
        "POST",
        "/v1/runtide/invitations/accept",
        Auth::Bearer(&bob_token),
        Some(json!({"token": dev_token})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{bob_joined}");
    assert_eq!(bob_joined["role"], "developer");
    let bob_principal = bob_joined["principal_id"].as_str().unwrap().to_owned();
    let (status, admin_invite) = send(
        router,
        "POST",
        "/v1/runtide/admin/invitations",
        Auth::ApiKey(admin_key),
        Some(json!({"role": "admin"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{admin_invite}");
    let admin_token = admin_invite["token"].as_str().unwrap().to_owned();
    let (status, carol_joined) = send(
        router,
        "POST",
        "/v1/runtide/invitations/accept",
        Auth::Bearer(&carol_token),
        Some(json!({"token": admin_token})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{carol_joined}");
    let carol_principal = carol_joined["principal_id"].as_str().unwrap().to_owned();

    // Admin cannot create admin invitations or modify human roles; owner can
    // revoke admin invitations while admin cannot.
    let (status, admin_cannot_invite_admin) = send(
        router,
        "POST",
        "/v1/runtide/admin/invitations",
        Auth::ApiKey(&admin_service_secret),
        Some(json!({"role": "admin"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{admin_cannot_invite_admin}");
    let (status, admin_invitation) = send(
        router,
        "POST",
        "/v1/runtide/admin/invitations",
        Auth::ApiKey(admin_key),
        Some(json!({"role": "admin"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{admin_invitation}");
    let admin_invitation_id = admin_invitation["id"].as_str().unwrap().to_owned();
    let (status, admin_cannot_revoke_admin) = send(
        router,
        "DELETE",
        &format!("/v1/runtide/admin/invitations/{admin_invitation_id}"),
        Auth::ApiKey(&admin_service_secret),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{admin_cannot_revoke_admin}");
    let (status, revoked_admin_invitation) = send(
        router,
        "DELETE",
        &format!("/v1/runtide/admin/invitations/{admin_invitation_id}"),
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{revoked_admin_invitation}");
    let (status, human_owner_grant) = send(
        router,
        "POST",
        &format!("/v1/runtide/admin/principals/{owner_principal}/roles"),
        Auth::ApiKey(admin_key),
        Some(json!({"role": "owner"})),
        &[],
    )
    .await;
    assert_coded(
        status,
        &human_owner_grant,
        StatusCode::CONFLICT,
        "owner_role_immutable",
    );
    let (status, admin_changes_human) = send(
        router,
        "POST",
        &format!("/v1/runtide/admin/principals/{carol_principal}/roles"),
        Auth::ApiKey(&admin_service_secret),
        Some(json!({"role": "developer"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{admin_changes_human}");
    let (status, missing_member) = send(
        router,
        "DELETE",
        "/v1/runtide/admin/members/prin_missing_identity",
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{missing_member}");
    let (status, missing_invitation) = send(
        router,
        "DELETE",
        "/v1/runtide/admin/invitations/invt_missing_identity",
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{missing_invitation}");

    let (status, removed) = send(
        router,
        "DELETE",
        &format!("/v1/runtide/admin/members/{bob_principal}"),
        Auth::ApiKey(&admin_service_secret),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{removed}");
    assert_eq!(removed["status"], "removed");
    let (status, admin_cannot_remove_admin) = send(
        router,
        "DELETE",
        &format!("/v1/runtide/admin/members/{carol_principal}"),
        Auth::ApiKey(&admin_service_secret),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{admin_cannot_remove_admin}");
    let (status, owner_immutable) = send(
        router,
        "DELETE",
        &format!("/v1/runtide/admin/members/{owner_principal}"),
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_coded(
        status,
        &owner_immutable,
        StatusCode::CONFLICT,
        "owner_role_immutable",
    );
    let (status, low_level_owner) = send(
        router,
        "DELETE",
        &format!("/v1/runtide/admin/principals/{owner_principal}"),
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_coded(
        status,
        &low_level_owner,
        StatusCode::CONFLICT,
        "use_member_removal",
    );
    let (status, create_human) = send(
        router,
        "POST",
        "/v1/runtide/admin/principals",
        Auth::ApiKey(admin_key),
        Some(json!({
            "kind": "user",
            "display_name": "Low Level Human",
            "identity_provider": harness.issuer,
            "external_subject": "low-level-human",
            "role": "viewer"
        })),
        &[],
    )
    .await;
    assert_coded(
        status,
        &create_human,
        StatusCode::BAD_REQUEST,
        "human_principal_via_invitation_required",
    );

    // Invitation revocation matrix + lookup revoked.
    let (status, revoke_token_issued) = send(
        router,
        "POST",
        "/v1/runtide/admin/invitations",
        Auth::ApiKey(admin_key),
        Some(json!({"role": "developer"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{revoke_token_issued}");
    let revoke_token = revoke_token_issued["token"].as_str().unwrap().to_owned();
    let revoke_id = revoke_token_issued["id"].as_str().unwrap().to_owned();
    let (status, revoked) = send(
        router,
        "DELETE",
        &format!("/v1/runtide/admin/invitations/{revoke_id}"),
        Auth::ApiKey(&admin_service_secret),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{revoked}");
    assert_eq!(revoked["status"], "revoked");
    let (status, revoked_lookup) = send(
        router,
        "POST",
        "/v1/runtide/invitations/lookup",
        Auth::Bearer(&dave_token),
        Some(json!({"token": revoke_token})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{revoked_lookup}");
    assert_eq!(revoked_lookup["state"], "revoked");

    // Archived Workspace behavior across admin, context, lookup, and accept.
    let (status, pending_invite) = send(
        router,
        "POST",
        "/v1/runtide/admin/invitations",
        Auth::ApiKey(admin_key),
        Some(json!({"role": "developer"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{pending_invite}");
    let pending_token = pending_invite["token"].as_str().unwrap().to_owned();
    let (status, expired_invite) = send(
        router,
        "POST",
        "/v1/runtide/admin/invitations",
        Auth::ApiKey(admin_key),
        Some(json!({"role": "developer"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{expired_invite}");
    let expired_token = expired_invite["token"].as_str().unwrap().to_owned();
    let expired_id = expired_invite["id"].as_str().unwrap().to_owned();
    sqlx::query(
        "UPDATE workspace_invitations SET expires_at = now() - interval '1 minute' WHERE id = $1",
    )
    .bind(&expired_id)
    .execute(harness.context.store.pool())
    .await
    .expect("expire invitation");
    let (status, expired_list) = send(
        router,
        "GET",
        "/v1/runtide/admin/invitations",
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{expired_list}");
    assert!(
        expired_list["data"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["id"] == expired_id.as_str() && row["status"] == "expired")
    );
    // Seed archived state directly for this archived admin/invitation flow.
    sqlx::query("UPDATE workspaces SET archived_at = now() WHERE id = $1")
        .bind(&workspace_id)
        .execute(harness.context.store.pool())
        .await
        .expect("archive workspace");
    let (status, archived_workspace) = send(
        router,
        "GET",
        "/v1/runtide/admin/workspaces",
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_coded(
        status,
        &archived_workspace,
        StatusCode::FORBIDDEN,
        "workspace_archived",
    );

    let (status, archived_list) = send(
        router,
        "GET",
        "/v1/runtide/workspaces",
        Auth::Bearer(&alice_token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived_list}");
    assert!(
        archived_list["data"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["id"] == workspace_id.as_str() && !row["archived_at"].is_null())
    );
    let (status, archived_member_context) = send(
        router,
        "GET",
        "/v1/runtide/context",
        Auth::Bearer(&alice_token),
        None,
        &[("x-runtide-workspace-id", workspace_id.as_str())],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived_member_context}");
    assert!(!archived_member_context["workspace"]["archived_at"].is_null());
    assert_eq!(archived_member_context["principal"]["kind"], "user");
    assert_eq!(
        archived_member_context["capabilities"]["manage_members"],
        false
    );
    let (status, archived_key_context) = send(
        router,
        "GET",
        "/v1/runtide/context",
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_coded(
        status,
        &archived_key_context,
        StatusCode::FORBIDDEN,
        "workspace_archived",
    );
    let (status, archived_non_member) = send(
        router,
        "GET",
        "/v1/runtide/context",
        Auth::Bearer(&dave_token),
        None,
        &[("x-runtide-workspace-id", workspace_id.as_str())],
    )
    .await;
    assert_coded(
        status,
        &archived_non_member,
        StatusCode::FORBIDDEN,
        "workspace_not_accessible",
    );

    for (method, path, body) in [
        ("GET", "/v1/runtide/admin/members".to_owned(), None),
        ("GET", "/v1/runtide/admin/invitations".to_owned(), None),
        (
            "POST",
            "/v1/runtide/admin/invitations".to_owned(),
            Some(json!({"role": "developer"})),
        ),
    ] {
        let (status, archived) =
            send(router, method, &path, Auth::ApiKey(admin_key), body, &[]).await;
        assert_coded(
            status,
            &archived,
            StatusCode::FORBIDDEN,
            "workspace_archived",
        );
    }

    let (status, archived_lookup) = send(
        router,
        "POST",
        "/v1/runtide/invitations/lookup",
        Auth::Bearer(&dave_token),
        Some(json!({"token": pending_token})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived_lookup}");
    assert_eq!(archived_lookup["state"], "workspace_archived");
    let (status, archived_accept) = send(
        router,
        "POST",
        "/v1/runtide/invitations/accept",
        Auth::Bearer(&dave_token),
        Some(json!({"token": pending_token})),
        &[],
    )
    .await;
    assert_coded(
        status,
        &archived_accept,
        StatusCode::CONFLICT,
        "workspace_archived",
    );
    let (status, expired_lookup) = send(
        router,
        "POST",
        "/v1/runtide/invitations/lookup",
        Auth::Bearer(&dave_token),
        Some(json!({"token": expired_token})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{expired_lookup}");
    assert_eq!(expired_lookup["state"], "expired");
    let (status, expired_accept) = send(
        router,
        "POST",
        "/v1/runtide/invitations/accept",
        Auth::Bearer(&dave_token),
        Some(json!({"token": expired_token})),
        &[],
    )
    .await;
    assert_coded(
        status,
        &expired_accept,
        StatusCode::CONFLICT,
        "invitation_unavailable",
    );

    harness.stop().await;
}
