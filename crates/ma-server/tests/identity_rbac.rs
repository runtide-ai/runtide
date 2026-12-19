// SPDX-License-Identifier: Apache-2.0

//! Organization/principal/RBAC, audit-log access, OIDC, and RLS tests.
//! Database tests require `MA_DATABASE_URL` (CI/local Postgres).

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

mod common;

#[path = "../../../tests/support/mod.rs"]
mod support;

use std::sync::Arc;

use axum::Router;
use axum::http::StatusCode;
use base64::Engine;
use common::{Auth, SetupOptions, TestContext, TestServer};
use ma_api::format_timestamp;
use ma_domain::Scope;
use ma_server::config::OidcConfig;
use ma_server::state::AppState;
use ma_server::{OidcVerifier, build_router, build_router_with_oidc};
use ma_store::Store;
use ma_store::blob::LocalBlobStore;
use ma_store::kms::LocalKms;
use ring::rand::SystemRandom;
use ring::signature::{RSA_PKCS1_SHA256, RsaKeyPair};
use serde_json::{Value, json};
use support::db::{create_temp_database, database_url, drop_temp_database, unique};
use time::OffsetDateTime;

async fn send(
    router: &Router,
    method: &str,
    uri: &str,
    auth: Auth<'_>,
    body: Option<Value>,
    headers: &[(&str, &str)],
) -> (StatusCode, Value) {
    common::send(router, method, uri, auth, body, headers).await
}

fn parse_secret_token(work: &Value) -> String {
    let secret = work["secret"].as_str().expect("secret string");
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(secret)
        .expect("base64url secret");
    let parsed: Value = serde_json::from_slice(&decoded).expect("secret json");
    let token = parsed["sessions_token"].as_str().expect("sessions_token");
    assert!(token.starts_with("ma_st_"));
    token.to_owned()
}

#[tokio::test]
async fn admin_principals_roles_and_api_keys_enforce_rbac() {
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
    let principals = listed["data"].as_array().expect("principals data");
    let bootstrap_principal = principals
        .iter()
        .find(|principal| principal["kind"] == "service_account")
        .expect("bootstrap service principal");
    assert!(
        bootstrap_principal["id"]
            .as_str()
            .expect("principal id")
            .starts_with("prin_")
    );
    assert_eq!(bootstrap_principal["roles"], json!(["owner"]));

    let (status, rejected_mapping) = send(
        router,
        "POST",
        "/v1/runtide/admin/principals",
        Auth::ApiKey(admin_key),
        Some(json!({
            "kind": "user",
            "display_name": "Mapped Without OIDC",
            "role": "viewer",
            "identity_provider": unique("oidc:test"),
            "external_subject": unique("alice")
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected_mapping}");

    let (status, alice) = send(
        router,
        "POST",
        "/v1/runtide/admin/principals",
        Auth::ApiKey(admin_key),
        Some(json!({
            "kind": "user",
            "display_name": "Alice Example",
            "role": "developer"
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{alice}");
    let alice_id = alice["id"].as_str().expect("alice id").to_owned();
    assert!(alice_id.starts_with("prin_"));
    assert_eq!(alice["kind"], "user");
    assert_eq!(alice["roles"], json!(["developer"]));
    assert_eq!(alice["workspace_id"], workspace_id.as_str());

    let (status, ci) = send(
        router,
        "POST",
        "/v1/runtide/admin/service_accounts",
        Auth::ApiKey(admin_key),
        Some(json!({"display_name": "CI Bot", "role": "viewer"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{ci}");
    let ci_id = ci["id"].as_str().expect("ci id").to_owned();
    assert_eq!(ci["kind"], "service_account");
    assert_eq!(ci["roles"], json!(["viewer"]));

    // Principal-scoped API keys cannot exceed the principal role.
    let (status, denied) = send(
        router,
        "POST",
        &format!("/v1/runtide/admin/principals/{ci_id}/api_keys"),
        Auth::ApiKey(admin_key),
        Some(json!({"scopes": ["workspace_read", "workspace_write"]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{denied}");

    let (status, alice_key) = send(
        router,
        "POST",
        &format!("/v1/runtide/admin/principals/{alice_id}/api_keys"),
        Auth::ApiKey(admin_key),
        Some(json!({"scopes": ["workspace_read"]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{alice_key}");
    assert_eq!(alice_key["principal_id"], alice_id.as_str());
    let alice_key_secret = alice_key["key"].as_str().expect("alice key").to_owned();
    let (status, agents) = send(
        router,
        "GET",
        "/v1/agents",
        Auth::ApiKey(&alice_key_secret),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agents}");
    let (status, _) = send(
        router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&alice_key_secret),
        Some(json!({"name": "denied", "model": "claude-sonnet-4-6"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Ordinary API key creation attaches a service-account principal and
    // derives its role from the requested scopes.
    let (status, write_key) = send(
        router,
        "POST",
        "/v1/runtide/admin/api_keys",
        Auth::ApiKey(admin_key),
        Some(json!({"scopes": ["workspace_read", "workspace_write"]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{write_key}");
    assert!(
        write_key["principal_id"]
            .as_str()
            .expect("write principal")
            .starts_with("prin_")
    );
    let (status, _) = send(
        router,
        "GET",
        "/v1/runtide/admin/audit_log",
        Auth::ApiKey(write_key["key"].as_str().expect("write key")),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Developer write keys cannot create or rotate credential secrets.
    let write_key_secret = write_key["key"].as_str().expect("write key").to_owned();
    let (status, vault) = send(
        router,
        "POST",
        "/v1/vaults",
        Auth::ApiKey(admin_key),
        Some(json!({"display_name": "rbac-vault"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{vault}");
    let vault_id = vault["id"].as_str().expect("vault id");
    let (status, denied) = send(
        router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials"),
        Auth::ApiKey(&write_key_secret),
        Some(json!({
            "display_name": "denied-cred",
            "auth": {
                "type": "static_bearer",
                "token": "secret-token",
                "mcp_server_url": "https://mcp.example.com/mcp"
            }
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");
    let (status, credential) = send(
        router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials"),
        Auth::ApiKey(admin_key),
        Some(json!({
            "display_name": "owner-cred",
            "auth": {
                "type": "static_bearer",
                "token": "secret-token",
                "mcp_server_url": "https://mcp.example.com/mcp"
            }
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{credential}");
    let credential_id = credential["id"].as_str().expect("credential id");
    let (status, denied) = send(
        router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials/{credential_id}"),
        Auth::ApiKey(&write_key_secret),
        Some(json!({"display_name": "rotated-by-developer"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");
    let (status, denied) = send(
        router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials/{credential_id}/archive"),
        Auth::ApiKey(&write_key_secret),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");

    let (status, admin_scope_key) = send(
        router,
        "POST",
        "/v1/runtide/admin/api_keys",
        Auth::ApiKey(admin_key),
        Some(json!({
            "scopes": ["workspace_read", "workspace_write", "workspace_admin"]
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{admin_scope_key}");
    let admin_scope_secret = admin_scope_key["key"]
        .as_str()
        .expect("admin scope key")
        .to_owned();
    let (status, _) = send(
        router,
        "GET",
        "/v1/runtide/admin/audit_log",
        Auth::ApiKey(&admin_scope_secret),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // An Admin cannot mint a key for the Owner principal or disable an Owner.
    let bootstrap_id = bootstrap_principal["id"].as_str().expect("bootstrap id");
    let (status, denied) = send(
        router,
        "POST",
        &format!("/v1/runtide/admin/principals/{bootstrap_id}/api_keys"),
        Auth::ApiKey(&admin_scope_secret),
        Some(json!({"scopes": ["workspace_read", "workspace_write", "workspace_admin"]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");
    let (status, denied) = send(
        router,
        "POST",
        &format!("/v1/runtide/admin/principals/{bootstrap_id}/disable"),
        Auth::ApiKey(&admin_scope_secret),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");
    // Even an owner cannot disable the last remaining owner.
    let (status, conflict) = send(
        router,
        "POST",
        &format!("/v1/runtide/admin/principals/{bootstrap_id}/disable"),
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");

    // Only owners can assign the owner role.
    let (status, _) = send(
        router,
        "POST",
        &format!("/v1/runtide/admin/principals/{alice_id}/roles"),
        Auth::ApiKey(&admin_scope_secret),
        Some(json!({"role": "owner"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, granted) = send(
        router,
        "POST",
        &format!("/v1/runtide/admin/principals/{alice_id}/roles"),
        Auth::ApiKey(admin_key),
        Some(json!({"role": "admin"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{granted}");
    assert_eq!(granted["role"], "admin");
    let (status, roles) = send(
        router,
        "GET",
        &format!("/v1/runtide/admin/principals/{alice_id}/roles"),
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{roles}");
    let role_names: Vec<&str> = roles["data"]
        .as_array()
        .expect("roles data")
        .iter()
        .filter_map(|row| row["role"].as_str())
        .collect();
    assert_eq!(role_names, vec!["admin", "developer"]);

    let (status, revoked) = send(
        router,
        "DELETE",
        &format!("/v1/runtide/admin/principals/{alice_id}/roles/admin"),
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{revoked}");
    assert_eq!(revoked["role"], "admin");

    // The workspace must retain at least one owner.
    let (status, conflict) = send(
        router,
        "DELETE",
        &format!("/v1/runtide/admin/principals/{bootstrap_id}/roles/owner"),
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");

    // Disabling a principal invalidates its API keys through the auth lookup.
    let (status, disabled) = send(
        router,
        "POST",
        &format!("/v1/runtide/admin/principals/{alice_id}/disable"),
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{disabled}");
    assert!(disabled["disabled_at"].is_string());
    let (status, _) = send(
        router,
        "GET",
        "/v1/agents",
        Auth::ApiKey(&alice_key_secret),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Workspace-scoped admin principal routes stay isolated.
    let other = TestServer::connect(SetupOptions::new(true, 1024 * 1024)).await;
    let (status, _) = send(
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
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn admin_cannot_revoke_owner_keys_and_last_owner_credential_is_preserved() {
    let server = TestServer::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let router = &server.router;
    let owner_key = &server.admin_key;
    let workspace_id = &server.workspace_id;

    let (status, principals) = send(
        router,
        "GET",
        "/v1/runtide/admin/principals",
        Auth::ApiKey(owner_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{principals}");
    let owner_principal_id = principals["data"]
        .as_array()
        .expect("principals")
        .iter()
        .find(|principal| principal["roles"] == json!(["owner"]))
        .and_then(|principal| principal["id"].as_str())
        .expect("owner principal")
        .to_owned();

    let (status, keys) = send(
        router,
        "GET",
        "/v1/runtide/admin/api_keys",
        Auth::ApiKey(owner_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{keys}");
    let owner_key_id = keys["data"]
        .as_array()
        .expect("keys")
        .iter()
        .find(|key| {
            key["principal_id"] == owner_principal_id.as_str() && key["revoked_at"].is_null()
        })
        .and_then(|key| key["id"].as_str())
        .expect("owner key")
        .to_owned();

    let issued_response = common::raw_send(
        router,
        "POST",
        "/v1/runtide/admin/api_keys",
        Auth::ApiKey(owner_key),
        Some(json!({
            "scopes": ["workspace_read", "workspace_write", "workspace_admin"]
        })),
        &[],
    )
    .await;
    assert_eq!(issued_response.status(), StatusCode::OK);
    assert_eq!(
        issued_response
            .headers()
            .get("cache-control")
            .and_then(|value| value.to_str().ok()),
        Some("no-store")
    );
    assert_eq!(
        issued_response
            .headers()
            .get("pragma")
            .and_then(|value| value.to_str().ok()),
        Some("no-cache")
    );
    let issued_bytes = axum::body::to_bytes(issued_response.into_body(), 1024 * 1024)
        .await
        .expect("issued key body");
    let admin_key: Value = serde_json::from_slice(&issued_bytes).expect("issued key json");
    let admin_secret = admin_key["key"].as_str().expect("admin key").to_owned();

    let (status, denied) = send(
        router,
        "DELETE",
        &format!("/v1/runtide/admin/api_keys/{owner_key_id}"),
        Auth::ApiKey(&admin_secret),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");

    let (status, denied) = send(
        router,
        "DELETE",
        &format!("/v1/runtide/admin/workspaces/{workspace_id}/api-keys/{owner_key_id}"),
        Auth::ApiKey(&admin_secret),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");

    let (status, conflict) = send(
        router,
        "DELETE",
        &format!("/v1/runtide/admin/api_keys/{owner_key_id}"),
        Auth::ApiKey(owner_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");

    let (status, extra) = send(
        router,
        "POST",
        &format!("/v1/runtide/admin/principals/{owner_principal_id}/api_keys"),
        Auth::ApiKey(owner_key),
        Some(json!({"scopes": ["workspace_read", "workspace_admin"]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{extra}");
    let extra_id = extra["id"].as_str().expect("extra key id").to_owned();

    let (status, still_denied) = send(
        router,
        "DELETE",
        &format!("/v1/runtide/admin/api_keys/{extra_id}"),
        Auth::ApiKey(&admin_secret),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{still_denied}");

    let (status, revoked) = send(
        router,
        "DELETE",
        &format!("/v1/runtide/admin/api_keys/{extra_id}"),
        Auth::ApiKey(owner_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{revoked}");

    let (status, conflict) = send(
        router,
        "DELETE",
        &format!("/v1/runtide/admin/api_keys/{owner_key_id}"),
        Auth::ApiKey(owner_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
}

#[tokio::test]
async fn audit_log_filters_pagination_and_rbac() {
    let server = TestServer::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let router = &server.router;
    let admin_key = &server.admin_key;
    let workspace_id = &server.workspace_id;
    let now = OffsetDateTime::now_utc();

    let seed = [
        ("agent.create", "success", now - time::Duration::hours(3)),
        ("agent.create", "success", now - time::Duration::hours(2)),
        ("agent.create", "success", now - time::Duration::hours(1)),
        ("agent.update", "failure", now),
    ];
    for (action, outcome, created_at) in seed {
        sqlx::query(
            "INSERT INTO audit_log \
             (workspace_id, actor, action, outcome, created_at) \
             VALUES ($1, 'seed', $2, $3, $4)",
        )
        .bind(workspace_id)
        .bind(action)
        .bind(outcome)
        .bind(created_at)
        .execute(server.store.pool())
        .await
        .expect("seed audit row");
    }

    let (status, page_one) = send(
        router,
        "GET",
        "/v1/runtide/admin/audit_log?action=agent.create&limit=2",
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page_one}");
    let rows = page_one["data"].as_array().expect("page one data");
    assert_eq!(rows.len(), 2);
    assert_eq!(page_one["has_more"], true);
    let next_page = page_one["next_page"]
        .as_str()
        .expect("next page")
        .to_owned();
    assert!(rows[0]["id"].as_i64() > rows[1]["id"].as_i64());
    assert_eq!(rows[0]["type"], "audit_log_entry");
    assert_eq!(rows[0]["action"], "agent.create");

    let (status, page_two) = send(
        router,
        "GET",
        &format!("/v1/runtide/admin/audit_log?action=agent.create&limit=2&page={next_page}"),
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page_two}");
    assert_eq!(page_two["data"].as_array().expect("page two data").len(), 1);
    assert_eq!(page_two["has_more"], false);
    assert!(page_two["next_page"].is_null());

    let (status, filtered) = send(
        router,
        "GET",
        "/v1/runtide/admin/audit_log?action=agent.update&outcome=failure",
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{filtered}");
    let filtered_rows = filtered["data"].as_array().expect("filtered data");
    assert_eq!(filtered_rows.len(), 1);
    assert_eq!(filtered_rows[0]["outcome"], "failure");

    let from = format_timestamp(now - time::Duration::minutes(90));
    let to = format_timestamp(now - time::Duration::minutes(30));
    let encoded_from = url::form_urlencoded::byte_serialize(from.as_bytes()).collect::<String>();
    let encoded_to = url::form_urlencoded::byte_serialize(to.as_bytes()).collect::<String>();
    let (status, ranged) = send(
        router,
        "GET",
        &format!(
            "/v1/runtide/admin/audit_log?action=agent.create&from={encoded_from}&to={encoded_to}"
        ),
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{ranged}");
    let ranged_rows = ranged["data"].as_array().expect("ranged data");
    assert_eq!(ranged_rows.len(), 1);
    assert_eq!(ranged_rows[0]["action"], "agent.create");

    // Another workspace's audit records are neither returned nor selectable.
    let other = TestServer::connect(SetupOptions::new(true, 1024 * 1024)).await;
    sqlx::query(
        "INSERT INTO audit_log (workspace_id, actor, action, outcome) \
         VALUES ($1, 'seed', 'foreign.action', 'success')",
    )
    .bind(&other.workspace_id)
    .execute(server.store.pool())
    .await
    .expect("seed foreign audit row");
    let (status, all) = send(
        router,
        "GET",
        "/v1/runtide/admin/audit_log?limit=100",
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{all}");
    assert!(
        all["data"]
            .as_array()
            .expect("all data")
            .iter()
            .all(|row| row["workspace_id"] == workspace_id.as_str())
    );
    let (status, _) = send(
        router,
        "GET",
        &format!(
            "/v1/runtide/admin/audit_log?workspace_id={}",
            other.workspace_id
        ),
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // RBAC: developer keys cannot read audit logs; admin-role keys can.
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
    let (status, _) = send(
        router,
        "GET",
        "/v1/runtide/admin/audit_log",
        Auth::ApiKey(developer_key["key"].as_str().expect("developer key")),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, admin_key_issued) = send(
        router,
        "POST",
        "/v1/runtide/admin/api_keys",
        Auth::ApiKey(admin_key),
        Some(json!({
            "scopes": ["workspace_read", "workspace_write", "workspace_admin"]
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{admin_key_issued}");
    let (status, _) = send(
        router,
        "GET",
        "/v1/runtide/admin/audit_log",
        Auth::ApiKey(admin_key_issued["key"].as_str().expect("admin key")),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    for bad_query in [
        "/v1/runtide/admin/audit_log?limit=0",
        "/v1/runtide/admin/audit_log?limit=abc",
        "/v1/runtide/admin/audit_log?page=!!!",
        "/v1/runtide/admin/audit_log?unknown=1",
    ] {
        let (status, body) =
            send(router, "GET", bad_query, Auth::ApiKey(admin_key), None, &[]).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad_query}: {body}");
    }
}

#[tokio::test]
async fn migration_0014_enables_forced_rls_on_workspace_tables() {
    let store = common::connect_store().await;
    let tables = [
        "idempotency_keys",
        "api_keys",
        "audit_log",
        "agents",
        "agent_versions",
        "environments",
        "files",
        "memory_stores",
        "memories",
        "memory_versions",
        "skills",
        "skill_versions",
        "vaults",
        "credentials",
        "workspace_data_keys",
        "workspace_data_key_versions",
        "sessions",
        "session_threads",
        "session_events",
        "session_resources",
        "environment_work",
        "session_tokens",
        "environment_keys",
        "environment_work_workers",
        "harness_runs",
        "harness_model_attempts",
        "harness_tool_calls",
        "event_outbox",
        "deletion_tombstones",
        "principals",
        "principal_roles",
        "user_profiles",
        "user_profile_enrollment_urls",
        "tunnels",
        "tunnel_certificates",
        "dreams",
        "deployments",
        "deployment_resource_secrets",
        "deployment_runs",
    ];
    for table in tables {
        let rls: (bool, bool) = sqlx::query_as(
            "SELECT c.relrowsecurity, c.relforcerowsecurity \
             FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = current_schema() AND c.relname = $1",
        )
        .bind(table)
        .fetch_one(store.pool())
        .await
        .unwrap_or_else(|error| panic!("lookup RLS flags for {table}: {error}"));
        assert!(rls.0 && rls.1, "{table} must enable and force RLS: {rls:?}");
        let policy_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_policies \
             WHERE schemaname = current_schema() AND tablename = $1 \
               AND policyname = $2",
        )
        .bind(table)
        .bind(format!("{table}_workspace_isolation"))
        .fetch_one(store.pool())
        .await
        .expect("policy count");
        assert_eq!(policy_count, 1, "{table} workspace policy missing");
    }
    for function in [
        "runtide_authenticate_api_key(bytea)",
        "runtide_authenticate_environment_key(bytea)",
        "runtide_authenticate_session_token(bytea)",
        "runtide_oidc_principal(text,text,text,text,text)",
    ] {
        let exists: bool = sqlx::query_scalar("SELECT to_regprocedure($1) IS NOT NULL")
            .bind(function)
            .fetch_one(store.pool())
            .await
            .expect("function lookup");
        assert!(exists, "missing pre-context auth helper {function}");
        let public_execute: bool = sqlx::query_scalar(
            "SELECT EXISTS ( \
                SELECT 1 FROM pg_proc p \
                CROSS JOIN LATERAL aclexplode(COALESCE(p.proacl, acldefault('f', p.proowner))) a \
                WHERE p.oid = to_regprocedure($1) \
                  AND a.grantee = 0 AND a.privilege_type = 'EXECUTE')",
        )
        .bind(function)
        .fetch_one(store.pool())
        .await
        .expect("function acl lookup");
        assert!(!public_execute, "PUBLIC must not execute {function}");
    }
}

#[tokio::test]
async fn non_superuser_role_is_confined_by_rls_and_middleware_context() {
    let base_url = database_url();
    let base_admin = Store::connect(&base_url).await.expect("base admin connect");
    let capability: (bool, bool, bool) = sqlx::query_as(
        "SELECT rolsuper, rolcreaterole, rolbypassrls \
         FROM pg_roles WHERE rolname = current_user",
    )
    .fetch_one(base_admin.pool())
    .await
    .expect("role capability");
    if !(capability.0 || (capability.1 && capability.2)) {
        // Explicit capability skip: creating a non-superuser role and applying
        // migrations that own SECURITY DEFINER helpers needs a privileged role.
        return;
    }
    let (db_name, fresh_url) = create_temp_database(&base_admin, "runtide_p6_rls").await;
    let role_name = format!("runtide_app_{}", uuid::Uuid::now_v7().simple());
    let role_password = format!("pw_{}", uuid::Uuid::now_v7().simple());
    let outcome: Result<(), String> = async {
        let temp_admin = Store::connect(&fresh_url)
            .await
            .map_err(|error| error.to_string())?;
        temp_admin.migrate().await.map_err(|error| error.to_string())?;
        sqlx::query(&format!(
            "CREATE ROLE \"{role_name}\" LOGIN PASSWORD '{role_password}' \
             NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS"
        ))
        .execute(temp_admin.pool())
        .await
        .map_err(|error| format!("create app role: {error}"))?;
        for statement in [
            format!("GRANT USAGE ON SCHEMA public TO \"{role_name}\""),
            format!(
                "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO \"{role_name}\""
            ),
            format!(
                "GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO \"{role_name}\""
            ),
            format!("GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA public TO \"{role_name}\""),
        ] {
            sqlx::query(&statement)
                .execute(temp_admin.pool())
                .await
                .map_err(|error| format!("grant app role: {error}"))?;
        }
        let flags: (bool, bool) = sqlx::query_as(
            "SELECT rolsuper, rolbypassrls FROM pg_roles WHERE rolname = $1",
        )
        .bind(&role_name)
        .fetch_one(temp_admin.pool())
        .await
        .map_err(|error| error.to_string())?;
        if flags != (false, false) {
            return Err(format!("app role must not be superuser or bypassrls: {flags:?}"));
        }
        temp_admin
            .pool()
            .close()
            .await;

        let mut app_url = url::Url::parse(&fresh_url).map_err(|error| error.to_string())?;
        app_url
            .set_username(&role_name)
            .map_err(|_| "set role username".to_owned())?;
        app_url
            .set_password(Some(&role_password))
            .map_err(|_| "set role password".to_owned())?;
        let app_store = Store::connect(app_url.as_str())
            .await
            .map_err(|error| format!("connect app role: {error}"))?;

        let ws_a = unique("ws_rls_a");
        let key_a_id = unique("key_rls_a");
        let (workspace_a, issued_a) = app_store
            .bootstrap_workspace(&ws_a, &key_a_id, &ws_a, true)
            .await
            .map_err(|error| format!("bootstrap workspace A: {error}"))?;
        let ws_b = unique("ws_rls_b");
        let key_b_id = unique("key_rls_b");
        let (workspace_b, issued_b) = app_store
            .bootstrap_workspace(&ws_b, &key_b_id, &ws_b, true)
            .await
            .map_err(|error| format!("bootstrap workspace B: {error}"))?;
        if workspace_a.id != ws_a || workspace_b.id != ws_b {
            return Err("bootstrap workspace id mismatch".to_owned());
        }

        let blob_dir = std::env::temp_dir().join(&ws_a);
        let mut app_state = AppState::for_tests(app_store.clone());
        app_state.blob = Arc::new(LocalBlobStore::new(blob_dir));
        app_state.kms = Arc::new(LocalKms::new(common::KMS_KEY));
        app_state.max_body_bytes = 4 * 1024 * 1024;
        let router = build_router(app_state);

        let (status, agent_a) = send(
            &router,
            "POST",
            "/v1/agents",
            Auth::ApiKey(&issued_a.key),
            Some(json!({"name": "rls-agent-a", "model": "claude-sonnet-4-6"})),
            &[],
        )
        .await;
        if status != StatusCode::OK {
            return Err(format!("create agent A failed: {status} {agent_a}"));
        }
        let agent_a_id = agent_a["id"].as_str().expect("agent a id").to_owned();
        let (status, denied) = send(
            &router,
            "GET",
            &format!("/v1/agents/{agent_a_id}"),
            Auth::ApiKey(&issued_b.key),
            None,
            &[],
        )
        .await;
        if status != StatusCode::NOT_FOUND {
            return Err(format!("workspace B read agent A: {status} {denied}"));
        }
        let (status, fetched) = send(
            &router,
            "GET",
            &format!("/v1/agents/{agent_a_id}"),
            Auth::ApiKey(&issued_a.key),
            None,
            &[],
        )
        .await;
        if status != StatusCode::OK || fetched["id"] != agent_a_id.as_str() {
            return Err(format!("workspace A read own agent failed: {status} {fetched}"));
        }

        // Without workspace context the application role sees nothing.
        let no_context_agents: i64 = sqlx::query_scalar("SELECT count(*) FROM agents")
            .fetch_one(app_store.pool())
            .await
            .map_err(|error| format!("no-context count: {error}"))?;
        if no_context_agents != 0 {
            return Err(format!(
                "app role saw {no_context_agents} agents without context"
            ));
        }
        let no_context_keys: i64 = sqlx::query_scalar("SELECT count(*) FROM api_keys")
            .fetch_one(app_store.pool())
            .await
            .map_err(|error| format!("no-context key count: {error}"))?;
        if no_context_keys != 0 {
            return Err(format!(
                "app role saw {no_context_keys} api keys without context"
            ));
        }

        let count_a = app_store
            .with_workspace_context(&ws_a, async {
                sqlx::query_scalar::<_, i64>("SELECT count(*) FROM agents")
                    .fetch_one(app_store.pool())
                    .await
            })
            .await
            .map_err(|error| format!("context A count: {error}"))?;
        if count_a != 1 {
            return Err(format!("context A expected 1 agent, got {count_a}"));
        }
        let count_b = app_store
            .with_workspace_context(&ws_b, async {
                sqlx::query_scalar::<_, i64>("SELECT count(*) FROM agents")
                    .fetch_one(app_store.pool())
                    .await
            })
            .await
            .map_err(|error| format!("context B count: {error}"))?;
        if count_b != 0 {
            return Err(format!("context B expected 0 agents, got {count_b}"));
        }

        // Cross-workspace writes are rejected by RLS WITH CHECK and updates
        // target zero hidden rows.
        let cross_insert = app_store
            .with_workspace_context(&ws_a, async {
                sqlx::query(
                    "INSERT INTO agents (id, workspace_id, name, latest_version) \
                     VALUES ($1, $2, 'cross-workspace', 1)",
                )
                .bind(unique("agent_cross"))
                .bind(&ws_b)
                .execute(app_store.pool())
                .await
            })
            .await;
        match cross_insert {
            Err(sqlx::Error::Database(error))
                if error.code().as_deref() == Some("42501") => {}
            other => return Err(format!("cross-workspace insert was not blocked: {other:?}")),
        }
        let cross_update = app_store
            .with_workspace_context(&ws_a, async {
                sqlx::query("UPDATE agents SET name = 'hijacked' WHERE workspace_id = $1")
                    .bind(&ws_b)
                    .execute(app_store.pool())
                    .await
            })
            .await
            .map_err(|error| format!("cross-workspace update: {error}"))?;
        if cross_update.rows_affected() != 0 {
            return Err(format!(
                "cross-workspace update affected {} rows",
                cross_update.rows_affected()
            ));
        }

        // Auth lookups use security-definer helpers; environment keys work
        // under the non-superuser role and session token lookups resolve
        // without a pre-existing workspace context.
        let (status, environment) = send(
            &router,
            "POST",
            "/v1/environments",
            Auth::ApiKey(&issued_a.key),
            Some(json!({"name": "rls-env", "config": {"type": "self_hosted"}})),
            &[],
        )
        .await;
        if status != StatusCode::OK {
            return Err(format!("create environment failed: {status} {environment}"));
        }
        let environment_id = environment["id"]
            .as_str()
            .expect("environment id")
            .to_owned();
        let (status, env_key) = send(
            &router,
            "POST",
            &format!("/v1/runtide/admin/environments/{environment_id}/keys"),
            Auth::ApiKey(&issued_a.key),
            Some(json!({})),
            &[],
        )
        .await;
        if status != StatusCode::OK {
            return Err(format!("create env key failed: {status} {env_key}"));
        }
        let env_key_secret = env_key["key"].as_str().expect("env key").to_owned();
        let (status, polled) = send(
            &router,
            "GET",
            &format!("/v1/environments/{environment_id}/work/poll"),
            Auth::Bearer(&env_key_secret),
            None,
            &[],
        )
        .await;
        if status != StatusCode::OK {
            return Err(format!("poll with env key failed: {status} {polled}"));
        }
        let (status, session) = send(
            &router,
            "POST",
            "/v1/sessions",
            Auth::ApiKey(&issued_a.key),
            Some(json!({
                "agent": agent_a_id,
                "environment_id": environment_id,
                "initial_events": [{
                    "id": "sevt_rls_initial_1",
                    "type": "user.message",
                    "content": [{"type": "text", "text": "run"}]
                }]
            })),
            &[],
        )
        .await;
        if status != StatusCode::OK {
            return Err(format!("create session failed: {status} {session}"));
        }
        let (status, claimed) = send(
            &router,
            "GET",
            &format!("/v1/environments/{environment_id}/work/poll"),
            Auth::Bearer(&env_key_secret),
            None,
            &[],
        )
        .await;
        if status != StatusCode::OK || claimed["secret"].is_null() {
            return Err(format!("claim work failed: {status} {claimed}"));
        }
        let session_token = parse_secret_token(&claimed);
        let authenticated = app_store
            .authenticate_session_token_scoped(&session_token)
            .await
            .map_err(|error| format!("session token auth: {error}"))?;
        let authenticated = authenticated.ok_or_else(|| {
            "security-definer session token lookup returned no row".to_owned()
        })?;
        if authenticated.workspace_id != ws_a {
            return Err(format!(
                "session token resolved to wrong workspace {}",
                authenticated.workspace_id
            ));
        }

        // Directly confirm the security-definer API-key lookup still resolves
        // under the non-superuser role.
        let context_a = app_store
            .authenticate_api_key(&issued_a.key)
            .await
            .map_err(|error| format!("api key auth: {error}"))?
            .ok_or_else(|| "api key auth returned None".to_owned())?;
        if context_a.workspace_id.as_str() != ws_a {
            return Err("api key resolved to wrong workspace".to_owned());
        }
        if !context_a.has_scope(Scope::WorkspaceAdmin) {
            return Err("bootstrap admin key missing admin scope".to_owned());
        }

        app_store.pool().close().await;
        Ok(())
    }
    .await;

    drop_temp_database(&base_admin, &db_name).await;
    let _ = sqlx::query(&format!("DROP ROLE \"{role_name}\""))
        .execute(base_admin.pool())
        .await;
    outcome.expect("non-superuser RLS isolation");
}

const OIDC_TEST_PKCS8_B64: &[&str] = &[
    "MIIEvAIBADANBgkqhkiG9w0BAQEFAASCBKYwggSiAgEAAoIBAQC7ZqNR8tlNJBEHjfK0GPqw",
    "BRk+DBPNh2W8U1VLyxHtZLc7VL+IRv9lcfCkHrWfoDP06NvdOekzTzGUcKOI+lxBTYQwRu3b",
    "bkM7RDTQEVoJevjKDW+zie+dOez8ZjlcKabgmR6bWLAoJDmG1Ix7wOqOZWaHNX4tX7TowUeI",
    "KiV3h7VWbwomdgQf5OpSRwIs/zo8Um2LZ9N0CbjG8u4xAdotQCDD0MKf0/ev+7qjNd4f/KKA",
    "X/RBYv5aMe6OsgLVf2byotnxpxhs0twHGOa5sAe2jr6Lmv+IM21I1z7zRyQ493TS/iMPR4nv",
    "gB0Vub4z9LK3EASa7zdmsGVJHUYtHEDzAgMBAAECggEAFzeqoVMEkBWZVIXGHYEAwgEHtRO6",
    "+lo9hP0QEsFYecBiISQpTKF7L97TcQnq95laBow4/SoZFcXIfzsLT8Ow3VhUucR34JlDFBsp",
    "reOQc588JpBOmABNYv3TuhuSHLR+W9IspBNzU63VQLqhow1uIfE3KCY8+TMjzzhu+9Q46xt7",
    "ReM3v00g5SkUneSt3N+IjQbbceM20fZcvUl8QHKPrk666CJRayz6Zu/9rs1yOoaG6gErmWBq",
    "L9ZtSviY/RZyRByJL3oHIV+86aMJcMvFHAucSrjTk38/8PqCYDcTMTHuT75rVG8nQSfLNDBw",
    "KtRrqIun0jpPxyyXtmDl9M3R+QKBgQDnTVrw4tDKdLw5lRz2ND5vc5FBx6ex5qWOalBz3oE4",
    "AP4puvpmsiLTl0H466pRJzZwG1NiqVgBEJRlDp+v5MoWZBwvgv21XfMy0KnKgmowZJ29tqZP",
    "kJhGpcMMs92/nrt/PCUPsbKGSMbD6RXn1+HqOZg6qBvchoG2nH1iUWOWuwKBgQDPaT4LN6sV",
    "XptyhGcUMvmH8NS0PwIdYomdmIRZwUENF4vAflrPl8ta3XxlvM5wQ/aAUVc98icIUJRnxHYl",
    "bBlkdytVIUxnic89t+TSSRySk6wqK/TZ9CSywrhHKP8ATNOZF+OWmBGoidN9hyO9SR8klmXC",
    "Kh+ThKBI9movgX4HKQKBgFdXK27ohuTcHbM0rkH9ylG1dvU62gTgTkWvuX93Vp36Kf9B/onG",
    "3EW/yQagnqiUQQcmGl+YCIYmZ5Kdagk2QGUiGk6KjRjuSAY5KtQwWL67T6EylixXMlkDANsM",
    "FEDmRHCwGmKJvBre4kdZ/Y6VQ1Z5txT3I8Yq+FInV2VHzG4/AoGAK5xhY1JtMq0V2lpkoial",
    "uSO2Vb/53dveO7jZ+1VbLDmLNQpcZdHw/EYd5fZxIcHojsqLoYbNFj57NeZlQTEdlbZI8jly",
    "K0MaxEtqXZzp2Rgb1zIu5bUkEkJHJQ9FrvZ4d3RCcmO/MsToJzjHFwHM/pBxDQZ2ZTo5yZ2m",
    "bh64NSECgYB9U93vlDYK/Ls7arZdn1ilcDpntNYhn4MpLRUxMAfkh82J0g6ommPz/j+mORUA",
    "jJTzIMO3BBqcoS5N9GemQEyjIOimSy4QWkXwwMxL6dQhm/5xcNwtVBzv5KliDSNguogsfNXP",
    "UTvqc+TKsbdv4yWrbSXk4YgxNbIOWuyeHBnkGQ==",
];

const OIDC_TEST_N_B64URL: &[&str] = &[
    "u2ajUfLZTSQRB43ytBj6sAUZPgwTzYdlvFNVS8sR7WS3O1S_iEb_ZXHwpB61n6Az9Ojb3Tnp",
    "M08xlHCjiPpcQU2EMEbt225DO0Q00BFaCXr4yg1vs4nvnTns_GY5XCmm4Jkem1iwKCQ5htSM",
    "e8DqjmVmhzV-LV-06MFHiCold4e1Vm8KJnYEH-TqUkcCLP86PFJti2fTdAm4xvLuMQHaLUAg",
    "w9DCn9P3r_u6ozXeH_yigF_0QWL-WjHujrIC1X9m8qLZ8acYbNLcBxjmubAHto6-i5r_iDNt",
    "SNc-80ckOPd00v4jD0eJ74AdFbm-M_SytxAEmu83ZrBlSR1GLRxA8w",
];

const OIDC_TEST_E_B64URL: &str = "AQAB";

fn join_constants(parts: &[&str]) -> String {
    parts.concat()
}

fn b64url(bytes: &[u8]) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

fn sign_oidc_token(claims: &Value, kid: Option<&str>) -> String {
    let header = match kid {
        Some(kid) => json!({"alg": "RS256", "typ": "JWT", "kid": kid}),
        None => json!({"alg": "RS256", "typ": "JWT"}),
    };
    let header_b64 = b64url(&serde_json::to_vec(&header).expect("header json"));
    let payload_b64 = b64url(&serde_json::to_vec(claims).expect("claims json"));
    let signing_input = format!("{header_b64}.{payload_b64}");
    let pkcs8 = base64::engine::general_purpose::STANDARD
        .decode(join_constants(OIDC_TEST_PKCS8_B64))
        .expect("decode test key");
    let key_pair = RsaKeyPair::from_pkcs8(&pkcs8).expect("parse test key");
    let rng = SystemRandom::new();
    let mut signature = vec![0u8; key_pair.public().modulus_len()];
    key_pair
        .sign(
            &RSA_PKCS1_SHA256,
            &rng,
            signing_input.as_bytes(),
            &mut signature,
        )
        .expect("sign JWT");
    format!("{signing_input}.{}", b64url(&signature))
}

async fn start_jwks_server(
    kid: &str,
) -> (
    String,
    Arc<std::sync::atomic::AtomicUsize>,
    tokio::task::JoinHandle<()>,
) {
    let jwks = json!({
        "keys": [{
            "kty": "RSA",
            "use": "sig",
            "alg": "RS256",
            "kid": kid,
            "n": join_constants(OIDC_TEST_N_B64URL),
            "e": OIDC_TEST_E_B64URL,
        }]
    });
    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let hits_for_handler = hits.clone();
    let app = Router::new().route(
        "/jwks",
        axum::routing::get(move || {
            let jwks = jwks.clone();
            let hits = hits_for_handler.clone();
            async move {
                hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                axum::Json(jwks)
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind jwks");
    let addr = listener.local_addr().expect("jwks addr");
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}/jwks"), hits, task)
}

#[tokio::test]
async fn oidc_bearer_auth_provisions_principals_and_verifies_claims() {
    let context = TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let workspace_id = context.workspace_id.clone();
    let admin_key = context.admin_key.clone();
    let issuer = format!("https://issuer-{}.p6.test", uuid::Uuid::now_v7().simple());
    let audience = "runtide-p6";
    let (jwks_uri, jwks_hits, jwks_task) = start_jwks_server("p6-key").await;
    let verifier = OidcVerifier::new(OidcConfig {
        issuer: issuer.clone(),
        audience: audience.to_owned(),
        jwks_uri,
        workspace_claim: "workspace_id".to_owned(),
        roles_claim: "roles".to_owned(),
        subject_claim: "sub".to_owned(),
    })
    .expect("oidc verifier");
    let router = build_router_with_oidc(context.state(), Arc::new(verifier));
    let now = OffsetDateTime::now_utc().unix_timestamp();

    let base_claims = |subject: &str, roles: Value| {
        json!({
            "iss": issuer.as_str(),
            "aud": audience,
            "sub": subject,
            "workspace_id": workspace_id,
            "roles": roles,
            "name": "OIDC Playground",
            "exp": now + 300,
            "nbf": now - 10,
        })
    };

    let developer_token = sign_oidc_token(
        &base_claims("dev-subject", json!(["developer"])),
        Some("p6-key"),
    );
    // A new OIDC principal is provisioned read-only; token role claims do not
    // grant internal workspace roles.
    let (status, body) = send(
        &router,
        "POST",
        "/v1/agents",
        Auth::Bearer(&developer_token),
        Some(json!({"name": "oidc-agent", "model": "claude-sonnet-4-6"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");

    let (status, principals) = send(
        &router,
        "GET",
        "/v1/runtide/admin/principals",
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{principals}");
    let provisioned = principals["data"]
        .as_array()
        .expect("principals")
        .iter()
        .find(|principal| principal["external_subject"] == "dev-subject")
        .expect("provisioned OIDC principal");
    let principal_id = provisioned["id"]
        .as_str()
        .expect("oidc principal id")
        .to_owned();
    assert_eq!(provisioned["kind"], "user");
    assert_eq!(provisioned["identity_provider"], issuer);
    assert_eq!(provisioned["display_name"], "OIDC Playground");
    assert_eq!(provisioned["roles"], json!(["viewer"]));

    let (status, _) = send(
        &router,
        "GET",
        "/v1/runtide/admin/audit_log",
        Auth::Bearer(&developer_token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // An admin must grant write capabilities; internal roles then dominate
    // later token role claims.
    let (status, granted) = send(
        &router,
        "POST",
        &format!("/v1/runtide/admin/principals/{principal_id}/roles"),
        Auth::ApiKey(&admin_key),
        Some(json!({"role": "developer"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{granted}");
    let (status, body) = send(
        &router,
        "POST",
        "/v1/agents",
        Auth::Bearer(&developer_token),
        Some(json!({"name": "oidc-agent", "model": "claude-sonnet-4-6"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, granted) = send(
        &router,
        "POST",
        &format!("/v1/runtide/admin/principals/{principal_id}/roles"),
        Auth::ApiKey(&admin_key),
        Some(json!({"role": "admin"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{granted}");
    let downgraded_claim_token = sign_oidc_token(
        &base_claims("dev-subject", json!(["viewer"])),
        Some("p6-key"),
    );
    let (status, _) = send(
        &router,
        "GET",
        "/v1/runtide/admin/audit_log",
        Auth::Bearer(&downgraded_claim_token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, created) = send(
        &router,
        "POST",
        "/v1/agents",
        Auth::Bearer(&downgraded_claim_token),
        Some(json!({"name": "admin-oidc-agent", "model": "claude-sonnet-4-6"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");

    // New viewer subjects are read-only until an admin grants a role.
    let viewer_token = sign_oidc_token(
        &base_claims("viewer-subject", json!(["viewer"])),
        Some("p6-key"),
    );
    let (status, _) = send(
        &router,
        "GET",
        "/v1/agents",
        Auth::Bearer(&viewer_token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send(
        &router,
        "POST",
        "/v1/agents",
        Auth::Bearer(&viewer_token),
        Some(json!({"name": "denied", "model": "claude-sonnet-4-6"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Workspace selection requires the signed workspace claim; the header
    // cannot substitute for it.
    let mut no_workspace_claims = base_claims("header-subject", json!(["viewer"]));
    no_workspace_claims
        .as_object_mut()
        .expect("object")
        .remove("workspace_id");
    let header_token = sign_oidc_token(&no_workspace_claims, Some("p6-key"));
    let (status, _) = send(
        &router,
        "GET",
        "/v1/agents",
        Auth::Bearer(&header_token),
        None,
        &[("anthropic-workspace-id", workspace_id.as_str())],
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _) = send(
        &router,
        "GET",
        "/v1/agents",
        Auth::Bearer(&developer_token),
        None,
        &[("anthropic-workspace-id", "ws_other")],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Invalid signatures and claims are rejected.
    let expired_claims = json!({
        "iss": issuer.as_str(),
        "aud": audience,
        "sub": "expired-subject",
        "workspace_id": workspace_id,
        "roles": ["viewer"],
        "exp": now - 60,
    });
    let expired = sign_oidc_token(&expired_claims, Some("p6-key"));
    let (status, _) = send(
        &router,
        "GET",
        "/v1/agents",
        Auth::Bearer(&expired),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let wrong_audience = sign_oidc_token(
        &json!({
            "iss": issuer.as_str(),
            "aud": "other-audience",
            "sub": "aud-subject",
            "workspace_id": workspace_id,
            "exp": now + 300,
        }),
        Some("p6-key"),
    );
    let (status, _) = send(
        &router,
        "GET",
        "/v1/agents",
        Auth::Bearer(&wrong_audience),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let (signing_part, signature_part) = developer_token.rsplit_once('.').expect("signature");
    let replacement = if signature_part.ends_with('A') {
        "B"
    } else {
        "A"
    };
    let tampered = format!(
        "{signing_part}.{}{replacement}",
        &signature_part[..signature_part.len() - 1]
    );
    let (status, _) = send(
        &router,
        "GET",
        "/v1/agents",
        Auth::Bearer(&tampered),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let unknown_kid = sign_oidc_token(
        &base_claims("kid-subject", json!(["viewer"])),
        Some("missing-key"),
    );
    let (status, _) = send(
        &router,
        "GET",
        "/v1/agents",
        Auth::Bearer(&unknown_kid),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _) = send(
        &router,
        "GET",
        "/v1/agents",
        Auth::Bearer(&unknown_kid),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(
        jwks_hits.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "unknown kid must not trigger per-request JWKS fetches"
    );

    let header_b64 = b64url(br#"{"alg":"none","typ":"JWT"}"#);
    let payload_b64 = b64url(
        &serde_json::to_vec(&base_claims("none-subject", json!(["viewer"]))).expect("claims"),
    );
    let unsigned = format!("{header_b64}.{payload_b64}.");
    let (status, _) = send(
        &router,
        "GET",
        "/v1/agents",
        Auth::Bearer(&unsigned),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Admin-created OIDC mappings must match the configured issuer and stay
    // unique within the workspace.
    let (status, mapped) = send(
        &router,
        "POST",
        "/v1/runtide/admin/principals",
        Auth::ApiKey(&admin_key),
        Some(json!({
            "kind": "user",
            "display_name": "Admin Mapped User",
            "role": "viewer",
            "identity_provider": issuer,
            "external_subject": "admin-mapped-subject"
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{mapped}");
    // A single trailing-slash difference between the configured issuer and the
    // admin-supplied provider is accepted; the stored value is canonicalized to
    // the configured issuer so OIDC login lookup matches.
    let slash_issuer = format!("{issuer}/");
    let (status, trailing_slash) = send(
        &router,
        "POST",
        "/v1/runtide/admin/principals",
        Auth::ApiKey(&admin_key),
        Some(json!({
            "kind": "user",
            "display_name": "Trailing Slash Mapped User",
            "role": "viewer",
            "identity_provider": slash_issuer,
            "external_subject": "trailing-slash-subject"
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{trailing_slash}");
    assert_eq!(trailing_slash["identity_provider"], issuer);
    let (status, double_slash) = send(
        &router,
        "POST",
        "/v1/runtide/admin/principals",
        Auth::ApiKey(&admin_key),
        Some(json!({
            "kind": "user",
            "display_name": "Double Slash Issuer",
            "role": "viewer",
            "identity_provider": format!("{issuer}//"),
            "external_subject": "double-slash-subject"
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{double_slash}");
    let (status, duplicate) = send(
        &router,
        "POST",
        "/v1/runtide/admin/principals",
        Auth::ApiKey(&admin_key),
        Some(json!({
            "kind": "user",
            "display_name": "Duplicate Mapping",
            "role": "viewer",
            "identity_provider": issuer,
            "external_subject": "admin-mapped-subject"
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{duplicate}");
    let (status, wrong_issuer) = send(
        &router,
        "POST",
        "/v1/runtide/admin/principals",
        Auth::ApiKey(&admin_key),
        Some(json!({
            "kind": "user",
            "display_name": "Wrong Issuer",
            "role": "viewer",
            "identity_provider": "https://other-issuer.test",
            "external_subject": "other-subject"
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{wrong_issuer}");

    // Disabling the mapped principal denies future OIDC tokens.
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/runtide/admin/principals/{principal_id}/disable"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send(
        &router,
        "GET",
        "/v1/agents",
        Auth::Bearer(&downgraded_claim_token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    jwks_task.abort();
    let _ = jwks_task.await;
}

#[tokio::test]
async fn oidc_subject_mappings_are_workspace_scoped() {
    let server = TestServer::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let store = server.store.clone();
    let issuer = format!("https://issuer-{}.test", unique("scope"));
    let workspace_b = unique("ws_oidc_b");
    store
        .bootstrap_workspace(
            &workspace_b,
            &ma_api::ids::new_id(ma_api::ids::IdPrefix::ApiKey),
            &workspace_b,
            true,
        )
        .await
        .expect("bootstrap workspace B");
    let workspace_c = unique("ws_oidc_c");
    store
        .bootstrap_workspace(
            &workspace_c,
            &ma_api::ids::new_id(ma_api::ids::IdPrefix::ApiKey),
            &workspace_c,
            true,
        )
        .await
        .expect("bootstrap workspace C");

    // A mapping created by an admin in workspace B must not block login for
    // the same IdP subject in workspace C.
    let squatted = store
        .create_principal(
            &workspace_b,
            &unique("prin"),
            ma_store::principal::NewPrincipal {
                kind: "user",
                display_name: "Mapped In B",
                identity_provider: Some(&issuer),
                external_subject: Some("victim-subject"),
                role: Some(ma_domain::identity::Role::Viewer),
            },
            "test",
        )
        .await
        .expect("create mapping in B");
    let resolved_b = store
        .provision_oidc_principal(&workspace_b, &issuer, "victim-subject", "B")
        .await
        .expect("resolve B")
        .expect("mapping in B");
    assert_eq!(resolved_b.principal_id, squatted.id);
    assert_eq!(resolved_b.role, ma_domain::identity::Role::Viewer);

    let resolved_c = store
        .provision_oidc_principal(&workspace_c, &issuer, "victim-subject", "C")
        .await
        .expect("resolve C")
        .expect("workspace C must provision its own principal");
    assert_ne!(resolved_c.principal_id, squatted.id);
    assert_eq!(resolved_c.role, ma_domain::identity::Role::Viewer);
    let resolved_c_again = store
        .provision_oidc_principal(&workspace_c, &issuer, "victim-subject", "C")
        .await
        .expect("resolve C again")
        .expect("same mapping");
    assert_eq!(resolved_c_again.principal_id, resolved_c.principal_id);

    // Duplicate mappings remain rejected within the same workspace.
    let duplicate = store
        .create_principal(
            &workspace_c,
            &unique("prin"),
            ma_store::principal::NewPrincipal {
                kind: "user",
                display_name: "Duplicate In C",
                identity_provider: Some(&issuer),
                external_subject: Some("victim-subject"),
                role: Some(ma_domain::identity::Role::Viewer),
            },
            "test",
        )
        .await;
    assert!(
        matches!(duplicate, Err(ma_store::StoreError::Conflict(_))),
        "same-workspace duplicate must conflict: {duplicate:?}"
    );
}

#[tokio::test]
async fn oidc_cannot_access_work_routes_and_disabled_owner_role_can_be_revoked() {
    let context = TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let store = &context.store;
    let workspace_id = context.workspace_id.clone();
    let admin_key = context.admin_key.clone();
    let issuer = format!("https://issuer-{}.work.test", uuid::Uuid::now_v7().simple());
    let audience = "runtide-work-guard";
    let (jwks_uri, _jwks_hits, jwks_task) = start_jwks_server("work-guard-key").await;
    let verifier = OidcVerifier::new(OidcConfig {
        issuer: issuer.clone(),
        audience: audience.to_owned(),
        jwks_uri,
        workspace_claim: "workspace_id".to_owned(),
        roles_claim: "roles".to_owned(),
        subject_claim: "sub".to_owned(),
    })
    .expect("oidc verifier");
    let router = build_router_with_oidc(context.state(), Arc::new(verifier));

    // Create a self-hosted environment so its work endpoints exist.
    let (status, env) = send(
        &router,
        "POST",
        "/v1/environments",
        Auth::ApiKey(&admin_key),
        Some(json!({"name": "oidc-work-env", "config": {"type": "self_hosted"}})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{env}");
    let env_id = env["id"].as_str().expect("env id").to_owned();

    // Provision an OIDC owner principal and verify it is still blocked from
    // worker-only environment work endpoints.
    let oidc_principal_id = unique("prin");
    store
        .create_principal(
            &workspace_id,
            &oidc_principal_id,
            ma_store::principal::NewPrincipal {
                kind: "user",
                display_name: "OIDC Owner",
                identity_provider: Some(&issuer),
                external_subject: Some("oidc-owner-sub"),
                role: Some(ma_domain::identity::Role::Owner),
            },
            "test",
        )
        .await
        .expect("create oidc owner");
    let now = OffsetDateTime::now_utc().unix_timestamp();
    let oidc_token = sign_oidc_token(
        &json!({
            "iss": issuer.as_str(),
            "aud": audience,
            "sub": "oidc-owner-sub",
            "workspace_id": workspace_id,
            "roles": ["owner"],
            "exp": now + 300,
            "nbf": now - 10,
        }),
        Some("work-guard-key"),
    );

    for (method, path) in [
        ("GET", format!("/v1/environments/{env_id}/work/poll")),
        ("GET", format!("/v1/environments/{env_id}/work/stats")),
        ("GET", format!("/v1/environments/{env_id}/work")),
        (
            "POST",
            format!("/v1/environments/{env_id}/work/work_nonexistent/ack"),
        ),
        (
            "POST",
            format!("/v1/environments/{env_id}/work/work_nonexistent/heartbeat"),
        ),
        (
            "POST",
            format!("/v1/environments/{env_id}/work/work_nonexistent/stop"),
        ),
    ] {
        let (status, body) =
            send(&router, method, &path, Auth::Bearer(&oidc_token), None, &[]).await;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "OIDC token must be denied on {method} {path}: {body}"
        );
    }

    // Disabling the second owner leaves only one enabled owner; revoking the
    // owner role from that already-disabled principal must still succeed.
    store
        .disable_principal(&workspace_id, &oidc_principal_id, "test", true)
        .await
        .expect("disable second owner");
    let revoked = store
        .revoke_principal_role(
            &workspace_id,
            &oidc_principal_id,
            ma_domain::identity::Role::Owner,
            "test",
        )
        .await
        .expect("revoking owner role from disabled principal must succeed");
    assert_eq!(revoked.role, "owner");

    jwks_task.abort();
}
