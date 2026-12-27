// SPDX-License-Identifier: Apache-2.0

//! OAuth refresh lease, rotation CAS, and public projection tests for vault
//! credentials. Each test runs against a fresh temporary database.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

use std::{error::Error, time::Duration};

use ma_store::kms::LocalKms;
use ma_store::vaults::{
    CommitRotatedOutcome, CredentialUpdate, RotatedOAuthToken, public_oauth_refresh,
};
use ma_store::{Store, StoreError};
use serde_json::{Value, json};
use time::OffsetDateTime;

#[path = "vaults_oauth/auth_edges.rs"]
mod auth_edges;
#[path = "../../../tests/support/mod.rs"]
mod support;

use support::db::{unique, with_temp_database};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

macro_rules! ensure {
    ($condition:expr, $($arg:tt)*) => {
        if !$condition {
            return Err(Box::<dyn Error>::from(format!($($arg)*)));
        }
    };
}

async fn seed_workspace(store: &Store) -> TestResult<String> {
    let workspace_id = unique("ws_oauth");
    sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
        .bind(&workspace_id)
        .execute(store.pool())
        .await?;
    Ok(workspace_id)
}

fn refresh_config(refresh_token: &str) -> Value {
    json!({
        "refresh_token": refresh_token,
        "token_endpoint": "https://auth.example.com/token",
        "client_id": "client-1",
        "scope": "read write",
        "resource": "https://mcp.example.com/mcp",
        "token_endpoint_auth": {
            "type": "client_secret_basic",
            "client_secret": "client-secret-value"
        }
    })
}

fn public_for(secret: &Value) -> Value {
    let mut public = json!({
        "type": "mcp_oauth",
        "mcp_server_url": "https://mcp.example.com/mcp",
    });
    if let Some(expires_at) = secret.get("expires_at") {
        public["expires_at"] = expires_at.clone();
    }
    if let Some(refresh) = secret.get("refresh").and_then(public_oauth_refresh) {
        public["refresh"] = refresh;
    }
    public
}

async fn create_oauth_credential(
    store: &Store,
    workspace_id: &str,
    vault_id: &str,
    credential_id: &str,
    kms: &LocalKms,
    secret: &Value,
) -> TestResult<()> {
    store
        .create_credential(
            credential_id,
            workspace_id,
            vault_id,
            Some("oauth"),
            &json!({}),
            "mcp_oauth",
            &public_for(secret),
            secret,
            kms,
            "test",
        )
        .await?;
    Ok(())
}

#[tokio::test]
async fn refresh_lease_is_owner_fenced_and_commit_rotates_tokens() {
    with_temp_database("runtide_vaults_lease", |url| async move {
        let store = support::db::connect_migrated(&url).await?;
        let workspace_id = seed_workspace(&store).await?;
        let kms = LocalKms::new("vaults-oauth-test-key");
        let vault_id = unique("vlt_oauth");
        store
            .create_vault(&vault_id, &workspace_id, "oauth", &json!({}), "test")
            .await?;
        let credential_id = unique("vcrd_oauth");
        let secret = json!({
            "access_token": "old-access-token",
            "mcp_server_url": "https://mcp.example.com/mcp",
            "expires_at": "2030-01-01T00:00:00Z",
            "refresh": refresh_config("old-refresh-token"),
        });
        create_oauth_credential(
            &store,
            &workspace_id,
            &vault_id,
            &credential_id,
            &kms,
            &secret,
        )
        .await?;
        let row = store
            .get_credential(&workspace_id, &vault_id, &credential_id)
            .await?;
        let public = row.auth_public.to_string();
        ensure!(!public.contains("old-access-token"), "public leaked access");
        ensure!(
            !public.contains("old-refresh-token"),
            "public leaked refresh"
        );
        ensure!(
            !public.contains("client-secret-value"),
            "public leaked secret"
        );
        ensure!(
            row.auth_public["refresh"]["token_endpoint"] == "https://auth.example.com/token",
            "refresh projection missing: {}",
            row.auth_public
        );

        let claimed = store
            .claim_credential_refresh_lease(
                &workspace_id,
                &vault_id,
                &credential_id,
                &row.secret_nonce,
                &row.secret_ciphertext,
                "owner-a",
                Duration::from_secs(30),
            )
            .await?;
        ensure!(claimed.is_some(), "first claim should succeed");
        ensure!(
            claimed
                .as_ref()
                .and_then(|item| item.oauth_refresh_lease_owner.as_deref())
                == Some("owner-a"),
            "lease owner not recorded"
        );
        let contested = store
            .claim_credential_refresh_lease(
                &workspace_id,
                &vault_id,
                &credential_id,
                &row.secret_nonce,
                &row.secret_ciphertext,
                "owner-b",
                Duration::from_secs(30),
            )
            .await?;
        ensure!(contested.is_none(), "live lease must block other owners");
        ensure!(
            !store
                .renew_credential_refresh_lease(
                    &workspace_id,
                    &vault_id,
                    &credential_id,
                    "owner-b",
                    Duration::from_secs(30),
                )
                .await?,
            "other owner must not renew"
        );
        ensure!(
            store
                .renew_credential_refresh_lease(
                    &workspace_id,
                    &vault_id,
                    &credential_id,
                    "owner-a",
                    Duration::from_secs(30),
                )
                .await?,
            "owner should renew"
        );
        let wrong_owner = store
            .commit_rotated_oauth_token(
                &workspace_id,
                &vault_id,
                &credential_id,
                &row.secret_nonce,
                &row.secret_ciphertext,
                "owner-b",
                &RotatedOAuthToken {
                    access_token: "wrong".to_owned(),
                    refresh_token: None,
                    expires_at: None,
                },
                &kms,
                "test",
            )
            .await?;
        ensure!(
            matches!(wrong_owner, CommitRotatedOutcome::Conflict),
            "wrong owner commit should conflict"
        );
        let wrong_cas = store
            .commit_rotated_oauth_token(
                &workspace_id,
                &vault_id,
                &credential_id,
                &[0u8; 12],
                &row.secret_ciphertext,
                "owner-a",
                &RotatedOAuthToken {
                    access_token: "wrong".to_owned(),
                    refresh_token: None,
                    expires_at: None,
                },
                &kms,
                "test",
            )
            .await?;
        ensure!(
            matches!(wrong_cas, CommitRotatedOutcome::Conflict),
            "stale secret bytes commit should conflict"
        );

        store
            .release_credential_refresh_lease(&workspace_id, &vault_id, &credential_id, "owner-a")
            .await?;
        let short = store
            .claim_credential_refresh_lease(
                &workspace_id,
                &vault_id,
                &credential_id,
                &row.secret_nonce,
                &row.secret_ciphertext,
                "owner-short",
                Duration::from_millis(20),
            )
            .await?;
        ensure!(short.is_some(), "short lease claim");
        sqlx::query(
            "UPDATE credentials              SET oauth_refresh_lease_expires_at = now() - interval '1 second'              WHERE workspace_id = $1 AND id = $2",
        )
        .bind(&workspace_id)
        .bind(&credential_id)
        .execute(store.pool())
        .await?;
        let takeover = store
            .claim_credential_refresh_lease(
                &workspace_id,
                &vault_id,
                &credential_id,
                &row.secret_nonce,
                &row.secret_ciphertext,
                "owner-takeover",
                Duration::from_secs(30),
            )
            .await?;
        ensure!(takeover.is_some(), "expired lease should be takeable");
        store
            .release_credential_refresh_lease(
                &workspace_id,
                &vault_id,
                &credential_id,
                "owner-takeover",
            )
            .await?;

        let claimed = store
            .claim_credential_refresh_lease(
                &workspace_id,
                &vault_id,
                &credential_id,
                &row.secret_nonce,
                &row.secret_ciphertext,
                "owner-a",
                Duration::from_secs(30),
            )
            .await?
            .ok_or("claim")?;
        let expires_at = OffsetDateTime::now_utc() + time::Duration::hours(1);
        let committed = store
            .commit_rotated_oauth_token(
                &workspace_id,
                &vault_id,
                &credential_id,
                &claimed.secret_nonce,
                &claimed.secret_ciphertext,
                "owner-a",
                &RotatedOAuthToken {
                    access_token: "new-access-token".to_owned(),
                    refresh_token: Some("new-refresh-token".to_owned()),
                    expires_at: Some(expires_at),
                },
                &kms,
                "system:mcp_oauth",
            )
            .await?;
        let CommitRotatedOutcome::Committed(new_row) = committed else {
            return Err("commit should succeed".into());
        };
        ensure!(
            new_row.oauth_refresh_lease_owner.is_none(),
            "commit clears lease owner"
        );
        ensure!(
            new_row.oauth_refresh_lease_expires_at.is_none(),
            "commit clears lease expiry"
        );
        ensure!(
            new_row.secret_ciphertext != row.secret_ciphertext,
            "fresh ciphertext expected"
        );
        ensure!(
            new_row.auth_public["expires_at"].is_string(),
            "public expiry updated: {}",
            new_row.auth_public
        );
        ensure!(
            new_row.auth_public["refresh"]["client_id"] == "client-1",
            "refresh projection preserved: {}",
            new_row.auth_public
        );
        ensure!(
            new_row.auth_public.get("refresh").is_some_and(|refresh| {
                refresh.get("refresh_token").is_none() && refresh.get("client_secret").is_none()
            }),
            "public refresh must stay non-secret"
        );
        let secret = store
            .decrypt_credential_secret(&workspace_id, &new_row, &kms)
            .await?;
        ensure!(
            secret["access_token"] == "new-access-token",
            "access token not rotated: {secret}"
        );
        ensure!(
            secret["refresh"]["refresh_token"] == "new-refresh-token",
            "refresh token not rotated: {secret}"
        );
        ensure!(
            secret["refresh"]["client_id"] == "client-1"
                && secret["refresh"]["scope"] == "read write"
                && secret["refresh"]["resource"] == "https://mcp.example.com/mcp",
            "unrelated refresh config must be preserved: {secret}"
        );
        ensure!(
            secret["refresh"]["token_endpoint_auth"]["client_secret"] == "client-secret-value",
            "client secret must be preserved"
        );
        let stored_expires = secret["expires_at"].as_str().ok_or("expires_at")?;
        let parsed = OffsetDateTime::parse(
            stored_expires,
            &time::format_description::well_known::Rfc3339,
        )?;
        ensure!(
            (parsed - expires_at).abs() < time::Duration::seconds(1),
            "expiry mismatch"
        );
        let audit_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM audit_log \
             WHERE workspace_id = $1 AND action = 'credential.refresh' AND resource_id = $2",
        )
        .bind(&workspace_id)
        .bind(&credential_id)
        .fetch_one(store.pool())
        .await?;
        ensure!(audit_count == 1, "expected one refresh audit row");
        let audit_details: Option<Value> = sqlx::query_scalar(
            "SELECT to_jsonb(a) FROM audit_log a \
             WHERE workspace_id = $1 AND action = 'credential.refresh' LIMIT 1",
        )
        .bind(&workspace_id)
        .fetch_one(store.pool())
        .await?;
        let audit_text = audit_details.unwrap_or(Value::Null).to_string();
        for secret in [
            "old-access-token",
            "new-access-token",
            "old-refresh-token",
            "new-refresh-token",
            "client-secret-value",
        ] {
            ensure!(!audit_text.contains(secret), "audit leaked {secret}");
        }

        // A second rotation without a new refresh token preserves the stored one.
        let claimed = store
            .claim_credential_refresh_lease(
                &workspace_id,
                &vault_id,
                &credential_id,
                &new_row.secret_nonce,
                &new_row.secret_ciphertext,
                "owner-c",
                Duration::from_secs(30),
            )
            .await?
            .ok_or("reclaim")?;
        let committed = store
            .commit_rotated_oauth_token(
                &workspace_id,
                &vault_id,
                &credential_id,
                &claimed.secret_nonce,
                &claimed.secret_ciphertext,
                "owner-c",
                &RotatedOAuthToken {
                    access_token: "third-access-token".to_owned(),
                    refresh_token: None,
                    expires_at: None,
                },
                &kms,
                "system:mcp_oauth",
            )
            .await?;
        let CommitRotatedOutcome::Committed(third_row) = committed else {
            return Err("second commit should succeed".into());
        };
        ensure!(
            third_row.auth_public.get("expires_at").is_none(),
            "missing expires_in clears public expiry"
        );
        let secret = store
            .decrypt_credential_secret(&workspace_id, &third_row, &kms)
            .await?;
        ensure!(
            secret["access_token"] == "third-access-token",
            "third access token"
        );
        ensure!(
            secret["refresh"]["refresh_token"] == "new-refresh-token",
            "stored refresh token preserved when not rotated"
        );
        ensure!(
            secret.get("expires_at").is_none(),
            "stale expiry must not survive"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn update_conflicts_with_live_lease_and_refresh_replacement_supersedes() {
    with_temp_database("runtide_vaults_update_lease", |url| async move {
        let store = support::db::connect_migrated(&url).await?;
        let workspace_id = seed_workspace(&store).await?;
        let kms = LocalKms::new("vaults-oauth-update-key");
        let vault_id = unique("vlt_oauth_upd");
        store
            .create_vault(&vault_id, &workspace_id, "oauth", &json!({}), "test")
            .await?;
        let credential_id = unique("vcrd_oauth_upd");
        let secret = json!({
            "access_token": "old-access-token",
            "mcp_server_url": "https://mcp.example.com/mcp",
            "refresh": refresh_config("old-refresh-token"),
        });
        create_oauth_credential(
            &store,
            &workspace_id,
            &vault_id,
            &credential_id,
            &kms,
            &secret,
        )
        .await?;
        let row = store
            .get_credential(&workspace_id, &vault_id, &credential_id)
            .await?;
        store
            .claim_credential_refresh_lease(
                &workspace_id,
                &vault_id,
                &credential_id,
                &row.secret_nonce,
                &row.secret_ciphertext,
                "owner-a",
                Duration::from_secs(30),
            )
            .await?
            .ok_or("claim")?;

        let conflict = store
            .update_credential(
                &workspace_id,
                &vault_id,
                &credential_id,
                CredentialUpdate {
                    auth: Some(json!({"type": "mcp_oauth", "access_token": "manual-token"})),
                    ..Default::default()
                },
                &kms,
                "user",
            )
            .await;
        ensure!(
            matches!(conflict, Err(StoreError::Conflict(_))),
            "access token update must conflict with live lease: {conflict:?}"
        );
        let secret_conflict = store
            .update_credential(
                &workspace_id,
                &vault_id,
                &credential_id,
                CredentialUpdate {
                    auth: Some(json!({"type": "mcp_oauth", "refresh": {"scope": "admin"}})),
                    ..Default::default()
                },
                &kms,
                "user",
            )
            .await;
        ensure!(
            matches!(secret_conflict, Err(StoreError::Conflict(_))),
            "refresh config update must conflict with live lease"
        );

        let metadata_update = store
            .update_credential(
                &workspace_id,
                &vault_id,
                &credential_id,
                CredentialUpdate {
                    display_name: Some("renamed".to_owned()),
                    ..Default::default()
                },
                &kms,
                "user",
            )
            .await?;
        ensure!(
            metadata_update.oauth_refresh_lease_owner.as_deref() == Some("owner-a"),
            "metadata-only update must keep the lease"
        );

        let superseded = store
            .update_credential(
                &workspace_id,
                &vault_id,
                &credential_id,
                CredentialUpdate {
                    auth: Some(json!({
                        "type": "mcp_oauth",
                        "refresh": {"refresh_token": "user-replacement-refresh"}
                    })),
                    ..Default::default()
                },
                &kms,
                "user",
            )
            .await?;
        ensure!(
            superseded.oauth_refresh_lease_owner.is_none()
                && superseded.oauth_refresh_lease_expires_at.is_none(),
            "refresh token replacement must supersede the lease"
        );
        let secret = store
            .decrypt_credential_secret(&workspace_id, &superseded, &kms)
            .await?;
        ensure!(
            secret["refresh"]["refresh_token"] == "user-replacement-refresh",
            "user refresh token stored"
        );
        let stale_commit = store
            .commit_rotated_oauth_token(
                &workspace_id,
                &vault_id,
                &credential_id,
                &row.secret_nonce,
                &row.secret_ciphertext,
                "owner-a",
                &RotatedOAuthToken {
                    access_token: "stale-rotation".to_owned(),
                    refresh_token: None,
                    expires_at: None,
                },
                &kms,
                "system:mcp_oauth",
            )
            .await?;
        ensure!(
            matches!(stale_commit, CommitRotatedOutcome::Conflict),
            "superseded holder must conflict, not overwrite user token"
        );

        store
            .claim_credential_refresh_lease(
                &workspace_id,
                &vault_id,
                &credential_id,
                &superseded.secret_nonce,
                &superseded.secret_ciphertext,
                "owner-b",
                Duration::from_secs(30),
            )
            .await?
            .ok_or("claim b")?;
        let cleared = store
            .update_credential(
                &workspace_id,
                &vault_id,
                &credential_id,
                CredentialUpdate {
                    auth: Some(json!({"type": "mcp_oauth", "refresh": null})),
                    ..Default::default()
                },
                &kms,
                "user",
            )
            .await?;
        ensure!(
            cleared.oauth_refresh_lease_owner.is_none(),
            "clearing refresh must also supersede the lease"
        );
        ensure!(
            cleared.auth_public.get("refresh").is_none(),
            "public refresh projection removed: {}",
            cleared.auth_public
        );
        let secret = store
            .decrypt_credential_secret(&workspace_id, &cleared, &kms)
            .await?;
        ensure!(
            secret.get("refresh").is_none(),
            "secret refresh configuration removed"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn update_syncs_public_refresh_projection() {
    with_temp_database("runtide_vaults_projection", |url| async move {
        let store = support::db::connect_migrated(&url).await?;
        let workspace_id = seed_workspace(&store).await?;
        let kms = LocalKms::new("vaults-oauth-projection-key");
        let vault_id = unique("vlt_oauth_proj");
        store
            .create_vault(&vault_id, &workspace_id, "oauth", &json!({}), "test")
            .await?;
        let credential_id = unique("vcrd_oauth_proj");
        let secret = json!({
            "access_token": "old-access-token",
            "mcp_server_url": "https://mcp.example.com/mcp",
            "refresh": refresh_config("old-refresh-token"),
        });
        create_oauth_credential(
            &store,
            &workspace_id,
            &vault_id,
            &credential_id,
            &kms,
            &secret,
        )
        .await?;
        let updated = store
            .update_credential(
                &workspace_id,
                &vault_id,
                &credential_id,
                CredentialUpdate {
                    auth: Some(json!({
                        "type": "mcp_oauth",
                        "refresh": {
                            "client_id": "client-2",
                            "scope": null,
                            "token_endpoint_auth": {
                                "type": "none",
                                "client_secret": null
                            }
                        }
                    })),
                    ..Default::default()
                },
                &kms,
                "user",
            )
            .await?;
        let public_refresh = &updated.auth_public["refresh"];
        ensure!(
            public_refresh["client_id"] == "client-2",
            "client id updated: {public_refresh}"
        );
        ensure!(
            public_refresh.get("scope").is_none(),
            "cleared scope removed: {public_refresh}"
        );
        ensure!(
            public_refresh["token_endpoint_auth"]["type"] == "none",
            "auth type updated: {public_refresh}"
        );
        ensure!(
            public_refresh["token_endpoint_auth"]
                .get("client_secret")
                .is_none(),
            "client secret never public"
        );
        let secret = store
            .decrypt_credential_secret(&workspace_id, &updated, &kms)
            .await?;
        ensure!(
            secret["refresh"]["client_id"] == "client-2"
                && secret["refresh"]["token_endpoint_auth"]["type"] == "none",
            "secret merged: {secret}"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn resolve_session_returns_expired_oauth_with_refresh_metadata() {
    with_temp_database("runtide_vaults_resolve_oauth", |url| async move {
        let store = support::db::connect_migrated(&url).await?;
        let workspace_id = seed_workspace(&store).await?;
        let kms = LocalKms::new("vaults-oauth-resolve-key");
        let vault_id = unique("vlt_oauth_res");
        store
            .create_vault(&vault_id, &workspace_id, "oauth", &json!({}), "test")
            .await?;
        let oauth_id = unique("vcrd_oauth_res");
        let expired = "2020-01-01T00:00:00Z";
        let secret = json!({
            "access_token": "expired-access-token",
            "mcp_server_url": "https://mcp.example.com/mcp",
            "expires_at": expired,
            "refresh": refresh_config("refresh-token"),
        });
        create_oauth_credential(&store, &workspace_id, &vault_id, &oauth_id, &kms, &secret).await?;
        let static_id = unique("vcrd_static_res");
        store
            .create_credential(
                &static_id,
                &workspace_id,
                &vault_id,
                Some("static"),
                &json!({}),
                "static_bearer",
                &json!({"mcp_server_url": "https://static.example.com/mcp"}),
                &json!({"token": "static-token"}),
                &kms,
                "test",
            )
            .await?;
        let resolved = store
            .resolve_session_mcp_credentials(&workspace_id, std::slice::from_ref(&vault_id), &kms)
            .await?;
        ensure!(
            resolved.len() == 2,
            "both credentials resolved: {resolved:?}"
        );
        let oauth = resolved
            .iter()
            .find(|item| item.credential_id == oauth_id)
            .ok_or("oauth resolved")?;
        ensure!(
            oauth.bearer_token == "expired-access-token",
            "expired oauth token must not be dropped"
        );
        ensure!(oauth.refreshable, "refreshable metadata");
        let expires_at = oauth.expires_at.ok_or("expires_at metadata")?;
        let expected =
            OffsetDateTime::parse(expired, &time::format_description::well_known::Rfc3339)?;
        ensure!(expires_at == expected, "expiry metadata preserved");
        let static_item = resolved
            .iter()
            .find(|item| item.credential_id == static_id)
            .ok_or("static resolved")?;
        ensure!(
            !static_item.refreshable && static_item.expires_at.is_none(),
            "static metadata"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn archived_credential_and_vault_fail_closed() {
    with_temp_database("runtide_vaults_archived_oauth", |url| async move {
        let store = support::db::connect_migrated(&url).await?;
        let workspace_id = seed_workspace(&store).await?;
        let kms = LocalKms::new("vaults-oauth-archive-key");
        let vault_id = unique("vlt_oauth_arch");
        store
            .create_vault(&vault_id, &workspace_id, "oauth", &json!({}), "test")
            .await?;
        let credential_id = unique("vcrd_oauth_arch");
        let secret = json!({
            "access_token": "access-token",
            "mcp_server_url": "https://mcp.example.com/mcp",
            "refresh": refresh_config("refresh-token"),
        });
        create_oauth_credential(
            &store,
            &workspace_id,
            &vault_id,
            &credential_id,
            &kms,
            &secret,
        )
        .await?;
        let row = store
            .get_credential(&workspace_id, &vault_id, &credential_id)
            .await?;
        store
            .archive_credential(&workspace_id, &vault_id, &credential_id, "test")
            .await?;
        ensure!(
            store
                .load_active_credential(&workspace_id, &vault_id, &credential_id)
                .await?
                .is_none(),
            "archived credential must not load"
        );
        ensure!(
            store
                .claim_credential_refresh_lease(
                    &workspace_id,
                    &vault_id,
                    &credential_id,
                    &row.secret_nonce,
                    &row.secret_ciphertext,
                    "owner",
                    Duration::from_secs(30),
                )
                .await?
                .is_none(),
            "archived credential must not be claimable"
        );

        let vault_two = unique("vlt_oauth_arch2");
        store
            .create_vault(&vault_two, &workspace_id, "oauth2", &json!({}), "test")
            .await?;
        let credential_two = unique("vcrd_oauth_arch2");
        create_oauth_credential(
            &store,
            &workspace_id,
            &vault_two,
            &credential_two,
            &kms,
            &secret,
        )
        .await?;
        store
            .archive_vault(&workspace_id, &vault_two, "test")
            .await?;
        ensure!(
            store
                .load_active_credential(&workspace_id, &vault_two, &credential_two)
                .await?
                .is_none(),
            "credential under archived vault must not load"
        );
        Ok(())
    })
    .await
}
