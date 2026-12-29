// SPDX-License-Identifier: Apache-2.0

//! Vault credential auth merge validation and session resolution edge cases.

use std::error::Error;

use ma_store::StoreError;
use ma_store::kms::LocalKms;
use ma_store::vaults::{CommitRotatedOutcome, CredentialUpdate, RotatedOAuthToken};
use serde_json::json;
use time::OffsetDateTime;

use super::create_oauth_credential;
use super::refresh_config;
use super::seed_workspace;
use super::support;
use super::support::db::{unique, with_temp_database};

macro_rules! ensure {
    ($condition:expr, $($arg:tt)*) => {
        if !$condition {
            return Err(Box::<dyn Error>::from(format!($($arg)*)));
        }
    };
}

#[tokio::test]
async fn rotation_omitting_expires_in_drops_an_expired_stored_expiry() {
    with_temp_database("runtide_vaults_expired_expiry", |url| async move {
        let store = support::db::connect_migrated(&url).await?;
        let workspace_id = seed_workspace(&store).await?;
        let kms = LocalKms::new("vaults-oauth-expiry-key");
        let vault_id = unique("vlt_oauth_expiry");
        store
            .create_vault(&vault_id, &workspace_id, "oauth", &json!({}), "test")
            .await?;
        let credential_id = unique("vcrd_oauth_expiry");
        let secret = json!({
            "access_token": "old-access-token",
            "mcp_server_url": "https://mcp.example.com/mcp",
            "expires_at": "2020-01-01T00:00:00Z",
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
        let claimed = store
            .claim_credential_refresh_lease(
                &workspace_id,
                &vault_id,
                &credential_id,
                &row.secret_nonce,
                &row.secret_ciphertext,
                "owner-a",
                std::time::Duration::from_secs(30),
            )
            .await?
            .ok_or("claim")?;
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
                    refresh_token: None,
                    expires_at: None,
                },
                &kms,
                "system:mcp_oauth",
            )
            .await?;
        let CommitRotatedOutcome::Committed(new_row) = committed else {
            return Err("commit should succeed".into());
        };
        ensure!(
            new_row.auth_public.get("expires_at").is_none(),
            "expired expiry must be cleared when expires_in is omitted"
        );
        let secret = store
            .decrypt_credential_secret(&workspace_id, &new_row, &kms)
            .await?;
        ensure!(
            secret.get("expires_at").is_none(),
            "expired expiry must not survive in the secret"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn auth_updates_merge_static_and_environment_credentials() {
    with_temp_database("runtide_vaults_auth_merge", |url| async move {
        let store = support::db::connect_migrated(&url).await?;
        let workspace_id = seed_workspace(&store).await?;
        let kms = LocalKms::new("vaults-auth-merge-key");
        let vault_id = unique("vlt_auth_merge");
        store
            .create_vault(&vault_id, &workspace_id, "merge", &json!({}), "test")
            .await?;

        let static_id = unique("vcrd_static_merge");
        store
            .create_credential(
                &static_id,
                &workspace_id,
                &vault_id,
                None,
                &json!({}),
                "static_bearer",
                &json!({
                    "type": "static_bearer",
                    "mcp_server_url": "https://static.example.com/mcp"
                }),
                &json!({
                    "token": "first-token",
                    "mcp_server_url": "https://static.example.com/mcp"
                }),
                &kms,
                "test",
            )
            .await?;

        let not_object = store
            .update_credential(
                &workspace_id,
                &vault_id,
                &static_id,
                CredentialUpdate {
                    auth: Some(json!("not-an-object")),
                    ..Default::default()
                },
                &kms,
                "user",
            )
            .await;
        ensure!(
            matches!(not_object, Err(StoreError::Invalid(_))),
            "non-object auth update must be rejected: {not_object:?}"
        );
        let missing_type = store
            .update_credential(
                &workspace_id,
                &vault_id,
                &static_id,
                CredentialUpdate {
                    auth: Some(json!({})),
                    ..Default::default()
                },
                &kms,
                "user",
            )
            .await;
        ensure!(
            matches!(missing_type, Err(StoreError::Invalid(_))),
            "missing auth type must be rejected: {missing_type:?}"
        );
        let changed_type = store
            .update_credential(
                &workspace_id,
                &vault_id,
                &static_id,
                CredentialUpdate {
                    auth: Some(json!({"type": "mcp_oauth"})),
                    ..Default::default()
                },
                &kms,
                "user",
            )
            .await;
        ensure!(
            matches!(changed_type, Err(StoreError::Invalid(_))),
            "auth type change must be rejected: {changed_type:?}"
        );
        let changed_url = store
            .update_credential(
                &workspace_id,
                &vault_id,
                &static_id,
                CredentialUpdate {
                    auth: Some(json!({
                        "type": "static_bearer",
                        "mcp_server_url": "https://other.example.com/mcp"
                    })),
                    ..Default::default()
                },
                &kms,
                "user",
            )
            .await;
        ensure!(
            matches!(changed_url, Err(StoreError::Invalid(_))),
            "static mcp_server_url change must be rejected: {changed_url:?}"
        );
        let updated_static = store
            .update_credential(
                &workspace_id,
                &vault_id,
                &static_id,
                CredentialUpdate {
                    auth: Some(json!({
                        "type": "static_bearer",
                        "mcp_server_url": "https://static.example.com/mcp",
                        "token": "second-token"
                    })),
                    ..Default::default()
                },
                &kms,
                "user",
            )
            .await?;
        let secret = store
            .decrypt_credential_secret(&workspace_id, &updated_static, &kms)
            .await?;
        ensure!(
            secret["token"] == "second-token",
            "static token update not stored: {secret}"
        );
        let cleared_token = store
            .update_credential(
                &workspace_id,
                &vault_id,
                &static_id,
                CredentialUpdate {
                    auth: Some(json!({"type": "static_bearer", "token": null})),
                    ..Default::default()
                },
                &kms,
                "user",
            )
            .await?;
        let secret = store
            .decrypt_credential_secret(&workspace_id, &cleared_token, &kms)
            .await?;
        ensure!(
            secret["token"] == "second-token",
            "null token update must preserve the stored token: {secret}"
        );

        let env_id = unique("vcrd_env_merge");
        store
            .create_credential(
                &env_id,
                &workspace_id,
                &vault_id,
                None,
                &json!({}),
                "environment_variable",
                &json!({"type": "environment_variable", "secret_name": "API_KEY"}),
                &json!({"secret_name": "API_KEY", "secret_value": "first-secret"}),
                &kms,
                "test",
            )
            .await?;
        let renamed = store
            .update_credential(
                &workspace_id,
                &vault_id,
                &env_id,
                CredentialUpdate {
                    auth: Some(json!({
                        "type": "environment_variable",
                        "secret_name": "OTHER_KEY"
                    })),
                    ..Default::default()
                },
                &kms,
                "user",
            )
            .await;
        ensure!(
            matches!(renamed, Err(StoreError::Invalid(_))),
            "environment secret_name change must be rejected: {renamed:?}"
        );
        let updated_env = store
            .update_credential(
                &workspace_id,
                &vault_id,
                &env_id,
                CredentialUpdate {
                    auth: Some(json!({
                        "type": "environment_variable",
                        "secret_name": "API_KEY",
                        "secret_value": "second-secret",
                        "networking": {"allow": [{"host": "api.example.com"}]},
                        "injection_location": {"header": false, "body": true}
                    })),
                    ..Default::default()
                },
                &kms,
                "user",
            )
            .await?;
        ensure!(
            updated_env.auth_public["secret_name"] == "API_KEY",
            "environment secret_name projection: {}",
            updated_env.auth_public
        );
        ensure!(
            updated_env.auth_public["networking"]["allow"][0]["host"] == "api.example.com",
            "environment networking projection: {}",
            updated_env.auth_public
        );
        ensure!(
            updated_env.auth_public["injection_location"]["header"] == false
                && updated_env.auth_public["injection_location"]["body"] == true,
            "environment injection projection: {}",
            updated_env.auth_public
        );
        let secret = store
            .decrypt_credential_secret(&workspace_id, &updated_env, &kms)
            .await?;
        ensure!(
            secret["secret_value"] == "second-secret",
            "environment secret value not updated: {secret}"
        );
        ensure!(
            secret["networking"]["allow"][0]["host"] == "api.example.com",
            "environment networking not stored: {secret}"
        );
        ensure!(
            secret["injection_location"]["header"] == false
                && secret["injection_location"]["body"] == true,
            "environment injection not stored: {secret}"
        );
        let narrowed_env = store
            .update_credential(
                &workspace_id,
                &vault_id,
                &env_id,
                CredentialUpdate {
                    auth: Some(json!({
                        "type": "environment_variable",
                        "networking": null,
                        "injection_location": {"body": false}
                    })),
                    ..Default::default()
                },
                &kms,
                "user",
            )
            .await?;
        ensure!(
            narrowed_env.auth_public["injection_location"]["header"] == false
                && narrowed_env.auth_public["injection_location"]["body"] == false,
            "environment injection merge: {}",
            narrowed_env.auth_public
        );
        let secret = store
            .decrypt_credential_secret(&workspace_id, &narrowed_env, &kms)
            .await?;
        ensure!(
            secret["injection_location"]["body"] == false,
            "environment injection merge not stored: {secret}"
        );

        let custom_id = unique("vcrd_custom_merge");
        store
            .create_credential(
                &custom_id,
                &workspace_id,
                &vault_id,
                None,
                &json!({}),
                "custom",
                &json!({"type": "custom"}),
                &json!({}),
                &kms,
                "test",
            )
            .await?;
        let unsupported = store
            .update_credential(
                &workspace_id,
                &vault_id,
                &custom_id,
                CredentialUpdate {
                    auth: Some(json!({"type": "custom"})),
                    ..Default::default()
                },
                &kms,
                "user",
            )
            .await;
        ensure!(
            matches!(unsupported, Err(StoreError::Invalid(_))),
            "unknown auth type must be rejected: {unsupported:?}"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn oauth_auth_updates_validate_merge_and_toggle_expiry() {
    with_temp_database("runtide_vaults_auth_oauth_merge", |url| async move {
        let store = support::db::connect_migrated(&url).await?;
        let workspace_id = seed_workspace(&store).await?;
        let kms = LocalKms::new("vaults-auth-oauth-merge-key");
        let vault_id = unique("vlt_auth_oauth_merge");
        store
            .create_vault(&vault_id, &workspace_id, "oauth-merge", &json!({}), "test")
            .await?;
        let credential_id = unique("vcrd_auth_oauth_merge");
        let secret = json!({
            "access_token": "initial-access",
            "mcp_server_url": "https://mcp.example.com/mcp",
            "refresh": refresh_config("initial-refresh-token"),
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

        let changed_url = store
            .update_credential(
                &workspace_id,
                &vault_id,
                &credential_id,
                CredentialUpdate {
                    auth: Some(json!({
                        "type": "mcp_oauth",
                        "mcp_server_url": "https://other.example.com/mcp"
                    })),
                    ..Default::default()
                },
                &kms,
                "user",
            )
            .await;
        ensure!(
            matches!(changed_url, Err(StoreError::Invalid(_))),
            "oauth mcp_server_url change must be rejected: {changed_url:?}"
        );

        let updated = store
            .update_credential(
                &workspace_id,
                &vault_id,
                &credential_id,
                CredentialUpdate {
                    auth: Some(json!({
                        "type": "mcp_oauth",
                        "access_token": "manual-access",
                        "expires_at": "2031-01-01T00:00:00Z"
                    })),
                    ..Default::default()
                },
                &kms,
                "user",
            )
            .await?;
        ensure!(
            updated.auth_public["expires_at"] == "2031-01-01T00:00:00Z",
            "oauth expiry projection: {}",
            updated.auth_public
        );
        ensure!(
            !updated.auth_public.to_string().contains("manual-access"),
            "oauth public must not leak access token"
        );
        let secret = store
            .decrypt_credential_secret(&workspace_id, &updated, &kms)
            .await?;
        ensure!(
            secret["access_token"] == "manual-access"
                && secret["expires_at"] == "2031-01-01T00:00:00Z",
            "oauth auth update not stored: {secret}"
        );

        let cleared = store
            .update_credential(
                &workspace_id,
                &vault_id,
                &credential_id,
                CredentialUpdate {
                    auth: Some(json!({"type": "mcp_oauth", "expires_at": null})),
                    ..Default::default()
                },
                &kms,
                "user",
            )
            .await?;
        ensure!(
            cleared.auth_public.get("expires_at").is_none(),
            "cleared public expiry: {}",
            cleared.auth_public
        );
        let secret = store
            .decrypt_credential_secret(&workspace_id, &cleared, &kms)
            .await?;
        ensure!(
            secret.get("expires_at").is_none(),
            "cleared secret expiry: {secret}"
        );

        for (label, auth_update, expected) in [
            (
                "non-object refresh",
                json!({"type": "mcp_oauth", "refresh": "bad"}),
                "auth.refresh must be an object",
            ),
            (
                "non-object token_endpoint_auth",
                json!({"type": "mcp_oauth", "refresh": {"token_endpoint_auth": "bad"}}),
                "auth.refresh.token_endpoint_auth must be an object",
            ),
            (
                "unsupported token_endpoint_auth field",
                json!({"type": "mcp_oauth", "refresh": {"token_endpoint_auth": {"unsupported": "x"}}}),
                "auth.refresh.token_endpoint_auth.unsupported is not supported",
            ),
            (
                "unsupported refresh field",
                json!({"type": "mcp_oauth", "refresh": {"totally_unknown": true}}),
                "auth.refresh.totally_unknown is not supported",
            ),
            (
                "removed token_endpoint_auth",
                json!({"type": "mcp_oauth", "refresh": {"token_endpoint_auth": null}}),
                "auth.refresh.token_endpoint_auth is required",
            ),
        ] {
            let outcome = store
                .update_credential(
                    &workspace_id,
                    &vault_id,
                    &credential_id,
                    CredentialUpdate {
                        auth: Some(auth_update),
                        ..Default::default()
                    },
                    &kms,
                    "user",
                )
                .await;
            match outcome {
                Err(StoreError::Invalid(message)) => {
                    ensure!(
                        message.contains(expected),
                        "{label}: unexpected error {message}"
                    );
                }
                other => return Err(format!("{label}: expected invalid error, got {other:?}").into()),
            }
        }
        let unchanged = store
            .get_credential(&workspace_id, &vault_id, &credential_id)
            .await?;
        let secret = store
            .decrypt_credential_secret(&workspace_id, &unchanged, &kms)
            .await?;
        ensure!(
            secret["refresh"]["client_id"] == "client-1",
            "failed updates must not persist: {secret}"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn resolve_session_skips_incomplete_credentials_and_parses_secret_expiry() {
    with_temp_database("runtide_vaults_resolve_edges", |url| async move {
        let store = support::db::connect_migrated(&url).await?;
        let workspace_id = seed_workspace(&store).await?;
        let kms = LocalKms::new("vaults-resolve-edges-key");
        let vault_id = unique("vlt_resolve_edges");
        store
            .create_vault(&vault_id, &workspace_id, "resolve", &json!({}), "test")
            .await?;

        let no_vaults = store
            .resolve_session_mcp_credentials(&workspace_id, &[], &kms)
            .await?;
        ensure!(no_vaults.is_empty(), "empty vault filter returns nothing");
        let no_credentials = store
            .resolve_session_mcp_credentials(&workspace_id, std::slice::from_ref(&vault_id), &kms)
            .await?;
        ensure!(
            no_credentials.is_empty(),
            "empty vault returns no credentials"
        );

        let missing_url = unique("vcrd_missing_url");
        store
            .create_credential(
                &missing_url,
                &workspace_id,
                &vault_id,
                None,
                &json!({}),
                "static_bearer",
                &json!({"type": "static_bearer"}),
                &json!({"token": "unused"}),
                &kms,
                "test",
            )
            .await?;
        let empty_url = unique("vcrd_empty_url");
        store
            .create_credential(
                &empty_url,
                &workspace_id,
                &vault_id,
                None,
                &json!({}),
                "static_bearer",
                &json!({"type": "static_bearer", "mcp_server_url": ""}),
                &json!({"token": "unused"}),
                &kms,
                "test",
            )
            .await?;
        let empty_token = unique("vcrd_empty_token");
        store
            .create_credential(
                &empty_token,
                &workspace_id,
                &vault_id,
                None,
                &json!({}),
                "static_bearer",
                &json!({
                    "type": "static_bearer",
                    "mcp_server_url": "https://empty-token.example.com/mcp"
                }),
                &json!({"token": ""}),
                &kms,
                "test",
            )
            .await?;
        let non_string_token = unique("vcrd_non_string_token");
        store
            .create_credential(
                &non_string_token,
                &workspace_id,
                &vault_id,
                None,
                &json!({}),
                "static_bearer",
                &json!({
                    "type": "static_bearer",
                    "mcp_server_url": "https://non-string-token.example.com/mcp"
                }),
                &json!({"token": 123}),
                &kms,
                "test",
            )
            .await?;

        let secret_expiry = unique("vcrd_secret_expiry");
        store
            .create_credential(
                &secret_expiry,
                &workspace_id,
                &vault_id,
                None,
                &json!({}),
                "mcp_oauth",
                &json!({
                    "type": "mcp_oauth",
                    "mcp_server_url": "https://secret-expiry.example.com/mcp"
                }),
                &json!({
                    "access_token": "secret-expiry-token",
                    "expires_at": "2030-01-01T00:00:00Z"
                }),
                &kms,
                "test",
            )
            .await?;
        let non_string_public_expiry = unique("vcrd_non_string_expiry");
        store
            .create_credential(
                &non_string_public_expiry,
                &workspace_id,
                &vault_id,
                None,
                &json!({}),
                "mcp_oauth",
                &json!({
                    "type": "mcp_oauth",
                    "mcp_server_url": "https://non-string-expiry.example.com/mcp",
                    "expires_at": 123
                }),
                &json!({
                    "access_token": "non-string-expiry-token",
                    "expires_at": "2031-01-01T00:00:00Z"
                }),
                &kms,
                "test",
            )
            .await?;
        let invalid_expiry = unique("vcrd_invalid_expiry");
        store
            .create_credential(
                &invalid_expiry,
                &workspace_id,
                &vault_id,
                None,
                &json!({}),
                "mcp_oauth",
                &json!({
                    "type": "mcp_oauth",
                    "mcp_server_url": "https://invalid-expiry.example.com/mcp",
                    "expires_at": "not-a-timestamp"
                }),
                &json!({"access_token": "invalid-expiry-token"}),
                &kms,
                "test",
            )
            .await?;

        let resolved = store
            .resolve_session_mcp_credentials(&workspace_id, std::slice::from_ref(&vault_id), &kms)
            .await?;
        ensure!(
            resolved.len() == 3,
            "only complete credentials resolve: {resolved:?}"
        );
        let expected_secret_expiry = OffsetDateTime::parse(
            "2030-01-01T00:00:00Z",
            &time::format_description::well_known::Rfc3339,
        )?;
        let resolved_secret = resolved
            .iter()
            .find(|item| item.credential_id == secret_expiry)
            .ok_or("secret expiry credential resolved")?;
        ensure!(
            resolved_secret.bearer_token == "secret-expiry-token"
                && resolved_secret.expires_at == Some(expected_secret_expiry)
                && !resolved_secret.refreshable,
            "secret expiry metadata: {resolved_secret:?}"
        );
        let expected_public_expiry = OffsetDateTime::parse(
            "2031-01-01T00:00:00Z",
            &time::format_description::well_known::Rfc3339,
        )?;
        let resolved_non_string = resolved
            .iter()
            .find(|item| item.credential_id == non_string_public_expiry)
            .ok_or("non-string public expiry credential resolved")?;
        ensure!(
            resolved_non_string.expires_at == Some(expected_public_expiry),
            "secret fallback expiry metadata: {resolved_non_string:?}"
        );
        let resolved_invalid = resolved
            .iter()
            .find(|item| item.credential_id == invalid_expiry)
            .ok_or("invalid expiry credential resolved")?;
        ensure!(
            resolved_invalid.expires_at.is_none()
                && resolved_invalid.bearer_token == "invalid-expiry-token",
            "invalid expiry drops only expiry metadata: {resolved_invalid:?}"
        );
        Ok(())
    })
    .await
}
