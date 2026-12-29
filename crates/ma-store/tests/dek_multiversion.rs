// SPDX-License-Identifier: Apache-2.0

//! Integration tests for ADR 0033: multi-version workspace DEKs, two-phase
//! `FOR UPDATE SKIP LOCKED` rotation, OAuth refresh-lease safety, explicit
//! retirement guards, and bounded TTL DEK caching.
//!
//! Requires `MA_DATABASE_URL`.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use ma_store::kms::{CryptoError, Kms, LocalKms, field_aad, seal};
use ma_store::tunnels::generate_tunnel_token;
use ma_store::vaults::{CommitRotatedOutcome, CredentialUpdate, RotatedOAuthToken};
use ma_store::{Store, StoreError};
use serde_json::{Map, json};
use time::OffsetDateTime;

#[path = "../../../tests/support/mod.rs"]
mod support;

use support::db::{create_temp_database, database_url, drop_temp_database, unique};

#[derive(Debug)]
struct CountingKms {
    inner: LocalKms,
    kek_id: &'static str,
    kek_version: &'static str,
    wraps: Arc<AtomicUsize>,
    unwraps: Arc<AtomicUsize>,
}

impl CountingKms {
    fn new(secret: &str) -> Self {
        Self {
            inner: LocalKms::new(secret),
            kek_id: "counting-kek",
            kek_version: "v1",
            wraps: Arc::new(AtomicUsize::new(0)),
            unwraps: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn wraps(&self) -> usize {
        self.wraps.load(Ordering::SeqCst)
    }

    fn unwraps(&self) -> usize {
        self.unwraps.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Kms for CountingKms {
    fn provider_id(&self) -> &str {
        "counting-local"
    }

    fn kek_id(&self) -> &str {
        self.kek_id
    }

    fn kek_version(&self) -> &str {
        self.kek_version
    }

    fn cache_scope(&self) -> String {
        format!("counting:{}:{}", self.kek_id, self.inner.cache_scope())
    }

    async fn wrap_dek(&self, workspace_id: &str, dek: &[u8]) -> Result<Vec<u8>, CryptoError> {
        self.wraps.fetch_add(1, Ordering::SeqCst);
        self.inner.wrap_dek(workspace_id, dek).await
    }

    async fn unwrap_dek(&self, workspace_id: &str, wrapped: &[u8]) -> Result<Vec<u8>, CryptoError> {
        self.unwraps.fetch_add(1, Ordering::SeqCst);
        self.inner.unwrap_dek(workspace_id, wrapped).await
    }
}

async fn seed_workspace_and_vault(store: &Store, workspace_id: &str, vault_id: &str) {
    sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
        .bind(workspace_id)
        .execute(store.pool())
        .await
        .expect("insert workspace");
    store
        .with_workspace_context(workspace_id, async {
            store
                .create_vault(vault_id, workspace_id, "dek-test-vault", &json!({}), "test")
                .await
                .expect("create vault");
        })
        .await;
}

async fn backdate_dek_version_updated_at(store: &Store, workspace_id: &str, dek_version: i32) {
    sqlx::query(
        "UPDATE workspace_data_key_versions \
         SET updated_at = now() - interval '1 hour' \
         WHERE workspace_id = $1 AND dek_version = $2",
    )
    .bind(workspace_id)
    .bind(dek_version)
    .execute(store.pool())
    .await
    .expect("backdate dek version updated_at");
}

#[tokio::test]
async fn multiversion_dek_keeps_v1_writes_decryptable_and_enforces_safe_retirement() {
    let admin = Store::connect(&database_url())
        .await
        .expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_dek_multiversion").await;
    let outcome = support::db::guard::<(), String, _>(async {
        let store = support::db::connect_migrated(&fresh_url)
            .await
            .map_err(|e| e.to_string())?;
        let workspace_id = unique("ws_mvdek");
        let vault_id = unique("vlt_mvdek");
        seed_workspace_and_vault(&store, &workspace_id, &vault_id).await;
        let kms = LocalKms::new("multiversion-dek-secret");

        store
            .with_workspace_context(workspace_id.as_str(), async {
                let cred_v1 = unique("crd_v1");
                let created_v1 = store
                    .create_credential(
                        &cred_v1,
                        &workspace_id,
                        &vault_id,
                        Some("v1 cred"),
                        &json!({}),
                        "static_bearer",
                        &json!({"mcp_server_url": "https://mcp.example.com"}),
                        &json!({"token": "tok_v1"}),
                        &kms,
                        "test",
                    )
                    .await
                    .map_err(|e| format!("create v1 cred: {e}"))?;
                if created_v1.secret_dek_version != 1 {
                    return Err(format!(
                        "expected v1, got {}",
                        created_v1.secret_dek_version
                    ));
                }

                let v1_key = store
                    .get_dek_version(&workspace_id, 1, &kms)
                    .await
                    .map_err(|e| format!("load v1 dek: {e}"))?;

                let tunnel_id = unique("tnl_v1");
                let tunnel_token = generate_tunnel_token().map_err(|e| e.to_string())?;
                store
                    .create_tunnel(
                        &tunnel_id,
                        &workspace_id,
                        &format!("{}.tunnels.runtide.internal", unique("dom")),
                        Some("v1 tunnel"),
                        &unique("ttok"),
                        &tunnel_token,
                        &kms,
                        "test",
                    )
                    .await
                    .map_err(|e| format!("create tunnel: {e}"))?;

                // Phase 1: activate DEK v2 while v1 becomes decrypt_only.
                let rotated_meta = store
                    .begin_rotate_workspace_dek(&workspace_id, &kms)
                    .await
                    .map_err(|e| format!("begin rotate: {e}"))?;
                if rotated_meta.dek_version != 2 {
                    return Err(format!(
                        "expected active v2, got {}",
                        rotated_meta.dek_version
                    ));
                }

                let versions = store
                    .list_workspace_key_versions(&workspace_id)
                    .await
                    .map_err(|e| format!("list versions: {e}"))?;
                if versions.len() != 2
                    || versions[0].dek_version != 2
                    || versions[0].status != "active"
                    || versions[1].dek_version != 1
                    || versions[1].status != "decrypt_only"
                {
                    return Err(format!("unexpected key versions: {versions:?}"));
                }

                // Simulate a concurrent writer on another replica sealing a row
                // with its in-flight v1 DEK *after* v2 has already been activated.
                let cred_late_v1 = unique("crd_late_v1");
                let late_aad = field_aad(&workspace_id, &cred_late_v1, "auth");
                let (late_nonce, late_ct) = seal(&v1_key, &late_aad, br#"{"token":"tok_late_v1"}"#)
                    .map_err(|e| e.to_string())?;
                sqlx::query(
                    "INSERT INTO credentials \
                     (id, workspace_id, vault_id, display_name, metadata, auth_type, \
                      auth_public, secret_nonce, secret_ciphertext, secret_dek_version) \
                     VALUES ($1, $2, $3, 'late v1', '{}'::jsonb, 'static_bearer', \
                             '{\"mcp_server_url\":\"https://mcp.example.com\"}'::jsonb, \
                             $4, $5, 1)",
                )
                .bind(&cred_late_v1)
                .bind(&workspace_id)
                .bind(&vault_id)
                .bind(&late_nonce)
                .bind(&late_ct)
                .execute(store.pool())
                .await
                .map_err(|e| format!("insert late v1: {e}"))?;

                // New writes immediately seal under active v2.
                let cred_v2 = unique("crd_v2");
                let created_v2 = store
                    .create_credential(
                        &cred_v2,
                        &workspace_id,
                        &vault_id,
                        Some("v2 cred"),
                        &json!({}),
                        "static_bearer",
                        &json!({"mcp_server_url": "https://mcp.example.com"}),
                        &json!({"token": "tok_v2"}),
                        &kms,
                        "test",
                    )
                    .await
                    .map_err(|e| format!("create v2 cred: {e}"))?;
                if created_v2.secret_dek_version != 2 {
                    return Err(format!(
                        "expected v2, got {}",
                        created_v2.secret_dek_version
                    ));
                }

                // Clear cache and verify all v1 (including late v1) and v2 rows decrypt cleanly.
                store.invalidate_dek_cache(&workspace_id);
                let late_row = store
                    .get_credential(&workspace_id, &vault_id, &cred_late_v1)
                    .await
                    .map_err(|e| e.to_string())?;
                let late_secret = store
                    .decrypt_credential_secret(&workspace_id, &late_row, &kms)
                    .await
                    .map_err(|e| format!("decrypt late v1 failed: {e}"))?;
                if late_secret["token"] != json!("tok_late_v1") {
                    return Err(format!("unexpected late v1 secret: {late_secret}"));
                }
                let revealed_tunnel = store
                    .reveal_tunnel_token(&workspace_id, &tunnel_id, &kms, "test")
                    .await
                    .map_err(|e| format!("reveal v1 tunnel failed: {e}"))?;
                if revealed_tunnel.token != tunnel_token {
                    return Err("tunnel token mismatch before batch re-encryption".to_owned());
                }

                // Retirement MUST be rejected while v1 rows remain, and for active v2.
                match store.retire_workspace_dek_version(&workspace_id, 1).await {
                    Err(StoreError::Conflict(_)) => {}
                    other => {
                        return Err(format!(
                            "expected Conflict retiring referenced v1, got {other:?}"
                        ));
                    }
                }
                match store.retire_workspace_dek_version(&workspace_id, 2).await {
                    Err(StoreError::Conflict(_)) => {}
                    other => {
                        return Err(format!(
                            "expected Conflict retiring active v2, got {other:?}"
                        ));
                    }
                }

                // Phase 2: bounded batch re-encryption with batch_size=1.
                let batch1 = store
                    .reencrypt_workspace_dek_batch(&workspace_id, 2, 1, &kms)
                    .await
                    .map_err(|e| format!("batch 1: {e}"))?;
                if batch1.credentials_reencrypted != 1
                    || batch1.tunnels_reencrypted != 1
                    || batch1.remaining_rows != 1
                {
                    return Err(format!("unexpected batch 1 report: {batch1:?}"));
                }
                let batch2 = store
                    .reencrypt_workspace_dek_batch(&workspace_id, 2, 1, &kms)
                    .await
                    .map_err(|e| format!("batch 2: {e}"))?;
                if batch2.credentials_reencrypted != 1 || batch2.remaining_rows != 0 {
                    return Err(format!("unexpected batch 2 report: {batch2:?}"));
                }

                // Phase 3: retirement is rejected during the cross-replica cache
                // drain window, then succeeds once the demotion has drained.
                match store.retire_workspace_dek_version(&workspace_id, 1).await {
                    Err(StoreError::Conflict(message)) if message.contains("drain") => {}
                    other => {
                        return Err(format!(
                            "expected drain Conflict retiring v1, got {other:?}"
                        ));
                    }
                }
                backdate_dek_version_updated_at(&store, &workspace_id, 1).await;
                let retired = store
                    .retire_workspace_dek_version(&workspace_id, 1)
                    .await
                    .map_err(|e| format!("retire v1: {e}"))?;
                if retired.status != "retired" || retired.retired_at.is_none() {
                    return Err(format!("unexpected retired metadata: {retired:?}"));
                }
                // Idempotent second call.
                let retired_again = store
                    .retire_workspace_dek_version(&workspace_id, 1)
                    .await
                    .map_err(|e| format!("retire v1 again: {e}"))?;
                if retired_again.status != "retired" {
                    return Err(format!("expected retired idempotently: {retired_again:?}"));
                }
                // Retired key fails closed on get_dek_version.
                if store.get_dek_version(&workspace_id, 1, &kms).await.is_ok() {
                    return Err("retired DEK version must not unwrap".to_owned());
                }

                // All secrets remain readable under v2.
                store.invalidate_dek_cache(&workspace_id);
                for (cid, expected) in [
                    (&cred_v1, "tok_v1"),
                    (&cred_late_v1, "tok_late_v1"),
                    (&cred_v2, "tok_v2"),
                ] {
                    let row = store
                        .get_credential(&workspace_id, &vault_id, cid)
                        .await
                        .map_err(|e| e.to_string())?;
                    if row.secret_dek_version != 2 {
                        return Err(format!(
                            "expected {cid} on v2, got {}",
                            row.secret_dek_version
                        ));
                    }
                    let sec = store
                        .decrypt_credential_secret(&workspace_id, &row, &kms)
                        .await
                        .map_err(|e| format!("decrypt {cid} under v2: {e}"))?;
                    if sec["token"] != json!(expected) {
                        return Err(format!("wrong token for {cid}: {sec}"));
                    }
                }
                let revealed_after = store
                    .reveal_tunnel_token(&workspace_id, &tunnel_id, &kms, "test")
                    .await
                    .map_err(|e| format!("reveal tunnel after retirement: {e}"))?;
                if revealed_after.token != tunnel_token {
                    return Err("tunnel token mismatch after retirement".to_owned());
                }

                Ok(())
            })
            .await
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("dek multiversion behavior");
}

#[tokio::test]
async fn batch_reencryption_skips_live_oauth_refresh_lease_and_prevents_lost_updates() {
    let admin = Store::connect(&database_url())
        .await
        .expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_dek_oauth_race").await;
    let outcome = support::db::guard::<(), String, _>(async {
        let store = support::db::connect_migrated(&fresh_url)
            .await
            .map_err(|e| e.to_string())?;
        let workspace_id = unique("ws_oauth_dek");
        let vault_id = unique("vlt_oauth_dek");
        seed_workspace_and_vault(&store, &workspace_id, &vault_id).await;
        let kms = LocalKms::new("oauth-race-dek-secret");

        store
            .with_workspace_context(workspace_id.as_str(), async {
                let cred_id = unique("crd_oauth");
                let created = store
                    .create_credential(
                        &cred_id,
                        &workspace_id,
                        &vault_id,
                        Some("oauth cred"),
                        &json!({}),
                        "mcp_oauth",
                        &json!({
                            "mcp_server_url": "https://mcp.example.com",
                            "token_endpoint_auth_method": "client_secret_basic"
                        }),
                        &json!({
                            "access_token": "old_access_token",
                            "refresh": {
                                "refresh_token": "old_refresh_token",
                                "token_endpoint": "https://auth.example.com/token",
                                "client_id": "client_1"
                            }
                        }),
                        &kms,
                        "test",
                    )
                    .await
                    .map_err(|e| format!("create oauth cred: {e}"))?;

                // Claim a live OAuth refresh lease before DEK rotation starts.
                let claimed = store
                    .claim_credential_refresh_lease(
                        &workspace_id,
                        &vault_id,
                        &cred_id,
                        &created.secret_nonce,
                        &created.secret_ciphertext,
                        "refresher-1",
                        Duration::from_secs(60),
                    )
                    .await
                    .map_err(|e| format!("claim lease: {e}"))?
                    .ok_or_else(|| "expected lease claim".to_owned())?;

                // Run full rotate_workspace_dek while the OAuth refresh is in flight.
                let rotated = store
                    .rotate_workspace_dek(&workspace_id, &kms)
                    .await
                    .map_err(|e| format!("rotate during oauth lease: {e}"))?;
                if rotated.dek_version != 2 {
                    return Err(format!("expected v2, got {}", rotated.dek_version));
                }

                // The leased credential must still be on v1 with intact ciphertext so
                // the in-flight OAuth refresh commits cleanly without CAS conflict or lost update.
                let mid = store
                    .get_credential(&workspace_id, &vault_id, &cred_id)
                    .await
                    .map_err(|e| e.to_string())?;
                if mid.secret_dek_version != 1
                    || mid.secret_nonce != claimed.secret_nonce
                    || mid.secret_ciphertext != claimed.secret_ciphertext
                {
                    return Err(
                        "leased credential was unexpectedly modified by DEK rotation".to_owned(),
                    );
                }

                // Commit the rotated OAuth token; it decrypts under v1 and re-seals under active v2.
                let commit = store
                    .commit_rotated_oauth_token(
                        &workspace_id,
                        &vault_id,
                        &cred_id,
                        &claimed.secret_nonce,
                        &claimed.secret_ciphertext,
                        "refresher-1",
                        &RotatedOAuthToken {
                            access_token: "fresh_access_token".to_owned(),
                            refresh_token: Some("fresh_refresh_token".to_owned()),
                            expires_at: Some(OffsetDateTime::now_utc() + time::Duration::hours(1)),
                        },
                        &kms,
                        "oauth-refresher",
                    )
                    .await
                    .map_err(|e| format!("commit oauth token: {e}"))?;
                let committed = match commit {
                    CommitRotatedOutcome::Committed(row) => row,
                    other => return Err(format!("expected Committed, got {other:?}")),
                };
                if committed.secret_dek_version != 2 {
                    return Err(format!(
                        "expected committed oauth cred on v2, got {}",
                        committed.secret_dek_version
                    ));
                }

                // Decrypt and verify the refreshed token was preserved.
                let secret = store
                    .decrypt_credential_secret(&workspace_id, &committed, &kms)
                    .await
                    .map_err(|e| format!("decrypt committed oauth: {e}"))?;
                if secret["access_token"] != json!("fresh_access_token")
                    || secret["refresh"]["refresh_token"] != json!("fresh_refresh_token")
                {
                    return Err(format!("lost refreshed oauth tokens: {secret}"));
                }

                // Now zero rows reference v1; after the cache drain window the
                // retirement succeeds.
                backdate_dek_version_updated_at(&store, &workspace_id, 1).await;
                let retired = store
                    .retire_workspace_dek_version(&workspace_id, 1)
                    .await
                    .map_err(|e| format!("retire v1 after oauth commit: {e}"))?;
                if retired.status != "retired" {
                    return Err(format!("expected retired, got {}", retired.status));
                }

                Ok(())
            })
            .await
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("dek multiversion behavior");
}

#[tokio::test]
async fn dek_cache_eliminates_repeated_kms_unwraps_and_metadata_update_skips_kms() {
    let admin = Store::connect(&database_url())
        .await
        .expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_dek_cache").await;
    let outcome = support::db::guard::<(), String, _>(async {
        let store = support::db::connect_migrated(&fresh_url)
            .await
            .map_err(|e| e.to_string())?;
        let workspace_id = unique("ws_dek_cache");
        let vault_id = unique("vlt_dek_cache");
        seed_workspace_and_vault(&store, &workspace_id, &vault_id).await;
        let kms = CountingKms::new("dek-cache-counting-secret");

        store
            .with_workspace_context(workspace_id.as_str(), async {
                let cred_id = unique("crd_cache");
                let created = store
                    .create_credential(
                        &cred_id,
                        &workspace_id,
                        &vault_id,
                        Some("cached cred"),
                        &json!({}),
                        "static_bearer",
                        &json!({"mcp_server_url": "https://mcp.example.com"}),
                        &json!({"token": "tok_cached"}),
                        &kms,
                        "test",
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                if kms.wraps() != 1 || kms.unwraps() != 0 {
                    return Err(format!(
                        "expected 1 wrap and 0 unwraps on initial create, got wraps={} unwraps={}",
                        kms.wraps(),
                        kms.unwraps()
                    ));
                }

                // Invalidate cache so the first decrypt must unwrap once; subsequent 5 decrypts hit cache.
                store.invalidate_dek_cache(&workspace_id);
                for _ in 0..6 {
                    let secret = store
                        .decrypt_credential_secret(&workspace_id, &created, &kms)
                        .await
                        .map_err(|e| e.to_string())?;
                    if secret["token"] != json!("tok_cached") {
                        return Err(format!("unexpected secret: {secret}"));
                    }
                }
                if kms.unwraps() != 1 {
                    return Err(format!(
                        "expected exactly 1 KMS unwrap across 6 decrypts, got {}",
                        kms.unwraps()
                    ));
                }

                // Metadata-only update must not call KMS at all even with an empty cache.
                store.invalidate_dek_cache(&workspace_id);
                let wraps_before = kms.wraps();
                let unwraps_before = kms.unwraps();
                let mut meta = Map::new();
                meta.insert("env".to_owned(), json!("prod"));
                let updated = store
                    .update_credential(
                        &workspace_id,
                        &vault_id,
                        &cred_id,
                        CredentialUpdate {
                            display_name: Some("renamed".to_owned()),
                            metadata: Some(meta),
                            auth: None,
                        },
                        &kms,
                        "test",
                    )
                    .await
                    .map_err(|e| format!("metadata-only update: {e}"))?;
                if updated.display_name.as_deref() != Some("renamed") {
                    return Err(format!("expected renamed, got {:?}", updated.display_name));
                }
                if kms.wraps() != wraps_before || kms.unwraps() != unwraps_before {
                    return Err(format!(
                        "metadata-only update unexpectedly touched KMS: wraps {}->{}, unwraps {}->{}",
                        wraps_before,
                        kms.wraps(),
                        unwraps_before,
                        kms.unwraps()
                    ));
                }

                // Rewrap updates both workspace_data_keys and workspace_data_key_versions cleanly.
                let rewrapped = store
                    .rewrap_workspace_dek(&workspace_id, &kms)
                    .await
                    .map_err(|e| format!("rewrap: {e}"))?;
                if rewrapped.dek_version != 1 || rewrapped.kek_id != "counting-kek" {
                    return Err(format!("unexpected rewrapped metadata: {rewrapped:?}"));
                }

                Ok(())
            })
            .await
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("dek multiversion behavior");
}

#[tokio::test]
async fn stale_replica_active_cache_cannot_seal_under_retired_dek_version() {
    let admin = Store::connect(&database_url())
        .await
        .expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_dek_retire_race").await;
    let outcome = support::db::guard::<(), String, _>(async {
        let store_a = support::db::connect_migrated(&fresh_url)
            .await
            .map_err(|e| e.to_string())?;
        let store_b = support::db::connect_migrated(&fresh_url)
            .await
            .map_err(|e| e.to_string())?;
        let workspace_id = unique("ws_race_dek");
        let vault_id = unique("vlt_race_dek");
        seed_workspace_and_vault(&store_a, &workspace_id, &vault_id).await;
        let kms = LocalKms::new("retire-race-dek-secret");

        store_a
            .with_workspace_context(workspace_id.as_str(), async {
                let cred_v1 = unique("crd_race_v1");
                let created_v1 = store_a
                    .create_credential(
                        &cred_v1,
                        &workspace_id,
                        &vault_id,
                        Some("race v1"),
                        &json!({}),
                        "static_bearer",
                        &json!({"mcp_server_url": "https://mcp.example.com"}),
                        &json!({"token": "tok_v1"}),
                        &kms,
                        "test",
                    )
                    .await
                    .map_err(|e| format!("create v1 cred: {e}"))?;
                if created_v1.secret_dek_version != 1 {
                    return Err(format!(
                        "expected v1, got {}",
                        created_v1.secret_dek_version
                    ));
                }

                // Replica B warms its active cache with v1 and never sees
                // replica A's rotation/retirement invalidations.
                let warm = store_b
                    .get_or_create_active_dek(&workspace_id, &kms)
                    .await
                    .map_err(|e| format!("warm replica B cache: {e}"))?;
                if warm.version != 1 {
                    return Err(format!("expected cached v1, got {}", warm.version));
                }

                let rotated = store_a
                    .rotate_workspace_dek(&workspace_id, &kms)
                    .await
                    .map_err(|e| format!("rotate on replica A: {e}"))?;
                if rotated.dek_version != 2 {
                    return Err(format!("expected active v2, got {}", rotated.dek_version));
                }

                backdate_dek_version_updated_at(&store_a, &workspace_id, 1).await;
                let retired = store_a
                    .retire_workspace_dek_version(&workspace_id, 1)
                    .await
                    .map_err(|e| format!("retire v1 on replica A: {e}"))?;
                if retired.status != "retired" {
                    return Err(format!("expected v1 retired, got {}", retired.status));
                }

                // Replica B's cache still holds v1. The write must fence the
                // retired version, refresh to active v2, and never commit v1.
                let cred_after = unique("crd_race_after");
                let created_after = store_b
                    .create_credential(
                        &cred_after,
                        &workspace_id,
                        &vault_id,
                        Some("race after retire"),
                        &json!({}),
                        "static_bearer",
                        &json!({"mcp_server_url": "https://mcp.example.com"}),
                        &json!({"token": "tok_after"}),
                        &kms,
                        "test",
                    )
                    .await
                    .map_err(|e| format!("write after retire on replica B: {e}"))?;
                if created_after.secret_dek_version != 2 {
                    return Err(format!(
                        "stale replica sealed under DEK version {}",
                        created_after.secret_dek_version
                    ));
                }
                let stale_refs: i64 = sqlx::query_scalar(
                    "SELECT count(*)::bigint FROM credentials \
                     WHERE workspace_id = $1 AND secret_dek_version = 1",
                )
                .bind(&workspace_id)
                .fetch_one(store_b.pool())
                .await
                .map_err(|e| format!("count stale refs: {e}"))?;
                if stale_refs != 0 {
                    return Err(format!("found {stale_refs} rows referencing retired v1"));
                }
                store_b.invalidate_dek_cache(&workspace_id);
                let secret = store_b
                    .decrypt_credential_secret(&workspace_id, &created_after, &kms)
                    .await
                    .map_err(|e| format!("decrypt post-retire write: {e}"))?;
                if secret["token"] != json!("tok_after") {
                    return Err(format!("unexpected post-retire secret: {secret}"));
                }

                Ok(())
            })
            .await
    })
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("dek multiversion behavior");
}
