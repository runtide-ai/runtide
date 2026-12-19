// SPDX-License-Identifier: Apache-2.0

//! Tenancy foundation migration, versioned DEK metadata, and rotation checks
//! against Postgres. `MA_DATABASE_URL` is required; CI sets it.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

use std::path::{Path, PathBuf};

use ma_store::Store;
use ma_store::kms::{CryptoError, Kms, LocalKms, field_aad, open};
use ma_store::sessions::{AgentSelection, NewSession, SessionResourceInput};
use serde_json::{Value, json};

#[path = "../../../tests/support/mod.rs"]
mod support;

use support::db::{create_temp_database, database_url, drop_temp_database, unique};

fn migrations_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../migrations")
}

#[tokio::test]
async fn fresh_database_applies_tenancy_foundation_schema_and_defaults() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_p6_fresh").await;
    let outcome: Result<(), String> = async {
        let store = support::db::connect_migrated(&fresh_url)
            .await
            .map_err(|error| error.to_string())?;
        if !store
            .schema_up_to_date()
            .await
            .map_err(|error| error.to_string())?
        {
            return Err("fresh schema not up to date".to_owned());
        }

        let default_org: String =
            sqlx::query_scalar("SELECT name FROM organizations WHERE id = 'org_default'")
                .fetch_one(store.pool())
                .await
                .map_err(|error| error.to_string())?;
        if default_org != "Default Organization" {
            return Err(format!("unexpected default organization {default_org:?}"));
        }

        let workspace_id = unique("ws_p6");
        sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
            .bind(&workspace_id)
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        let workspace_defaults: (String, String, String, String, Value) = sqlx::query_as(
            "SELECT organization_id, home_region, storage_region, storage_mode, \
                    retention_overrides \
             FROM workspaces WHERE id = $1",
        )
        .bind(&workspace_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if workspace_defaults
            != (
                "org_default".to_owned(),
                "local".to_owned(),
                "local".to_owned(),
                "shared".to_owned(),
                json!({}),
            )
        {
            return Err(format!(
                "unexpected workspace defaults: {workspace_defaults:?}"
            ));
        }

        for column in [
            "encryption_version",
            "kek_id",
            "kek_version",
            "dek_version",
            "status",
            "updated_at",
        ] {
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS ( \
                     SELECT 1 FROM information_schema.columns \
                     WHERE table_schema = current_schema() \
                       AND table_name = 'workspace_data_keys' AND column_name = $1)",
            )
            .bind(column)
            .fetch_one(store.pool())
            .await
            .map_err(|error| error.to_string())?;
            if !exists {
                return Err(format!("workspace_data_keys missing {column}"));
            }
        }
        for (table, column) in [
            ("credentials", "secret_encryption_version"),
            ("session_resources", "token_encryption_version"),
            ("session_events", "schema_version"),
            ("session_events", "provider_event_id"),
        ] {
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS ( \
                     SELECT 1 FROM information_schema.columns \
                     WHERE table_schema = current_schema() \
                       AND table_name = $1 AND column_name = $2)",
            )
            .bind(table)
            .bind(column)
            .fetch_one(store.pool())
            .await
            .map_err(|error| error.to_string())?;
            if !exists {
                return Err(format!("{table} missing {column}"));
            }
        }

        let outbox_id: i64 = sqlx::query_scalar(
            "INSERT INTO event_outbox \
             (workspace_id, session_id, event_id, event_seq, event_type) \
             VALUES ($1, 'sesn_test', 'sevt_test', 1, 'session.created') \
             RETURNING id",
        )
        .bind(&workspace_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if outbox_id <= 0 {
            return Err("event outbox id must be positive".to_owned());
        }
        let outbox_defaults: (i32, bool) =
            sqlx::query_as("SELECT attempts, processed_at IS NULL FROM event_outbox WHERE id = $1")
                .bind(outbox_id)
                .fetch_one(store.pool())
                .await
                .map_err(|error| error.to_string())?;
        if outbox_defaults != (0, true) {
            return Err(format!(
                "unexpected event outbox defaults: {outbox_defaults:?}"
            ));
        }

        let tombstone: (String, i32) = sqlx::query_as(
            "INSERT INTO deletion_tombstones (workspace_id, resource_type, resource_id) \
             VALUES ($1, 'session', 'sesn_deleted') \
             RETURNING status, attempts",
        )
        .bind(&workspace_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if tombstone != ("pending".to_owned(), 0) {
            return Err(format!("unexpected tombstone defaults: {tombstone:?}"));
        }
        let duplicate = sqlx::query(
            "INSERT INTO deletion_tombstones (workspace_id, resource_type, resource_id) \
             VALUES ($1, 'session', 'sesn_deleted')",
        )
        .bind(&workspace_id)
        .execute(store.pool())
        .await;
        match duplicate {
            Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some("23505") => {}
            other => {
                return Err(format!(
                    "duplicate tombstone must violate unique constraint, got {other:?}"
                ));
            }
        }
        Ok(())
    }
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("fresh tenancy foundation migration");
}

#[tokio::test]
async fn migration_0013_backfills_existing_workspaces_keys_and_api_keys() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_p6_upgrade").await;
    let outcome: Result<(), String> = async {
        let store = Store::connect(&fresh_url)
            .await
            .map_err(|error| error.to_string())?;
        let dir = migrations_dir();
        let mut paths: Vec<(i64, PathBuf)> = std::fs::read_dir(&dir)
            .map_err(|error| error.to_string())?
            .filter_map(|entry| entry.ok())
            .filter_map(|entry| {
                let path = entry.path();
                let name = path.file_name()?.to_str()?.to_owned();
                if !name.ends_with(".sql") {
                    return None;
                }
                let version: i64 = name.split('_').next()?.parse().ok()?;
                Some((version, path))
            })
            .collect();
        paths.sort_by_key(|(version, _)| *version);
        for (version, path) in &paths {
            if *version > 12 {
                continue;
            }
            let sql = std::fs::read_to_string(path).map_err(|error| error.to_string())?;
            sqlx::raw_sql(&sql)
                .execute(store.pool())
                .await
                .map_err(|error| format!("migration {}: {error}", path.display()))?;
        }

        let workspace_id = unique("ws_legacy");
        let key_id = unique("key_legacy");
        sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
            .bind(&workspace_id)
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        sqlx::query(
            "INSERT INTO api_keys (id, workspace_id, key_prefix, key_hash, scopes) \
             VALUES ($1, $2, 'ma_key_legac', $3, ARRAY['workspace:read'])",
        )
        .bind(&key_id)
        .bind(&workspace_id)
        .bind(b"legacy-key-hash".to_vec())
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        sqlx::query("INSERT INTO workspace_data_keys (workspace_id, wrapped_dek) VALUES ($1, $2)")
            .bind(&workspace_id)
            .bind(b"legacy-wrapped-dek".to_vec())
            .execute(store.pool())
            .await
            .map_err(|error| error.to_string())?;
        let vault_id = unique("vlt_legacy");
        let credential_id = unique("crd_legacy");
        sqlx::query(
            "INSERT INTO vaults (id, workspace_id, display_name) VALUES ($1, $2, 'legacy')",
        )
        .bind(&vault_id)
        .bind(&workspace_id)
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        sqlx::query(
            "INSERT INTO credentials \
             (id, workspace_id, vault_id, auth_type, auth_public, secret_nonce, secret_ciphertext) \
             VALUES ($1, $2, $3, 'static_bearer', '{}'::jsonb, $4, $5)",
        )
        .bind(&credential_id)
        .bind(&workspace_id)
        .bind(&vault_id)
        .bind(vec![1u8; 12])
        .bind(vec![2u8; 16])
        .execute(store.pool())
        .await
        .map_err(|error| error.to_string())?;

        let migration = std::fs::read_to_string(dir.join("0013_tenancy_foundation.sql"))
            .map_err(|error| error.to_string())?;
        sqlx::raw_sql(&migration)
            .execute(store.pool())
            .await
            .map_err(|error| format!("apply 0013: {error}"))?;

        let workspace: (String, String, String, String, Value) = sqlx::query_as(
            "SELECT organization_id, home_region, storage_region, storage_mode, \
                    retention_overrides \
             FROM workspaces WHERE id = $1",
        )
        .bind(&workspace_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if workspace
            != (
                "org_default".to_owned(),
                "local".to_owned(),
                "local".to_owned(),
                "shared".to_owned(),
                json!({}),
            )
        {
            return Err(format!(
                "unexpected backfilled workspace defaults: {workspace:?}"
            ));
        }

        let principal_id: String = sqlx::query_scalar(
            "SELECT id FROM principals WHERE workspace_id = $1 AND kind = 'service_account'",
        )
        .bind(&workspace_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        let expected_principal: String =
            sqlx::query_scalar("SELECT 'prin_' || md5('workspace:' || $1)")
                .bind(&workspace_id)
                .fetch_one(store.pool())
                .await
                .map_err(|error| error.to_string())?;
        if principal_id != expected_principal {
            return Err(format!(
                "principal id {principal_id:?} != {expected_principal:?}"
            ));
        }
        let api_key_principal: Option<String> =
            sqlx::query_scalar("SELECT principal_id FROM api_keys WHERE id = $1")
                .bind(&key_id)
                .fetch_one(store.pool())
                .await
                .map_err(|error| error.to_string())?;
        if api_key_principal.as_deref() != Some(principal_id.as_str()) {
            return Err(format!(
                "api key principal was not backfilled: {api_key_principal:?}"
            ));
        }
        let owner_role: bool = sqlx::query_scalar(
            "SELECT EXISTS ( \
                 SELECT 1 FROM principal_roles \
                 WHERE principal_id = $1 AND workspace_id = $2 AND role = 'owner')",
        )
        .bind(&principal_id)
        .bind(&workspace_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if !owner_role {
            return Err("workspace service principal missing owner role".to_owned());
        }

        let key_metadata: (i16, String, String, i32, String) = sqlx::query_as(
            "SELECT encryption_version, kek_id, kek_version, dek_version, status \
             FROM workspace_data_keys WHERE workspace_id = $1",
        )
        .bind(&workspace_id)
        .fetch_one(store.pool())
        .await
        .map_err(|error| error.to_string())?;
        if key_metadata
            != (
                1,
                "local".to_owned(),
                "v1".to_owned(),
                1,
                "active".to_owned(),
            )
        {
            return Err(format!(
                "unexpected workspace key defaults: {key_metadata:?}"
            ));
        }
        let credential_version: i16 =
            sqlx::query_scalar("SELECT secret_encryption_version FROM credentials WHERE id = $1")
                .bind(&credential_id)
                .fetch_one(store.pool())
                .await
                .map_err(|error| error.to_string())?;
        if credential_version != 1 {
            return Err(format!(
                "unexpected credential encryption version {credential_version}"
            ));
        }
        Ok(())
    }
    .await;
    drop_temp_database(&admin, &db_name).await;
    outcome.expect("0013 upgrade backfill");
}

#[derive(Debug)]
struct MetadataKms {
    inner: LocalKms,
    kek_id: &'static str,
    kek_version: &'static str,
}

#[async_trait::async_trait]
impl Kms for MetadataKms {
    fn provider_id(&self) -> &str {
        "test"
    }

    fn kek_id(&self) -> &str {
        self.kek_id
    }

    fn kek_version(&self) -> &str {
        self.kek_version
    }

    async fn wrap_dek(&self, workspace_id: &str, dek: &[u8]) -> Result<Vec<u8>, CryptoError> {
        self.inner.wrap_dek(workspace_id, dek).await
    }

    async fn unwrap_dek(&self, workspace_id: &str, wrapped: &[u8]) -> Result<Vec<u8>, CryptoError> {
        self.inner.unwrap_dek(workspace_id, wrapped).await
    }
}

async fn seed_workspace_runtime(store: &Store, workspace_id: &str, agent_id: &str, env_id: &str) {
    sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
        .bind(workspace_id)
        .execute(store.pool())
        .await
        .expect("insert workspace");
    sqlx::query(
        "INSERT INTO agents (id, workspace_id, name, latest_version) VALUES ($1, $2, $3, 1)",
    )
    .bind(agent_id)
    .bind(workspace_id)
    .bind(agent_id)
    .execute(store.pool())
    .await
    .expect("insert agent");
    sqlx::query(
        "INSERT INTO agent_versions (agent_id, version, workspace_id, config) \
         VALUES ($1, 1, $2, $3)",
    )
    .bind(agent_id)
    .bind(workspace_id)
    .bind(json!({
        "name": "agent",
        "tools": [{"type": "agent_toolset_20260401"}],
        "mcp_servers": []
    }))
    .execute(store.pool())
    .await
    .expect("insert agent version");
    sqlx::query(
        "INSERT INTO environments (id, workspace_id, name, config) VALUES ($1, $2, $3, $4)",
    )
    .bind(env_id)
    .bind(workspace_id)
    .bind(env_id)
    .bind(json!({"type": "self_hosted"}))
    .execute(store.pool())
    .await
    .expect("insert environment");
}

#[tokio::test]
async fn rewrap_and_rotate_workspace_dek_preserve_and_reencrypt_fields() {
    let base_url = database_url();
    let admin = Store::connect(&base_url).await.expect("admin connect");
    let (db_name, fresh_url) = create_temp_database(&admin, "runtide_p6_keys").await;
    let store = support::db::connect_migrated(&fresh_url)
        .await
        .expect("connect fresh");
    let workspace_id = unique("ws_p6_keys");
    let agent_id = unique("agt_p6");
    let env_id = unique("env_p6");
    seed_workspace_runtime(&store, &workspace_id, &agent_id, &env_id).await;

    let kms = LocalKms::new("p6-foundation-test-secret");
    let dek = store
        .get_or_create_dek(&workspace_id, &kms)
        .await
        .expect("create dek");
    let metadata = store
        .workspace_key_metadata(&workspace_id)
        .await
        .expect("metadata")
        .expect("row");
    assert_eq!(metadata.encryption_version, 1);
    assert_eq!(metadata.kek_id, "local");
    assert_eq!(metadata.kek_version, "v1");
    assert_eq!(metadata.dek_version, 1);
    assert_eq!(metadata.status, "active");

    let vault_id = unique("vlt_p6");
    store
        .create_vault(&vault_id, &workspace_id, "p6", &json!({}), "test")
        .await
        .expect("create vault");
    let credential_id = unique("crd_p6");
    store
        .create_credential(
            &credential_id,
            &workspace_id,
            &vault_id,
            Some("p6 credential"),
            &json!({}),
            "static_bearer",
            &json!({"mcp_server_url": "https://mcp.example.com"}),
            &json!({"token": "ghp_p6_secret"}),
            &kms,
            "test",
        )
        .await
        .expect("create credential");
    let credential_before: (Vec<u8>, Vec<u8>) = sqlx::query_as(
        "SELECT secret_nonce, secret_ciphertext FROM credentials \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&workspace_id)
    .bind(&credential_id)
    .fetch_one(store.pool())
    .await
    .expect("credential ciphertext");

    let session = store
        .create_session(
            &NewSession {
                id: unique("sesn_p6"),
                primary_thread_id: unique("thrd_p6"),
                workspace_id: workspace_id.clone(),
                agent: AgentSelection {
                    id: agent_id,
                    version: None,
                    overrides: None,
                },
                environment_id: env_id,
                deployment_id: None,
                title: None,
                metadata: json!({}),
                vault_ids: Vec::new(),
                resources: vec![SessionResourceInput {
                    kind: "github_repository".to_owned(),
                    url: Some("https://github.com/acme/p6.git".to_owned()),
                    authorization_token: Some("ghp_p6_token".to_owned()),
                    ..SessionResourceInput::default()
                }],
                initial_events: Vec::new(),
            },
            &kms,
            "test",
        )
        .await
        .expect("create session");
    let resources = store
        .list_all_session_resources(&workspace_id, &session.id)
        .await
        .expect("list resources");
    let github = resources
        .iter()
        .find(|resource| resource.kind == "github_repository")
        .expect("github resource");
    let token_before = github.token_ciphertext.clone().expect("token ciphertext");

    let versioned = MetadataKms {
        inner: LocalKms::new("p6-foundation-test-secret"),
        kek_id: "kek-p6-v2",
        kek_version: "v2",
    };
    let rewrapped = store
        .rewrap_workspace_dek(&workspace_id, &versioned)
        .await
        .expect("rewrap");
    assert_eq!(rewrapped.kek_id, "kek-p6-v2");
    assert_eq!(rewrapped.kek_version, "v2");
    assert_eq!(rewrapped.dek_version, 1);
    assert_eq!(
        store
            .get_or_create_dek(&workspace_id, &kms)
            .await
            .expect("unwrap after rewrap"),
        dek
    );
    let credential_after_rewrap: (Vec<u8>, Vec<u8>) = sqlx::query_as(
        "SELECT secret_nonce, secret_ciphertext FROM credentials \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&workspace_id)
    .bind(&credential_id)
    .fetch_one(store.pool())
    .await
    .expect("credential after rewrap");
    assert_eq!(credential_after_rewrap, credential_before);
    let token_after_rewrap: Vec<u8> =
        sqlx::query_scalar("SELECT token_ciphertext FROM session_resources WHERE id = $1")
            .bind(&github.id)
            .fetch_one(store.pool())
            .await
            .expect("token after rewrap");
    assert_eq!(token_after_rewrap, token_before);

    let rotated = store
        .rotate_workspace_dek(&workspace_id, &kms)
        .await
        .expect("rotate");
    assert_eq!(rotated.dek_version, 2);
    assert_eq!(rotated.kek_id, "local");
    assert_eq!(rotated.kek_version, "v1");
    assert_eq!(rotated.status, "active");
    let new_dek = store
        .get_or_create_dek(&workspace_id, &kms)
        .await
        .expect("new dek");
    assert_ne!(new_dek, dek);

    let credential_after_rotate: (Vec<u8>, Vec<u8>, i16) = sqlx::query_as(
        "SELECT secret_nonce, secret_ciphertext, secret_encryption_version \
         FROM credentials WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&workspace_id)
    .bind(&credential_id)
    .fetch_one(store.pool())
    .await
    .expect("credential after rotate");
    assert_ne!(credential_after_rotate.1, credential_before.1);
    assert_eq!(credential_after_rotate.2, 1);
    let aad = field_aad(&workspace_id, &credential_id, "auth");
    let plaintext = open(
        &new_dek,
        &aad,
        &credential_after_rotate.0,
        &credential_after_rotate.1,
    )
    .expect("decrypt credential with new DEK");
    let secret: Value = serde_json::from_slice(&plaintext).expect("credential json");
    assert_eq!(secret["token"], json!("ghp_p6_secret"));

    let token_after_rotate: (Vec<u8>, i16) = sqlx::query_as(
        "SELECT token_ciphertext, token_encryption_version \
         FROM session_resources WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&workspace_id)
    .bind(&github.id)
    .fetch_one(store.pool())
    .await
    .expect("token after rotate");
    assert_ne!(token_after_rotate.0, token_before);
    assert_eq!(token_after_rotate.1, 1);
    let resolved = store
        .get_active_github_resource_token(&workspace_id, &session.id, &github.id, &kms)
        .await
        .expect("resolve rotated token");
    assert_eq!(resolved.as_deref(), Some("ghp_p6_token"));

    let _ = store
        .rewrap_workspace_dek("ws_missing_p6", &kms)
        .await
        .expect_err("missing workspace key");
    drop_temp_database(&admin, &db_name).await;
}
