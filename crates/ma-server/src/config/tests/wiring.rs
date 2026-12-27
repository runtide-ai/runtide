// SPDX-License-Identifier: Apache-2.0

//! Library-level backend adapter wiring (`StoreConfig`, `Kms`, `BlobStore`,
//! `AppState`) tests, exercising the exact seam shared by `serve`, `cli`, and
//! `doctor`.

use std::sync::Arc;
use std::time::Duration;

use ma_harness::registry::HarnessRegistry;
use ma_store::Store;
use secrecy::SecretString;

use super::super::Config;
use super::env_consts::*;
use super::lookup;
use crate::wiring::{StoreRole, build_app_state, build_store_config};

fn test_config(max_connections: u32, lock_connections: u32, timeout_ms: u64) -> Config {
    let max_str = max_connections.to_string();
    let lock_str = lock_connections.to_string();
    let timeout_str = timeout_ms.to_string();
    Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://user:secret@localhost/runtide"),
        (ENV_SERVER_BASE_URL, "https://runtide.example.test"),
        (ENV_MAX_CONNECTIONS, max_str.as_str()),
        (ENV_LOCK_CONNECTIONS, lock_str.as_str()),
        (ENV_DATABASE_ACQUIRE_TIMEOUT_MS, timeout_str.as_str()),
    ]))
    .expect("test config")
}

fn lazy_store() -> Store {
    Store::connect_lazy("postgres://user:secret@localhost/runtide").expect("lazy store")
}

fn production_vault_config() -> Config {
    let mut config = test_config(4, 2, 1000);
    config.http.deployment_profile = "production".to_owned();
    config.database.background_url = Some(SecretString::from(
        "postgres://background:bg-secret@localhost/runtide",
    ));
    config.storage.kms_provider = "vault".to_owned();
    config.storage.vault_addr = Some("https://vault.example.internal:8200".to_owned());
    config.storage.vault_token = Some(SecretString::from("vault-secret-token"));
    config.storage.vault_transit_key = Some("runtide-workspace".to_owned());
    config.storage.blob_backend = "s3".to_owned();
    config.storage.s3_endpoint = Some("https://s3.example.internal".to_owned());
    config.storage.s3_bucket = Some("runtide".to_owned());
    config.storage.s3_access_key_id = Some("access".to_owned());
    config.storage.s3_secret_access_key = Some(SecretString::from("secret"));
    config
}

#[tokio::test]
async fn build_app_state_accepts_production_with_vault_kms_and_s3() {
    let config = production_vault_config();
    let state = build_app_state(&config, lazy_store(), Arc::new(HarnessRegistry::new()))
        .expect("production state");
    let debug = format!("{state:?}");
    assert!(!debug.contains("vault-secret-token"), "{debug}");
    assert!(debug.contains("VaultTransitKms"), "{debug}");
}

#[test]
fn production_validate_runtime_rejects_local_kms_and_local_blob() {
    let mut kms_config = production_vault_config();
    kms_config.storage.kms_provider = "local".to_owned();
    kms_config.storage.kms_master_key = Some(SecretString::from("local-master-key"));
    let kms_error = kms_config
        .validate_runtime()
        .expect_err("local KMS must be rejected")
        .to_string();
    assert!(
        kms_error.contains("MA_KMS_PROVIDER")
            && kms_error.contains("MA_KMS_PROVIDER=vault")
            && kms_error.contains("production deployment profile requires the vault KMS provider"),
        "{kms_error}"
    );

    let mut blob_config = production_vault_config();
    blob_config.storage.blob_backend = "local".to_owned();
    let blob_error = blob_config
        .validate_runtime()
        .expect_err("local blob must be rejected")
        .to_string();
    assert!(
        blob_error.contains("MA_BLOB_BACKEND")
            && blob_error.contains("MA_BLOB_BACKEND=s3")
            && blob_error.contains("production deployment profile requires the s3 blob backend"),
        "{blob_error}"
    );
}

#[tokio::test]
async fn build_app_state_accepts_development_local_and_vault_kms() {
    let mut local = test_config(4, 2, 1000);
    local.http.deployment_profile = "development".to_owned();
    local.storage.kms_master_key = Some(SecretString::from("local-master-key"));
    build_app_state(&local, lazy_store(), Arc::new(HarnessRegistry::new()))
        .expect("development local KMS");

    let mut vault = test_config(4, 2, 1000);
    vault.http.deployment_profile = "development".to_owned();
    vault.storage.kms_provider = "vault".to_owned();
    vault.storage.vault_addr = Some("http://127.0.0.1:8200".to_owned());
    vault.storage.vault_token = Some(SecretString::from("vault-secret-token"));
    vault.storage.vault_transit_key = Some("runtide-workspace".to_owned());
    build_app_state(&vault, lazy_store(), Arc::new(HarnessRegistry::new()))
        .expect("development vault KMS");
}

#[tokio::test]
async fn build_app_state_requires_vault_settings_for_vault_kms() {
    let mut config = production_vault_config();
    config.storage.vault_token = None;
    let error = build_app_state(&config, lazy_store(), Arc::new(HarnessRegistry::new()))
        .expect_err("missing vault token");
    assert!(error.to_string().contains("MA_VAULT_TOKEN"), "{error}");
}

#[test]
fn build_store_config_propagates_pool_settings_across_all_roles() {
    let mut config = test_config(32, 8, 12_500);
    config.database.statement_timeout_ms = 7_000;
    config.database.idle_in_transaction_session_timeout_ms = 13_000;
    config.database.max_lifetime_ms = 900_000;

    let app = build_store_config(&config, StoreRole::App);
    assert_eq!(app.database_url, "postgres://user:secret@localhost/runtide");
    assert_eq!(app.max_connections, 32);
    assert_eq!(app.lock_connections, 8);
    assert_eq!(app.acquire_timeout, Duration::from_millis(12_500));
    assert_eq!(app.statement_timeout, Duration::from_millis(7_000));
    assert_eq!(
        app.idle_in_transaction_session_timeout,
        Duration::from_millis(13_000)
    );
    assert_eq!(app.max_lifetime, Duration::from_millis(900_000));
    assert_eq!(app.pool_mode, ma_store::DatabasePoolMode::Direct);
    assert!(app.rls_pool_hooks);

    for role in [
        StoreRole::Background,
        StoreRole::Migration,
        StoreRole::DoctorProbe,
    ] {
        let role_cfg = build_store_config(&config, role);
        assert_eq!(role_cfg.statement_timeout, Duration::from_millis(7_000));
        assert_eq!(
            role_cfg.idle_in_transaction_session_timeout,
            Duration::from_millis(13_000)
        );
        assert_eq!(role_cfg.max_lifetime, Duration::from_millis(900_000));
    }
    let doctor = build_store_config(&config, StoreRole::DoctorProbe);
    assert_eq!(doctor.max_connections, 1);
    assert_eq!(doctor.lock_connections, 1);
    assert!(!doctor.rls_pool_hooks);
    assert_eq!(doctor.dek_cache_ttl, Duration::ZERO);
}

#[test]
fn build_store_config_propagates_transaction_pooler_and_listen_url() {
    let mut config = test_config(16, 4, 5000);
    config.database.pool_mode = ma_store::DatabasePoolMode::TransactionPooler;
    config.database.listen_url = Some(SecretString::from(
        "postgres://listen:listen-secret@db-direct/runtide",
    ));
    config.database.background_url = Some(SecretString::from(
        "postgres://background:bg-secret@pgbouncer/runtide",
    ));

    let app = build_store_config(&config, StoreRole::App);
    assert_eq!(app.pool_mode, ma_store::DatabasePoolMode::TransactionPooler);
    assert_eq!(
        app.listen_database_url.as_deref(),
        Some("postgres://listen:listen-secret@db-direct/runtide")
    );
    assert!(app.rls_pool_hooks);

    let background = build_store_config(&config, StoreRole::Background);
    assert_eq!(
        background.pool_mode,
        ma_store::DatabasePoolMode::TransactionPooler
    );
    assert_eq!(
        background.listen_database_url.as_deref(),
        Some("postgres://listen:listen-secret@db-direct/runtide")
    );
    assert!(!background.rls_pool_hooks);
    assert_eq!(background.lock_connections, 1);

    let migration = build_store_config(&config, StoreRole::Migration);
    assert_eq!(migration.pool_mode, ma_store::DatabasePoolMode::Direct);
    assert!(!migration.rls_pool_hooks);
}

#[test]
fn build_store_config_uses_role_url_overrides_and_redacts_debug() {
    let config = test_config(32, 8, 12_500);
    let fallback = build_store_config(&config, StoreRole::Background);
    assert_eq!(
        fallback.database_url,
        "postgres://user:secret@localhost/runtide"
    );
    assert_eq!(fallback.max_connections, 32);

    let mut config = config;
    config.database.background_url = Some(SecretString::from(
        "postgres://background:bg-secret@localhost/runtide",
    ));
    config.database.migrate_url = Some(SecretString::from(
        "postgres://migrator:migrate-secret@localhost/runtide",
    ));
    let background = build_store_config(&config, StoreRole::Background);
    assert_eq!(
        background.database_url,
        "postgres://background:bg-secret@localhost/runtide"
    );
    let debug = format!("{background:?}");
    assert!(!debug.contains("bg-secret"), "{debug}");
    assert!(debug.contains("<redacted>"), "{debug}");
    let migration = build_store_config(&config, StoreRole::Migration);
    assert_eq!(
        migration.database_url,
        "postgres://migrator:migrate-secret@localhost/runtide"
    );
    assert_eq!(migration.max_connections, 2);
    assert_eq!(migration.lock_connections, 1);
}

#[tokio::test]
async fn production_requires_background_role_and_https_vault() {
    let mut config = production_vault_config();
    config.database.background_url = None;
    let error = build_app_state(&config, lazy_store(), Arc::new(HarnessRegistry::new()))
        .expect_err("missing background role");
    assert!(
        error.to_string().contains("MA_DATABASE_BACKGROUND_URL"),
        "{error}"
    );

    let mut config = production_vault_config();
    config.storage.vault_addr = Some("http://vault.example.internal:8200".to_owned());
    let error = build_app_state(&config, lazy_store(), Arc::new(HarnessRegistry::new()))
        .expect_err("plaintext vault URL");
    assert!(error.to_string().contains("https"), "{error}");

    let mut config = production_vault_config();
    config.database.auto_migrate = true;
    let error = build_app_state(&config, lazy_store(), Arc::new(HarnessRegistry::new()))
        .expect_err("auto migrate in production");
    assert!(error.to_string().contains("MA_AUTO_MIGRATE"), "{error}");
}

#[test]
fn build_store_config_uses_scale_safe_defaults() {
    let config = test_config(
        ma_store::DEFAULT_MAX_CONNECTIONS,
        ma_store::DEFAULT_LOCK_CONNECTIONS,
        ma_store::DEFAULT_ACQUIRE_TIMEOUT_MS,
    );
    let app = build_store_config(&config, StoreRole::App);
    assert_eq!(app.max_connections, ma_store::DEFAULT_MAX_CONNECTIONS);
    assert_eq!(app.lock_connections, ma_store::DEFAULT_LOCK_CONNECTIONS);
    assert_eq!(
        app.acquire_timeout,
        Duration::from_millis(ma_store::DEFAULT_ACQUIRE_TIMEOUT_MS)
    );
    assert_eq!(
        app.statement_timeout,
        Duration::from_millis(ma_store::DEFAULT_STATEMENT_TIMEOUT_MS)
    );
    assert_eq!(
        app.idle_in_transaction_session_timeout,
        Duration::from_millis(ma_store::DEFAULT_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS)
    );
    assert_eq!(
        app.max_lifetime,
        Duration::from_millis(ma_store::DEFAULT_MAX_LIFETIME_MS)
    );
}

#[test]
fn build_store_config_applies_independent_background_pool_limit() {
    let mut config = test_config(16, 4, 5_000);
    assert_eq!(
        build_store_config(&config, StoreRole::Background).max_connections,
        16
    );
    config.database.background_max_connections = Some(48);
    assert_eq!(
        build_store_config(&config, StoreRole::App).max_connections,
        16
    );
    assert_eq!(
        build_store_config(&config, StoreRole::Background).max_connections,
        48
    );
}
