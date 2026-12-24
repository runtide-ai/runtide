// SPDX-License-Identifier: Apache-2.0

//! Process entrypoint for `ma-server`.
//!
//! Subcommands:
//! - `ma-server migrate` — applies pending migrations and exits.
//! - `ma-server validate-constraints` — validates every `NOT VALID` foreign key in
//!   the current schema and exits; fails if legacy rows violate a constraint.
//! - `ma-server bootstrap --workspace-name <name> [--admin]` — provisions a
//!   workspace and prints one API key once.
//! - `ma-server replay-tombstones` — reapplies recorded deletion tombstones to
//!   the connected database and exits (restore reconciliation).
//! - `ma-server config check [--explain] [--config <path>]` — validates
//!   configuration and prints effective settings with their sources.
//! - `ma-server doctor [--json] [--config <path>]` — runs one-shot
//!   configuration, local-path, blob/KMS, database, and schema diagnostics.
//! - `ma-server` — loads configuration, connects to Postgres, optionally
//!   applies migrations when `MA_AUTO_MIGRATE=true`, and serves until a
//!   shutdown signal arrives.

#![cfg_attr(test, allow(clippy::expect_used, clippy::panic, clippy::unwrap_used))]

use anyhow::Context;
use clap::Parser;
use ma_server::logging;
use ma_server::startup::{AdminCommand, Cli, Command, ConfigCommand};

mod cli;
mod serve;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = match Cli::try_parse_from(std::env::args_os()) {
        Ok(cli) => cli,
        // clap reports `--help` through an error whose rendering belongs on stdout.
        Err(error) if !error.use_stderr() => {
            error
                .print()
                .map_err(|print_error| anyhow::anyhow!("print help: {print_error}"))?;
            return Ok(());
        }
        Err(error) => return Err(anyhow::Error::new(error)),
    };
    let log_format = ma_server::config::log_format_from_env_and_file(cli.config.as_deref())
        .await
        .context("invalid logging configuration")?;
    logging::init(log_format)
        .map_err(|message| anyhow::anyhow!("{message}"))
        .context("initialize logging")?;
    let Cli { config, command } = cli;
    match command {
        None => serve::serve(config).await,
        Some(Command::Migrate) => cli::run_migrate(config).await,
        Some(Command::ValidateConstraints) => cli::run_validate_constraints(config).await,
        Some(Command::ReplayTombstones) => cli::run_replay_tombstones(config).await,
        Some(Command::Bootstrap(args)) => cli::run_bootstrap(args, config).await,
        Some(Command::ApiKey(args)) => cli::run_api_key(args).await,
        Some(Command::EnvKey(args)) => cli::run_env_key(args).await,
        Some(Command::Workspace(args)) => cli::run_workspace(args).await,
        Some(Command::Admin { command }) => match command {
            AdminCommand::ApiKey(args) => cli::run_api_key(args).await,
            AdminCommand::EnvKey(args) => cli::run_env_key(args).await,
            AdminCommand::Workspace(args) => cli::run_workspace(args).await,
        },
        Some(Command::Config { command }) => match command {
            ConfigCommand::Check(args) => cli::run_config_check(config, args).await,
        },
        Some(Command::Doctor(args)) => cli::run_doctor(config, args).await,
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use ma_server::config::Config;
    use ma_store::Store;
    use secrecy::SecretString;

    use crate::serve::{
        background_store_config, build_state, migration_store_config, store_config,
    };

    fn test_config(max_connections: u32, lock_connections: u32, timeout_ms: u64) -> Config {
        Config {
            bind_addr: "127.0.0.1:8080".parse().expect("addr"),
            server_base_url: "https://runtide.example.test".to_owned(),
            server_base_url_env: "MA_SERVER_BASE_URL",
            enrollment_base_url: "https://runtide.example.test".to_owned(),
            enrollment_base_url_env: "MA_SERVER_BASE_URL",
            database_url: SecretString::from("postgres://user:secret@localhost/runtide"),
            database_background_url: None,
            database_migrate_url: None,
            database_listen_url: None,
            database_pool_mode: ma_store::DatabasePoolMode::Direct,
            retention_interval_seconds: 300,
            auto_migrate: false,
            max_connections,
            lock_connections,
            database_acquire_timeout_ms: timeout_ms,
            database_statement_timeout_ms: ma_store::DEFAULT_STATEMENT_TIMEOUT_MS,
            database_idle_in_transaction_session_timeout_ms:
                ma_store::DEFAULT_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS,
            database_max_lifetime_ms: ma_store::DEFAULT_MAX_LIFETIME_MS,
            max_body_bytes: 1024,
            kms_provider: "local".to_owned(),
            kms_master_key: None,
            vault_addr: None,
            vault_token: None,
            vault_transit_key: None,
            vault_namespace: None,
            dek_cache_ttl_seconds: 120,
            deployment_profile: "production".to_owned(),
            blob_backend: "local".to_owned(),
            blob_dir: "./data/blobs".to_owned(),
            s3_endpoint: None,
            s3_bucket: None,
            s3_region: "us-east-1".to_owned(),
            s3_access_key_id: None,
            s3_secret_access_key: None,
            model_provider: "anthropic".to_owned(),
            model_providers: Vec::new(),
            model_providers_explicit: false,
            oidc: None,
            anthropic_api_key: None,
            anthropic_base_url: "https://api.anthropic.com".to_owned(),
            anthropic_base_url_env: "MA_ANTHROPIC_BASE_URL",
            harness_lease_ttl_seconds: 30,
            harness_max_model_attempts: 3,
            harness_model_timeout_seconds: 300,
            harness_concurrency: 4,
            thinking_content_enabled: false,
            thinking_content_max_bytes: 65_536,
            mcp_allowed_hosts: Vec::new(),
            mcp_discovery: ma_server::config::McpDiscoveryConfig::default(),
            mcp_exposure: ma_server::config::McpExposureConfig::default(),
            log_format: ma_server::config::LogFormat::Text,
            metrics_token: None,
            otel_exporter_otlp_endpoint: None,
            otel_service_name: "ma-server".to_owned(),
            otel_sample_rate: 1.0,
            auth_rate_limit_per_minute: 600,
            auth_max_concurrent: 128,
            acp_harnesses: Vec::new(),
            acp_allow_stdio_in_production: false,
            web: ma_server::config::WebConfig::default(),
            multiagent: ma_server::config::MultiagentConfig::default(),
        }
    }

    fn lazy_store() -> Store {
        Store::connect_lazy("postgres://user:secret@localhost/runtide").expect("lazy store")
    }

    fn production_vault_config() -> Config {
        let mut config = test_config(4, 2, 1000);
        config.deployment_profile = "production".to_owned();
        config.database_background_url = Some(SecretString::from(
            "postgres://background:bg-secret@localhost/runtide",
        ));
        config.kms_provider = "vault".to_owned();
        config.vault_addr = Some("https://vault.example.internal:8200".to_owned());
        config.vault_token = Some(SecretString::from("vault-secret-token"));
        config.vault_transit_key = Some("runtide-workspace".to_owned());
        config.blob_backend = "s3".to_owned();
        config.s3_endpoint = Some("https://s3.example.internal".to_owned());
        config.s3_bucket = Some("runtide".to_owned());
        config.s3_access_key_id = Some("access".to_owned());
        config.s3_secret_access_key = Some(SecretString::from("secret"));
        config
    }

    #[tokio::test]
    async fn build_state_accepts_production_with_vault_kms_and_s3() {
        let config = production_vault_config();
        let state = build_state(&config, lazy_store()).expect("production state");
        let debug = format!("{state:?}");
        assert!(!debug.contains("vault-secret-token"), "{debug}");
        assert!(debug.contains("VaultTransitKms"), "{debug}");
    }

    #[test]
    fn production_validate_runtime_rejects_local_kms() {
        let mut config = production_vault_config();
        config.kms_provider = "local".to_owned();
        config.kms_master_key = Some(SecretString::from("local-master-key"));
        let error = config
            .validate_runtime()
            .expect_err("local KMS must be rejected");
        let message = error.to_string();
        assert!(
            message.contains("MA_KMS_PROVIDER")
                && message.contains("MA_KMS_PROVIDER=vault")
                && message
                    .contains("production deployment profile requires the vault KMS provider"),
            "{message}"
        );
    }

    #[test]
    fn production_validate_runtime_rejects_local_blob() {
        let mut config = production_vault_config();
        config.blob_backend = "local".to_owned();
        let error = config
            .validate_runtime()
            .expect_err("local blob must be rejected");
        let message = error.to_string();
        assert!(
            message.contains("MA_BLOB_BACKEND")
                && message.contains("MA_BLOB_BACKEND=s3")
                && message.contains("production deployment profile requires the s3 blob backend"),
            "{message}"
        );
    }

    #[tokio::test]
    async fn build_state_accepts_development_local_and_vault_kms() {
        let mut local = test_config(4, 2, 1000);
        local.deployment_profile = "development".to_owned();
        local.kms_master_key = Some(SecretString::from("local-master-key"));
        build_state(&local, lazy_store()).expect("development local KMS");

        let mut vault = test_config(4, 2, 1000);
        vault.deployment_profile = "development".to_owned();
        vault.kms_provider = "vault".to_owned();
        vault.vault_addr = Some("http://127.0.0.1:8200".to_owned());
        vault.vault_token = Some(SecretString::from("vault-secret-token"));
        vault.vault_transit_key = Some("runtide-workspace".to_owned());
        build_state(&vault, lazy_store()).expect("development vault KMS");
    }

    #[tokio::test]
    async fn build_state_requires_vault_settings_for_vault_kms() {
        let mut config = production_vault_config();
        config.vault_token = None;
        let error = build_state(&config, lazy_store()).expect_err("missing vault token");
        assert!(error.to_string().contains("MA_VAULT_TOKEN"), "{error}");
    }

    #[test]
    fn store_config_propagates_pool_settings() {
        let mut config = test_config(32, 8, 12_500);
        config.database_statement_timeout_ms = 7_000;
        config.database_idle_in_transaction_session_timeout_ms = 13_000;
        config.database_max_lifetime_ms = 900_000;
        let store_config = store_config(&config);
        assert_eq!(
            store_config.database_url,
            "postgres://user:secret@localhost/runtide"
        );
        assert_eq!(store_config.max_connections, 32);
        assert_eq!(store_config.lock_connections, 8);
        assert_eq!(store_config.acquire_timeout, Duration::from_millis(12_500));
        assert_eq!(store_config.statement_timeout, Duration::from_millis(7_000));
        assert_eq!(
            store_config.idle_in_transaction_session_timeout,
            Duration::from_millis(13_000)
        );
        assert_eq!(store_config.max_lifetime, Duration::from_millis(900_000));
        assert_eq!(store_config.pool_mode, ma_store::DatabasePoolMode::Direct);
        assert!(store_config.rls_pool_hooks);

        let background = background_store_config(&config);
        assert_eq!(background.statement_timeout, Duration::from_millis(7_000));
        assert_eq!(
            background.idle_in_transaction_session_timeout,
            Duration::from_millis(13_000)
        );
        assert_eq!(background.max_lifetime, Duration::from_millis(900_000));

        let migration = migration_store_config(&config);
        assert_eq!(migration.statement_timeout, Duration::from_millis(7_000));
        assert_eq!(
            migration.idle_in_transaction_session_timeout,
            Duration::from_millis(13_000)
        );
        assert_eq!(migration.max_lifetime, Duration::from_millis(900_000));
    }

    #[test]
    fn store_config_propagates_transaction_pooler_and_listen_url() {
        let mut config = test_config(16, 4, 5000);
        config.database_pool_mode = ma_store::DatabasePoolMode::TransactionPooler;
        config.database_listen_url = Some(SecretString::from(
            "postgres://listen:listen-secret@db-direct/runtide",
        ));
        config.database_background_url = Some(SecretString::from(
            "postgres://background:bg-secret@pgbouncer/runtide",
        ));
        let main = store_config(&config);
        assert_eq!(
            main.pool_mode,
            ma_store::DatabasePoolMode::TransactionPooler
        );
        assert_eq!(
            main.listen_database_url.as_deref(),
            Some("postgres://listen:listen-secret@db-direct/runtide")
        );
        assert!(main.rls_pool_hooks);

        let background = background_store_config(&config);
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

        let migration = migration_store_config(&config);
        assert_eq!(migration.pool_mode, ma_store::DatabasePoolMode::Direct);
        assert!(!migration.rls_pool_hooks);
    }

    #[test]
    fn background_store_config_uses_override_or_primary_url() {
        let config = test_config(32, 8, 12_500);
        let fallback = background_store_config(&config);
        assert_eq!(
            fallback.database_url,
            "postgres://user:secret@localhost/runtide"
        );
        assert_eq!(fallback.max_connections, 32);

        let mut config = config;
        config.database_background_url = Some(SecretString::from(
            "postgres://background:bg-secret@localhost/runtide",
        ));
        config.database_migrate_url = Some(SecretString::from(
            "postgres://migrator:migrate-secret@localhost/runtide",
        ));
        let background = background_store_config(&config);
        assert_eq!(
            background.database_url,
            "postgres://background:bg-secret@localhost/runtide"
        );
        let debug = format!("{background:?}");
        assert!(!debug.contains("bg-secret"), "{debug}");
        assert!(debug.contains("<redacted>"), "{debug}");
        let migration = migration_store_config(&config);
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
        config.database_background_url = None;
        let error = build_state(&config, lazy_store()).expect_err("missing background role");
        assert!(
            format!("{error:#}").contains("MA_DATABASE_BACKGROUND_URL"),
            "{error:#}"
        );

        let mut config = production_vault_config();
        config.vault_addr = Some("http://vault.example.internal:8200".to_owned());
        let error = build_state(&config, lazy_store()).expect_err("plaintext vault URL");
        assert!(format!("{error:#}").contains("https"), "{error:#}");

        let mut config = production_vault_config();
        config.auto_migrate = true;
        let error = build_state(&config, lazy_store()).expect_err("auto migrate in production");
        assert!(
            format!("{error:#}").contains("MA_AUTO_MIGRATE"),
            "{error:#}"
        );
    }

    #[test]
    fn store_config_uses_scale_safe_defaults() {
        let config = test_config(
            ma_store::DEFAULT_MAX_CONNECTIONS,
            ma_store::DEFAULT_LOCK_CONNECTIONS,
            ma_store::DEFAULT_ACQUIRE_TIMEOUT_MS,
        );
        let store_config = store_config(&config);
        assert_eq!(
            store_config.max_connections,
            ma_store::DEFAULT_MAX_CONNECTIONS
        );
        assert_eq!(
            store_config.lock_connections,
            ma_store::DEFAULT_LOCK_CONNECTIONS
        );
        assert_eq!(
            store_config.acquire_timeout,
            Duration::from_millis(ma_store::DEFAULT_ACQUIRE_TIMEOUT_MS)
        );
        assert_eq!(
            store_config.statement_timeout,
            Duration::from_millis(ma_store::DEFAULT_STATEMENT_TIMEOUT_MS)
        );
        assert_eq!(
            store_config.idle_in_transaction_session_timeout,
            Duration::from_millis(ma_store::DEFAULT_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS)
        );
        assert_eq!(
            store_config.max_lifetime,
            Duration::from_millis(ma_store::DEFAULT_MAX_LIFETIME_MS)
        );
    }
}
