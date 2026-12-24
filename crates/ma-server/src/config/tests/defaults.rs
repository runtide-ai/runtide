// SPDX-License-Identifier: Apache-2.0
//! Default configuration values and source precedence tests.

use secrecy::ExposeSecret;

use super::super::*;
use super::lookup;

#[test]
fn applies_defaults() {
    let config = Config::from_source(lookup(&[(
        ENV_DATABASE_URL,
        "postgres://localhost/runtide",
    )]))
    .expect("config");
    assert_eq!(config.bind_addr, "127.0.0.1:8080".parse().expect("addr"));
    assert_eq!(
        config.database_url.expose_secret(),
        "postgres://localhost/runtide"
    );
    assert!(config.database_background_url.is_none());
    assert!(config.database_migrate_url.is_none());
    assert!(config.database_listen_url.is_none());
    assert_eq!(
        config.database_pool_mode,
        ma_store::DatabasePoolMode::Direct
    );
    assert_eq!(config.dek_cache_ttl_seconds, DEFAULT_DEK_CACHE_TTL_SECONDS);
    assert_eq!(
        config.background_database_url().expose_secret(),
        "postgres://localhost/runtide"
    );
    assert_eq!(
        config.migration_database_url().expose_secret(),
        "postgres://localhost/runtide"
    );
    assert_eq!(
        config.retention_interval_seconds,
        DEFAULT_RETENTION_INTERVAL_SECONDS
    );
    assert!(!config.auto_migrate);
    assert_eq!(config.max_connections, DEFAULT_MAX_CONNECTIONS);
    assert_eq!(config.lock_connections, DEFAULT_LOCK_CONNECTIONS);
    assert_eq!(
        config.database_acquire_timeout_ms,
        DEFAULT_DATABASE_ACQUIRE_TIMEOUT_MS
    );
    assert_eq!(
        config.database_statement_timeout_ms,
        ma_store::DEFAULT_STATEMENT_TIMEOUT_MS
    );
    assert_eq!(
        config.database_idle_in_transaction_session_timeout_ms,
        ma_store::DEFAULT_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS
    );
    assert_eq!(
        config.database_max_lifetime_ms,
        ma_store::DEFAULT_MAX_LIFETIME_MS
    );
    assert_eq!(config.max_body_bytes, DEFAULT_MAX_BODY_BYTES);
    assert_eq!(config.deployment_profile, "production");
    assert_eq!(config.blob_backend, "local");
    assert_eq!(config.blob_dir, DEFAULT_BLOB_DIR);
    assert_eq!(config.s3_region, DEFAULT_S3_REGION);
    assert_eq!(config.kms_provider, "local");
    assert!(config.kms_master_key.is_none());
    assert_eq!(config.vault_addr, None);
    assert!(config.vault_token.is_none());
    assert_eq!(config.vault_transit_key, None);
    assert_eq!(config.vault_namespace, None);
    assert!(config.mcp_allowed_hosts.is_empty());
    assert_eq!(config.oidc, None);
    assert_eq!(config.log_format, LogFormat::Text);
    assert!(config.metrics_token.is_none());
    assert_eq!(config.otel_exporter_otlp_endpoint, None);
    assert_eq!(config.otel_service_name, DEFAULT_OTEL_SERVICE_NAME);
    assert_eq!(config.otel_sample_rate, DEFAULT_OTEL_SAMPLE_RATE);
    assert_eq!(
        config.auth_rate_limit_per_minute,
        DEFAULT_AUTH_RATE_LIMIT_PER_MINUTE
    );
    assert_eq!(config.auth_max_concurrent, DEFAULT_AUTH_MAX_CONCURRENT);
}
