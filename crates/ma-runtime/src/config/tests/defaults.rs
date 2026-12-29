// SPDX-License-Identifier: Apache-2.0
//! Default configuration values and source precedence tests.

use secrecy::ExposeSecret;

use super::super::*;
use super::env_consts::*;
use super::lookup;

#[test]
fn applies_defaults() {
    let config = Config::from_source(lookup(&[(
        ENV_DATABASE_URL,
        "postgres://localhost/runtide",
    )]))
    .expect("config");
    assert_eq!(
        config.http.bind_addr,
        "127.0.0.1:8080".parse().expect("addr")
    );
    assert_eq!(
        config.database.url.expose_secret(),
        "postgres://localhost/runtide"
    );
    assert!(config.database.background_url.is_none());
    assert!(config.database.migrate_url.is_none());
    assert!(config.database.listen_url.is_none());
    assert_eq!(
        config.database.pool_mode,
        ma_store::DatabasePoolMode::Direct
    );
    assert_eq!(
        config.storage.dek_cache_ttl_seconds,
        DEFAULT_DEK_CACHE_TTL_SECONDS
    );
    assert_eq!(
        config.background_database_url().expose_secret(),
        "postgres://localhost/runtide"
    );
    assert_eq!(
        config.migration_database_url().expose_secret(),
        "postgres://localhost/runtide"
    );
    assert_eq!(
        config.database.retention_interval_seconds,
        DEFAULT_RETENTION_INTERVAL_SECONDS
    );
    assert!(!config.database.auto_migrate);
    assert_eq!(config.database.max_connections, DEFAULT_MAX_CONNECTIONS);
    assert_eq!(config.database.background_max_connections, None);
    assert_eq!(
        config.database.effective_background_max_connections(),
        DEFAULT_MAX_CONNECTIONS
    );
    assert_eq!(config.database.lock_connections, DEFAULT_LOCK_CONNECTIONS);
    assert_eq!(
        config.harness.claim_batch_size,
        DEFAULT_HARNESS_CLAIM_BATCH_SIZE
    );
    assert_eq!(
        config.database.acquire_timeout_ms,
        DEFAULT_DATABASE_ACQUIRE_TIMEOUT_MS
    );
    assert_eq!(
        config.database.statement_timeout_ms,
        ma_store::DEFAULT_STATEMENT_TIMEOUT_MS
    );
    assert_eq!(
        config.database.idle_in_transaction_session_timeout_ms,
        ma_store::DEFAULT_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS
    );
    assert_eq!(
        config.database.max_lifetime_ms,
        ma_store::DEFAULT_MAX_LIFETIME_MS
    );
    assert_eq!(config.http.max_body_bytes, DEFAULT_MAX_BODY_BYTES);
    assert_eq!(config.http.max_connections, DEFAULT_HTTP_MAX_CONNECTIONS);
    assert_eq!(
        config.http.header_read_timeout_seconds,
        DEFAULT_HTTP_HEADER_READ_TIMEOUT_SECONDS
    );
    assert_eq!(
        config.http.request_body_timeout_seconds,
        DEFAULT_HTTP_REQUEST_BODY_TIMEOUT_SECONDS
    );
    assert_eq!(config.http.deployment_profile, "production");
    assert_eq!(config.storage.blob_backend, "local");
    assert_eq!(config.storage.blob_dir, DEFAULT_BLOB_DIR);
    assert_eq!(config.storage.s3_region, DEFAULT_S3_REGION);
    assert_eq!(config.storage.kms_provider, "local");
    assert!(config.storage.kms_master_key.is_none());
    assert_eq!(config.storage.vault_addr, None);
    assert!(config.storage.vault_token.is_none());
    assert_eq!(config.storage.vault_transit_key, None);
    assert_eq!(config.storage.vault_namespace, None);
    assert!(config.mcp.allowed_hosts.is_empty());
    assert_eq!(config.http.oidc, None);
    assert_eq!(config.observability.log_format, LogFormat::Text);
    assert!(config.observability.metrics_token.is_none());
    assert_eq!(config.observability.otel_exporter_otlp_endpoint, None);
    assert_eq!(
        config.observability.otel_service_name,
        DEFAULT_OTEL_SERVICE_NAME
    );
    assert_eq!(
        config.observability.otel_sample_rate,
        DEFAULT_OTEL_SAMPLE_RATE
    );
    assert_eq!(
        config.http.auth_rate_limit_per_minute,
        DEFAULT_AUTH_RATE_LIMIT_PER_MINUTE
    );
    assert_eq!(config.http.auth_max_concurrent, DEFAULT_AUTH_MAX_CONCURRENT);
}

#[test]
fn clamps_dek_cache_ttl_seconds_to_maximum() {
    for value in ["86401", "18446744073709551615"] {
        let config = Config::from_source(lookup(&[
            (ENV_DATABASE_URL, "postgres://localhost/runtide"),
            (ENV_DEK_CACHE_TTL_SECONDS, value),
        ]))
        .expect("huge DEK cache TTL clamps");
        assert_eq!(
            config.storage.dek_cache_ttl_seconds,
            ma_store::MAX_DEK_CACHE_TTL_SECONDS,
            "value {value}"
        );
    }
}
