// SPDX-License-Identifier: Apache-2.0

//! Runtime configuration parsing and validation tests.

use secrecy::ExposeSecret;

use super::*;

fn lookup<'a>(pairs: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + 'a {
    move |name| {
        pairs
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| (*value).to_owned())
    }
}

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

#[test]
fn accepts_overrides() {
    let config = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://db/runtide"),
        (
            ENV_DATABASE_BACKGROUND_URL,
            "postgres://background:bg-secret@db/runtide",
        ),
        (
            ENV_DATABASE_MIGRATE_URL,
            "postgres://migrator:migrate-secret@db/runtide",
        ),
        (
            ENV_DATABASE_LISTEN_URL,
            "postgres://listen:listen-secret@db-direct/runtide",
        ),
        (ENV_DATABASE_POOL_MODE, "transaction_pooler"),
        (ENV_DEK_CACHE_TTL_SECONDS, "45"),
        (ENV_RETENTION_INTERVAL_SECONDS, "45"),
        (ENV_BIND_ADDR, "0.0.0.0:9000"),
        (ENV_AUTO_MIGRATE, "true"),
        (ENV_MAX_CONNECTIONS, "32"),
        (ENV_LOCK_CONNECTIONS, "6"),
        (ENV_DATABASE_ACQUIRE_TIMEOUT_MS, "15000"),
        (ENV_HARNESS_CONCURRENCY, "256"),
        (ENV_MAX_BODY_BYTES, "2048"),
        (ENV_KMS_PROVIDER, "vault"),
        (ENV_KMS_MASTER_KEY, "secret"),
        (ENV_VAULT_ADDR, "https://vault.internal:8200"),
        (ENV_VAULT_TOKEN, "vault-token"),
        (ENV_VAULT_TRANSIT_KEY, "runtide-workspace"),
        (ENV_VAULT_NAMESPACE, "tenant-a"),
        (ENV_DEPLOYMENT_PROFILE, "development"),
        (ENV_BLOB_BACKEND, "s3"),
        (ENV_S3_ENDPOINT, "http://localhost:9000"),
        (ENV_S3_BUCKET, "bucket"),
        (ENV_S3_REGION, "eu-west-1"),
        (ENV_S3_ACCESS_KEY_ID, "access"),
        (ENV_S3_SECRET_ACCESS_KEY, "secret-key"),
        (ENV_MCP_ALLOWED_HOSTS, "mcp.example.com, internal.local"),
        (ENV_OIDC_ISSUER, "https://idp.example"),
        (ENV_OIDC_AUDIENCE, "runtide"),
        (
            ENV_OIDC_JWKS_URI,
            "https://idp.example/.well-known/jwks.json",
        ),
        (ENV_OIDC_WORKSPACE_CLAIM, "org_workspace"),
        (ENV_OIDC_ROLES_CLAIM, "groups"),
        (ENV_OIDC_SUBJECT_CLAIM, "uid"),
        (ENV_LOG_FORMAT, "json"),
        (ENV_METRICS_TOKEN, "metrics-bearer-secret"),
        (
            ENV_OTEL_EXPORTER_OTLP_ENDPOINT,
            "http://collector.internal:4318",
        ),
        (ENV_OTEL_SERVICE_NAME, "runtide-test"),
        (ENV_OTEL_SAMPLE_RATE, "0.25"),
        (ENV_AUTH_RATE_LIMIT_PER_MINUTE, "77"),
        (ENV_AUTH_MAX_CONCURRENT, "9"),
    ]))
    .expect("config");
    assert_eq!(
        config.background_database_url().expose_secret(),
        "postgres://background:bg-secret@db/runtide"
    );
    assert_eq!(
        config.migration_database_url().expose_secret(),
        "postgres://migrator:migrate-secret@db/runtide"
    );
    assert_eq!(
        config
            .database_listen_url
            .as_ref()
            .map(|url| url.expose_secret()),
        Some("postgres://listen:listen-secret@db-direct/runtide")
    );
    assert_eq!(
        config.database_pool_mode,
        ma_store::DatabasePoolMode::TransactionPooler
    );
    assert_eq!(config.dek_cache_ttl_seconds, 45);
    assert_eq!(config.retention_interval_seconds, 45);
    assert_eq!(config.bind_addr, "0.0.0.0:9000".parse().expect("addr"));
    assert!(config.auto_migrate);
    assert_eq!(config.max_connections, 32);
    assert_eq!(config.lock_connections, 6);
    assert_eq!(config.database_acquire_timeout_ms, 15_000);
    assert_eq!(config.harness_concurrency, 256);
    assert_eq!(config.max_body_bytes, 2048);
    assert_eq!(config.kms_provider, "vault");
    assert_eq!(
        config
            .kms_master_key
            .as_ref()
            .map(|key| key.expose_secret()),
        Some("secret")
    );
    assert_eq!(
        config.vault_addr.as_deref(),
        Some("https://vault.internal:8200")
    );
    assert_eq!(
        config.vault_token.as_ref().map(|key| key.expose_secret()),
        Some("vault-token")
    );
    assert_eq!(
        config.vault_transit_key.as_deref(),
        Some("runtide-workspace")
    );
    assert_eq!(config.vault_namespace.as_deref(), Some("tenant-a"));
    assert_eq!(config.deployment_profile, "development");
    assert_eq!(config.blob_backend, "s3");
    assert_eq!(config.s3_bucket.as_deref(), Some("bucket"));
    assert_eq!(config.s3_region, "eu-west-1");
    assert_eq!(
        config.mcp_allowed_hosts,
        vec!["mcp.example.com".to_owned(), "internal.local".to_owned()]
    );
    assert_eq!(
        config.oidc,
        Some(OidcConfig {
            issuer: "https://idp.example".to_owned(),
            audience: "runtide".to_owned(),
            jwks_uri: "https://idp.example/.well-known/jwks.json".to_owned(),
            workspace_claim: "org_workspace".to_owned(),
            roles_claim: "groups".to_owned(),
            subject_claim: "uid".to_owned(),
        })
    );
    assert_eq!(config.log_format, LogFormat::Json);
    assert_eq!(
        config
            .metrics_token
            .as_ref()
            .map(|token| token.expose_secret()),
        Some("metrics-bearer-secret")
    );
    assert_eq!(
        config.otel_exporter_otlp_endpoint.as_deref(),
        Some("http://collector.internal:4318")
    );
    assert_eq!(config.otel_service_name, "runtide-test");
    assert_eq!(config.otel_sample_rate, 0.25);
    assert_eq!(config.auth_rate_limit_per_minute, 77);
    assert_eq!(config.auth_max_concurrent, 9);
}

#[test]
fn oidc_claims_default_and_partial_config_is_rejected() {
    let config = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://db/runtide"),
        (ENV_OIDC_ISSUER, "  https://idp.example///  "),
        (ENV_OIDC_AUDIENCE, "runtide"),
        (ENV_OIDC_JWKS_URI, "https://idp.example/jwks"),
    ]))
    .expect("config");
    let oidc = config.oidc.expect("oidc enabled");
    assert_eq!(oidc.issuer, "https://idp.example");
    assert_eq!(oidc.workspace_claim, DEFAULT_OIDC_WORKSPACE_CLAIM);
    assert_eq!(oidc.roles_claim, DEFAULT_OIDC_ROLES_CLAIM);
    assert_eq!(oidc.subject_claim, DEFAULT_OIDC_SUBJECT_CLAIM);

    let error = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://db/runtide"),
        (ENV_OIDC_ISSUER, "https://idp.example"),
    ]))
    .expect_err("partial OIDC config must fail");
    assert!(matches!(
        error,
        ConfigError::Invalid {
            name: ENV_OIDC_AUDIENCE,
            ..
        }
    ));

    let error = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://db/runtide"),
        (ENV_OIDC_ISSUER, "https://idp.example"),
        (ENV_OIDC_AUDIENCE, "runtide"),
        (ENV_OIDC_JWKS_URI, "ftp://idp.example/jwks"),
    ]))
    .expect_err("non-http JWKS URI must fail");
    assert!(matches!(
        error,
        ConfigError::Invalid {
            name: ENV_OIDC_JWKS_URI,
            ..
        }
    ));
}

#[test]
fn rejects_invalid_auto_migrate_value() {
    let error = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://db/runtide"),
        (ENV_AUTO_MIGRATE, "maybe"),
    ]))
    .expect_err("must fail");
    assert!(matches!(
        error,
        ConfigError::Invalid {
            name: ENV_AUTO_MIGRATE,
            ..
        }
    ));
}

#[test]
fn rejects_invalid_numeric_and_blob_settings() {
    for (name, value) in [
        (ENV_MAX_CONNECTIONS, "0"),
        (ENV_MAX_CONNECTIONS, "-1"),
        (ENV_MAX_CONNECTIONS, "x"),
        (ENV_LOCK_CONNECTIONS, "0"),
        (ENV_LOCK_CONNECTIONS, "x"),
        (ENV_DATABASE_ACQUIRE_TIMEOUT_MS, "0"),
        (ENV_DATABASE_ACQUIRE_TIMEOUT_MS, "-5"),
        (ENV_DATABASE_ACQUIRE_TIMEOUT_MS, "slow"),
        (ENV_DATABASE_POOL_MODE, "session_pooler"),
        (ENV_DEK_CACHE_TTL_SECONDS, "-1"),
        (ENV_DEK_CACHE_TTL_SECONDS, "forever"),
        (ENV_HARNESS_CONCURRENCY, "0"),
        (ENV_HARNESS_CONCURRENCY, "many"),
        (ENV_HARNESS_MAX_MODEL_ATTEMPTS, "0"),
        (ENV_HARNESS_MAX_MODEL_ATTEMPTS, "11"),
        (ENV_HARNESS_MODEL_TIMEOUT_SECONDS, "0"),
        (ENV_HARNESS_MODEL_TIMEOUT_SECONDS, "3601"),
        (ENV_RETENTION_INTERVAL_SECONDS, "0"),
        (ENV_RETENTION_INTERVAL_SECONDS, "-1"),
        (ENV_RETENTION_INTERVAL_SECONDS, "soon"),
        (ENV_MAX_BODY_BYTES, "0"),
        (ENV_HARNESS_LEASE_TTL_SECONDS, "0"),
        (ENV_HARNESS_LEASE_TTL_SECONDS, "2"),
        (ENV_HARNESS_LEASE_TTL_SECONDS, "x"),
        (ENV_DEPLOYMENT_PROFILE, "staging"),
        (ENV_BLOB_BACKEND, "gcs"),
        (ENV_KMS_PROVIDER, "aws"),
        (ENV_LOG_FORMAT, "yaml"),
        (ENV_OTEL_SAMPLE_RATE, "-0.1"),
        (ENV_OTEL_SAMPLE_RATE, "1.5"),
        (ENV_OTEL_SAMPLE_RATE, "NaN"),
        (ENV_OTEL_SAMPLE_RATE, "half"),
        (ENV_OTEL_EXPORTER_OTLP_ENDPOINT, "ftp://collector/traces"),
        (ENV_OTEL_EXPORTER_OTLP_ENDPOINT, "not a url"),
    ] {
        let error = Config::from_source(lookup(&[
            (ENV_DATABASE_URL, "postgres://db/runtide"),
            (name, value),
        ]))
        .expect_err("must fail");
        assert!(matches!(error, ConfigError::Invalid { name: actual, .. } if actual == name));
    }
}

#[test]
fn accepts_minimum_harness_lease_ttl() {
    let config = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://db/runtide"),
        (ENV_HARNESS_LEASE_TTL_SECONDS, "3"),
    ]))
    .expect("config");
    assert_eq!(config.harness_lease_ttl_seconds, 3);
}

#[test]
fn rejects_missing_or_blank_database_url() {
    assert_eq!(
        Config::from_source(lookup(&[])).expect_err("must fail"),
        ConfigError::Missing(ENV_DATABASE_URL)
    );
    assert_eq!(
        Config::from_source(lookup(&[(ENV_DATABASE_URL, "   ")])).expect_err("must fail"),
        ConfigError::Missing(ENV_DATABASE_URL)
    );
}

#[test]
fn debug_redacts_secret_fields() {
    let config = Config::from_source(lookup(&[
        (
            ENV_DATABASE_URL,
            "postgres://user:db-password-secret@db/runtide",
        ),
        (
            ENV_DATABASE_BACKGROUND_URL,
            "postgres://background:bg-password-secret@db/runtide",
        ),
        (
            ENV_DATABASE_LISTEN_URL,
            "postgres://listen:listen-password-secret@db-direct/runtide",
        ),
        (ENV_KMS_MASTER_KEY, "kms-master-secret"),
        (ENV_VAULT_TOKEN, "vault-secret-token"),
        (ENV_S3_ACCESS_KEY_ID, "AKIAEXAMPLEKEY"),
        (ENV_S3_SECRET_ACCESS_KEY, "s3-secret-access-key"),
        (ENV_ANTHROPIC_API_KEY, "sk-ant-secret"),
        (ENV_OIDC_ISSUER, "https://idp.example"),
        (ENV_OIDC_AUDIENCE, "runtide"),
        (ENV_OIDC_JWKS_URI, "https://idp.example/jwks"),
        (ENV_METRICS_TOKEN, "metrics-token-secret"),
    ]))
    .expect("config");
    let debug = format!("{config:?}");
    for secret in [
        "db-password-secret",
        "bg-password-secret",
        "listen-password-secret",
        "kms-master-secret",
        "vault-secret-token",
        "AKIAEXAMPLEKEY",
        "s3-secret-access-key",
        "sk-ant-secret",
        "metrics-token-secret",
    ] {
        assert!(!debug.contains(secret), "{secret} leaked in {debug}");
    }
    assert!(debug.contains("<redacted>"), "{debug}");
    assert!(debug.contains("database_url: \"<redacted>\""), "{debug}");
    assert!(
        debug.contains("database_background_url: Some(\"<redacted>\")"),
        "{debug}"
    );
    assert!(
        debug.contains("database_listen_url: Some(\"<redacted>\")"),
        "{debug}"
    );
    assert!(debug.contains("max_connections:"), "{debug}");
    assert!(debug.contains("database_acquire_timeout_ms:"), "{debug}");
    assert!(debug.contains("oidc: Some(OidcConfig"), "{debug}");
    assert!(debug.contains("issuer: \"https://idp.example\""), "{debug}");
    assert!(
        debug.contains("metrics_token: Some(\"<redacted>\")"),
        "{debug}"
    );
}

#[test]
fn rejects_invalid_bind_address() {
    let error = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://db/runtide"),
        (ENV_BIND_ADDR, "not-an-address"),
    ]))
    .expect_err("must fail");
    match error {
        ConfigError::Invalid { name, .. } => assert_eq!(name, ENV_BIND_ADDR),
        other => panic!("unexpected error: {other:?}"),
    }
}

#[test]
fn server_base_url_defaults_overrides_and_validates() {
    let config = Config::from_source(lookup(&[(
        ENV_DATABASE_URL,
        "postgres://localhost/runtide",
    )]))
    .expect("config");
    assert_eq!(config.server_base_url, "http://127.0.0.1:8080");

    let config = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://localhost/runtide"),
        (ENV_CLI_BASE_URL, "https://api.example.test/"),
    ]))
    .expect("config");
    assert_eq!(config.server_base_url, "https://api.example.test");

    for invalid in [
        "not a url",
        "ftp://api.example.test",
        "https://user:secret@api.example.test",
        "https://api.example.test?x=1",
        "https://api.example.test#fragment",
    ] {
        let error = Config::from_source(lookup(&[
            (ENV_DATABASE_URL, "postgres://localhost/runtide"),
            (ENV_CLI_BASE_URL, invalid),
        ]))
        .expect_err("invalid server base URL");
        assert!(
            matches!(error, ConfigError::Invalid { name, .. } if name == ENV_CLI_BASE_URL),
            "{error:?}"
        );
    }

    let dedicated = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://localhost/runtide"),
        (ENV_CLI_BASE_URL, "https://cli.example.test/"),
        (ENV_SERVER_BASE_URL, "https://public.example.test/"),
    ]))
    .expect("config");
    assert_eq!(dedicated.server_base_url, "https://public.example.test");
}

fn production_config_pairs<'a>(extra: &'a [(&'a str, &'a str)]) -> Vec<(&'a str, &'a str)> {
    let mut pairs = vec![
        (ENV_DATABASE_URL, "postgres://db/runtide"),
        (
            ENV_DATABASE_BACKGROUND_URL,
            "postgres://background:bg-secret@db/runtide",
        ),
        (ENV_SERVER_BASE_URL, "https://api.example.test"),
    ];
    pairs.extend_from_slice(extra);
    pairs
}

#[test]
fn production_profile_rejects_insecure_endpoints() {
    let base = production_config_pairs(&[
        (ENV_KMS_PROVIDER, "vault"),
        (ENV_BLOB_BACKEND, "s3"),
        (ENV_S3_ENDPOINT, "https://s3.internal"),
    ]);
    let config = Config::from_source(lookup(&base)).expect("production config");
    config.validate_runtime().expect("secure production config");

    for (name, value, expected) in [
        (
            ENV_SERVER_BASE_URL,
            "http://api.example.test",
            ENV_SERVER_BASE_URL,
        ),
        (
            ENV_SERVER_BASE_URL,
            "http://127.0.0.1:8080",
            ENV_SERVER_BASE_URL,
        ),
        (
            ENV_MA_ANTHROPIC_BASE_URL,
            "http://gateway.example.test",
            ENV_MA_ANTHROPIC_BASE_URL,
        ),
        (ENV_OIDC_ISSUER, "http://idp.example.test", ENV_OIDC_ISSUER),
        (
            ENV_OIDC_JWKS_URI,
            "http://idp.example.test/jwks",
            ENV_OIDC_JWKS_URI,
        ),
        (ENV_S3_ENDPOINT, "http://s3.internal:9000", ENV_S3_ENDPOINT),
        (
            ENV_OTEL_EXPORTER_OTLP_ENDPOINT,
            "http://collector:4317",
            ENV_OTEL_EXPORTER_OTLP_ENDPOINT,
        ),
    ] {
        let mut pairs = Vec::new();
        for (key, default_value) in [
            (ENV_DATABASE_URL, "postgres://db/runtide"),
            (
                ENV_DATABASE_BACKGROUND_URL,
                "postgres://background:bg-secret@db/runtide",
            ),
        ] {
            pairs.push((key, default_value));
        }
        if name == ENV_SERVER_BASE_URL {
            pairs.push((ENV_SERVER_BASE_URL, value));
        } else {
            pairs.push((ENV_SERVER_BASE_URL, "https://api.example.test"));
        }
        if matches!(name, ENV_OIDC_ISSUER | ENV_OIDC_JWKS_URI) {
            pairs.extend_from_slice(&[
                (
                    ENV_OIDC_ISSUER,
                    if name == ENV_OIDC_ISSUER {
                        value
                    } else {
                        "https://idp.example.test"
                    },
                ),
                (ENV_OIDC_AUDIENCE, "runtide"),
                (
                    ENV_OIDC_JWKS_URI,
                    if name == ENV_OIDC_JWKS_URI {
                        value
                    } else {
                        "https://idp.example.test/jwks"
                    },
                ),
            ]);
        } else if name != ENV_SERVER_BASE_URL {
            pairs.push((name, value));
        }
        if name == ENV_S3_ENDPOINT {
            pairs.push((ENV_BLOB_BACKEND, "s3"));
        }
        for (key, default_value) in [
            (ENV_KMS_PROVIDER, "vault"),
            (ENV_BLOB_BACKEND, "s3"),
            (ENV_S3_ENDPOINT, "https://s3.internal"),
        ] {
            if !pairs.iter().any(|(existing, _)| *existing == key) {
                pairs.push((key, default_value));
            }
        }
        let config = Config::from_source(lookup(&pairs)).expect("parse production config");
        let error = config.validate_runtime().expect_err("insecure endpoint");
        assert!(
            matches!(error, ConfigError::Invalid { name: actual, .. } if actual == expected),
            "{name}={value}: {error:?}"
        );
    }

    let mut secure_extra = vec![
        (ENV_BLOB_BACKEND, "s3"),
        (ENV_S3_ENDPOINT, "https://s3.internal"),
        (ENV_OTEL_EXPORTER_OTLP_ENDPOINT, "https://collector:4317"),
        (ENV_OIDC_ISSUER, "https://idp.example.test"),
        (ENV_OIDC_AUDIENCE, "runtide"),
        (ENV_OIDC_JWKS_URI, "https://idp.example.test/jwks"),
    ];
    secure_extra.push((ENV_VAULT_ADDR, "https://vault.internal:8200"));
    secure_extra.push((ENV_KMS_PROVIDER, "vault"));
    let pairs = production_config_pairs(&secure_extra);
    let config = Config::from_source(lookup(&pairs)).expect("secure config");
    config
        .validate_runtime()
        .expect("all https endpoints accepted");
}

#[test]
fn production_profile_requires_vault_kms_and_s3_blob() {
    for (name, value, expected_reason) in [
        (
            ENV_KMS_PROVIDER,
            "local",
            "production deployment profile requires the vault KMS provider; set MA_KMS_PROVIDER=vault",
        ),
        (
            ENV_BLOB_BACKEND,
            "local",
            "production deployment profile requires the s3 blob backend; set MA_BLOB_BACKEND=s3",
        ),
    ] {
        let mut pairs = vec![(name, value)];
        pairs.extend_from_slice(&production_config_pairs(&[
            (ENV_KMS_PROVIDER, "vault"),
            (ENV_BLOB_BACKEND, "s3"),
            (ENV_S3_ENDPOINT, "https://s3.internal"),
        ]));
        let config = Config::from_source(lookup(&pairs)).expect("parse production config");
        let error = config
            .validate_runtime()
            .expect_err("local provider must be rejected in production");
        assert!(
            matches!(&error, ConfigError::Invalid { name: actual, reason } if *actual == name && reason.as_str() == expected_reason),
            "{name}={value}: {error:?}"
        );
    }
}

#[test]
fn development_profile_allows_loopback_http_endpoints() {
    let config = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://db/runtide"),
        (ENV_DEPLOYMENT_PROFILE, "development"),
        (ENV_SERVER_BASE_URL, "http://127.0.0.1:8080"),
        (ENV_BLOB_BACKEND, "s3"),
        (ENV_S3_ENDPOINT, "http://localhost:9000"),
        (ENV_OTEL_EXPORTER_OTLP_ENDPOINT, "http://collector:4317"),
        (ENV_OIDC_ISSUER, "http://127.0.0.1:9001"),
        (ENV_OIDC_AUDIENCE, "runtide"),
        (ENV_OIDC_JWKS_URI, "http://127.0.0.1:9001/jwks"),
    ]))
    .expect("development config");
    config.validate_runtime().expect("development http allowed");
}

#[test]
fn rejects_invalid_oidc_issuer_and_s3_endpoint_urls() {
    for (name, value) in [
        (ENV_OIDC_ISSUER, "ftp://idp.example.test"),
        (ENV_OIDC_ISSUER, "not a url"),
        (ENV_OIDC_ISSUER, "https://idp.example.test\u{1f}"),
        (ENV_OIDC_ISSUER, "https://user:secret@idp.example.test"),
        (
            ENV_OIDC_JWKS_URI,
            "https://user:secret@idp.example.test/jwks",
        ),
        (
            ENV_OIDC_JWKS_URI,
            "https://idp.example.test/jwks?token=secret",
        ),
        (ENV_S3_ENDPOINT, "ftp://s3.internal"),
        (ENV_S3_ENDPOINT, "https://user:secret@s3.internal"),
        (ENV_S3_ENDPOINT, "https://s3.internal?token=secret"),
        (ENV_S3_ENDPOINT, "not a url"),
        (ENV_VAULT_ADDR, "https://user:secret@vault.internal:8200"),
        (ENV_VAULT_ADDR, "https://vault.internal:8200?token=secret"),
        (
            ENV_MA_ANTHROPIC_BASE_URL,
            "https://user:secret@gateway.example.test",
        ),
        (
            ENV_MA_ANTHROPIC_BASE_URL,
            "https://gateway.example.test?token=secret",
        ),
        (
            ENV_OTEL_EXPORTER_OTLP_ENDPOINT,
            "https://user:secret@collector:4317",
        ),
        (
            ENV_OTEL_EXPORTER_OTLP_ENDPOINT,
            "https://collector:4317?token=secret",
        ),
    ] {
        let mut pairs = vec![
            (ENV_DATABASE_URL, "postgres://db/runtide"),
            (ENV_DEPLOYMENT_PROFILE, "development"),
        ];
        if name == ENV_OIDC_ISSUER {
            pairs.extend_from_slice(&[
                (ENV_OIDC_ISSUER, value),
                (ENV_OIDC_AUDIENCE, "runtide"),
                (ENV_OIDC_JWKS_URI, "https://idp.example.test/jwks"),
            ]);
        } else if name == ENV_OIDC_JWKS_URI {
            pairs.extend_from_slice(&[
                (ENV_OIDC_ISSUER, "https://idp.example.test"),
                (ENV_OIDC_AUDIENCE, "runtide"),
                (ENV_OIDC_JWKS_URI, value),
            ]);
        } else {
            pairs.push((name, value));
        }
        let error = Config::from_source(lookup(&pairs)).expect_err("invalid URL");
        assert!(
            matches!(error, ConfigError::Invalid { name: actual, .. } if actual == name),
            "{name}={value}: {error:?}"
        );
    }
}

#[test]
fn admin_cli_defaults_ignore_model_provider_variables() {
    let (base_url, api_key) = env::admin_cli_defaults_from(lookup(&[
        (ENV_ANTHROPIC_BASE_URL, "https://gateway.example"),
        (ENV_ANTHROPIC_API_KEY, "sk-ant-secret"),
    ]));
    assert_eq!(base_url, None);
    assert_eq!(api_key, None);

    let (base_url, api_key) = env::admin_cli_defaults_from(lookup(&[
        (ENV_CLI_BASE_URL, "https://runtide.example"),
        (ENV_CLI_API_KEY, "ma_key_admin"),
        (ENV_ANTHROPIC_BASE_URL, "https://gateway.example"),
        (ENV_ANTHROPIC_API_KEY, "sk-ant-secret"),
    ]));
    assert_eq!(base_url.as_deref(), Some("https://runtide.example"));
    assert_eq!(api_key.as_deref(), Some("ma_key_admin"));
}

#[test]
fn transaction_pooler_requires_listen_url_in_all_profiles() {
    for profile in ["development", "production"] {
        let mut pairs = vec![
            (ENV_DATABASE_URL, "postgres://pgbouncer:6432/runtide"),
            (ENV_DATABASE_POOL_MODE, "transaction_pooler"),
            (ENV_DEPLOYMENT_PROFILE, profile),
        ];
        if profile == "production" {
            pairs.push((
                ENV_DATABASE_BACKGROUND_URL,
                "postgres://bg:secret@pgbouncer:6432/runtide",
            ));
            pairs.push((ENV_SERVER_BASE_URL, "https://api.example.test"));
            pairs.push((ENV_KMS_PROVIDER, "vault"));
            pairs.push((ENV_BLOB_BACKEND, "s3"));
            pairs.push((ENV_S3_ENDPOINT, "https://s3.internal"));
        }
        let config = Config::from_source(lookup(&pairs)).expect("parse");
        let error = config
            .validate_runtime()
            .expect_err("missing listen URL must fail");
        assert!(
            matches!(error, ConfigError::Invalid { name, .. } if name == ENV_DATABASE_LISTEN_URL),
            "{profile}: {error:?}"
        );

        pairs.push((
            ENV_DATABASE_LISTEN_URL,
            "postgres://listen:secret@pg-primary:5432/runtide",
        ));
        let valid = Config::from_source(lookup(&pairs)).expect("parse with listen url");
        valid
            .validate_runtime()
            .expect("listen URL satisfies transaction_pooler");
    }

    let zero_ttl = Config::from_source(lookup(&[
        (ENV_DATABASE_URL, "postgres://localhost/runtide"),
        (ENV_DEK_CACHE_TTL_SECONDS, "0"),
    ]))
    .expect("zero TTL disables DEK cache");
    assert_eq!(zero_ttl.dek_cache_ttl_seconds, 0);
}

mod acp;
mod check;
mod doctor;
mod enrollment;
mod file;
mod load;
mod mcp;
mod multiagent;
mod providers;
mod thinking;
mod web;
