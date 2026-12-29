// SPDX-License-Identifier: Apache-2.0

//! Unified library-level wiring seam for backend adapters (`StoreConfig`,
//! `Kms`, `BlobStore`, `OidcVerifier`), [`AppState`], and [`HarnessRuntime`].
//!
//! Used by `serve`, `cli` (`migrate`, `validate-constraints`,
//! `replay-tombstones`), `doctor`, and `config check` so adapter validation
//! and construction never diverge across binary and library entry points.

use std::sync::Arc;
use std::time::{Duration, Instant};

use ma_harness::provider::ModelRouteResolver;
use ma_harness::registry::HarnessRegistry;
use ma_store::blob::{BlobError, BlobStore, LocalBlobStore, S3BlobStore, S3Config};
use ma_store::kms::{CryptoError, Kms, LocalKms, VaultTransitConfig, VaultTransitKms};
use ma_store::{Store, StoreConfig};
use secrecy::ExposeSecret;
use thiserror::Error;

use crate::config::{Config, ConfigError, StorageConfig};
use crate::harness::HarnessRuntime;
use crate::harness::mcp_runtime::McpRuntime;
use crate::harness::web_runtime::WebRuntime;
use crate::isolation::IsolationGuard;
use crate::mcp_oauth::OAuthRuntimeConfig;
use crate::oidc::OidcVerifier;
use crate::rate_limit::PreAuthLimiter;
use crate::runtime_settings::RuntimeSettings;
use crate::session_fanout::SessionEventFanout;
use crate::state::AppState;

/// Connection pool role selecting URL, RLS hook policy, and pool sizing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreRole {
    /// Main HTTP request handler pool (RLS pool hooks enabled).
    App,
    /// Privileged background worker pool (`MA_DATABASE_BACKGROUND_URL` fallback).
    Background,
    /// Schema migration and constraint validation pool (`Direct`, 2 connections).
    Migration,
    /// Read-only single-connection doctor probe pool (no RLS hooks, no DEK cache).
    DoctorProbe,
}

/// Errors produced when validating or constructing backend adapters and server state.
#[derive(Debug, Error)]
pub enum BackendConfigError {
    /// Deployment-profile runtime configuration validation failed.
    #[error("invalid configuration for deployment profile: {0}")]
    RuntimeConfig(#[from] ConfigError),
    /// Required environment variables for a backend adapter are missing.
    #[error("{backend} is missing {}", env_vars.join(", "))]
    MissingSettings {
        /// Human-readable backend name (for example `vault KMS` or `s3 blob backend`).
        backend: &'static str,
        /// Missing environment variable names.
        env_vars: Vec<&'static str>,
    },
    /// Unknown backend discriminator string.
    #[error("unsupported {kind} {value:?}")]
    UnsupportedBackend {
        /// Subsystem kind (`KMS provider` or `blob backend`).
        kind: &'static str,
        /// Rejected value.
        value: String,
    },
    /// KMS adapter rejected its configuration.
    #[error("configure KMS adapter: {0}")]
    KmsInit(#[from] CryptoError),
    /// Blob store adapter rejected its configuration.
    #[error("configure blob store adapter: {0}")]
    BlobInit(#[from] BlobError),
    /// OIDC verifier rejected its configuration.
    #[error("configure OIDC bearer verifier: {0}")]
    OidcInit(String),
    /// Web tool runtime rejected its configuration.
    #[error("configure web runtime: {0}")]
    WebRuntime(String),
}

/// Builds a [`StoreConfig`] for the requested connection pool role.
#[must_use]
pub fn build_store_config(config: &Config, role: StoreRole) -> StoreConfig {
    let db = &config.database;
    let url = match role {
        StoreRole::App | StoreRole::DoctorProbe => db.url.expose_secret().to_owned(),
        StoreRole::Background => db.background_url().expose_secret().to_owned(),
        StoreRole::Migration => db.migration_url().expose_secret().to_owned(),
    };
    let mut store_config = StoreConfig::new(url);
    store_config.acquire_timeout = Duration::from_millis(db.acquire_timeout_ms);
    store_config.statement_timeout = Duration::from_millis(db.statement_timeout_ms);
    store_config.idle_in_transaction_session_timeout =
        Duration::from_millis(db.idle_in_transaction_session_timeout_ms);
    store_config.max_lifetime = Duration::from_millis(db.max_lifetime_ms);
    let dek_ttl = Duration::from_secs(config.storage.dek_cache_ttl_seconds);
    let listen_url = db
        .listen_url
        .as_ref()
        .map(|value| value.expose_secret().to_owned());

    match role {
        StoreRole::App => {
            store_config.listen_database_url = listen_url;
            store_config.pool_mode = db.pool_mode;
            store_config.rls_pool_hooks = true;
            store_config.max_connections = db.max_connections;
            store_config.lock_connections = db.lock_connections;
            store_config.dek_cache_ttl = dek_ttl;
        }
        StoreRole::Background => {
            store_config.listen_database_url = listen_url;
            store_config.pool_mode = db.pool_mode;
            store_config.rls_pool_hooks = db.background_url.is_none();
            store_config.max_connections = db.effective_background_max_connections();
            store_config.lock_connections = 1;
            store_config.dek_cache_ttl = dek_ttl;
        }
        StoreRole::Migration => {
            store_config.pool_mode = ma_store::DatabasePoolMode::Direct;
            store_config.rls_pool_hooks = false;
            store_config.max_connections = 2;
            store_config.lock_connections = 1;
            store_config.dek_cache_ttl = Duration::ZERO;
        }
        StoreRole::DoctorProbe => {
            store_config.listen_database_url = listen_url;
            store_config.pool_mode = db.pool_mode;
            store_config.rls_pool_hooks = false;
            store_config.max_connections = 1;
            store_config.lock_connections = 1;
            store_config.dek_cache_ttl = Duration::ZERO;
        }
    }
    store_config
}

/// Validates and builds the configured [`Kms`] adapter.
pub fn build_kms(storage: &StorageConfig) -> Result<Arc<dyn Kms>, BackendConfigError> {
    match storage.kms_provider.as_str() {
        "local" => {
            let Some(master_key) = storage.kms_master_key.as_ref() else {
                return Err(BackendConfigError::MissingSettings {
                    backend: "local KMS",
                    env_vars: vec!["MA_KMS_MASTER_KEY"],
                });
            };
            Ok(Arc::new(LocalKms::new(master_key.expose_secret())))
        }
        "vault" => {
            let missing = storage.missing_kms_env_vars();
            if !missing.is_empty() {
                return Err(BackendConfigError::MissingSettings {
                    backend: "vault KMS",
                    env_vars: missing,
                });
            }
            let (Some(address), Some(token), Some(transit_key)) = (
                storage.vault_addr.clone(),
                storage.vault_token.clone(),
                storage.vault_transit_key.clone(),
            ) else {
                return Err(BackendConfigError::MissingSettings {
                    backend: "vault KMS",
                    env_vars: vec!["MA_VAULT_ADDR", "MA_VAULT_TOKEN", "MA_VAULT_TRANSIT_KEY"],
                });
            };
            Ok(Arc::new(VaultTransitKms::new(VaultTransitConfig {
                address,
                token,
                transit_key,
                namespace: storage.vault_namespace.clone(),
            })?))
        }
        other => Err(BackendConfigError::UnsupportedBackend {
            kind: "KMS provider",
            value: other.to_owned(),
        }),
    }
}

/// Validates and builds the configured [`BlobStore`] adapter.
pub fn build_blob_store(storage: &StorageConfig) -> Result<Arc<dyn BlobStore>, BackendConfigError> {
    match storage.blob_backend.as_str() {
        "local" => Ok(Arc::new(LocalBlobStore::new(storage.blob_dir.clone()))),
        "s3" => {
            let missing = storage.missing_blob_env_vars();
            if !missing.is_empty() {
                return Err(BackendConfigError::MissingSettings {
                    backend: "s3 blob backend",
                    env_vars: missing,
                });
            }
            let (Some(endpoint), Some(bucket), Some(access_key_id), Some(secret_access_key)) = (
                storage.s3_endpoint.clone(),
                storage.s3_bucket.clone(),
                storage.s3_access_key_id.clone(),
                storage.s3_secret_access_key.clone(),
            ) else {
                return Err(BackendConfigError::MissingSettings {
                    backend: "s3 blob backend",
                    env_vars: vec![
                        "MA_S3_ENDPOINT",
                        "MA_S3_BUCKET",
                        "MA_S3_ACCESS_KEY_ID",
                        "MA_S3_SECRET_ACCESS_KEY",
                    ],
                });
            };
            Ok(Arc::new(S3BlobStore::new(S3Config {
                endpoint,
                bucket,
                region: storage.s3_region.clone(),
                access_key_id,
                secret_access_key,
            })?))
        }
        other => Err(BackendConfigError::UnsupportedBackend {
            kind: "blob backend",
            value: other.to_owned(),
        }),
    }
}

/// Validates and builds the optional [`OidcVerifier`] from configuration.
pub fn build_oidc_verifier(
    config: &Config,
) -> Result<Option<Arc<OidcVerifier>>, BackendConfigError> {
    match &config.http.oidc {
        Some(oidc) => OidcVerifier::new(oidc.clone())
            .map(|verifier| Some(Arc::new(verifier)))
            .map_err(|error| BackendConfigError::OidcInit(error.to_string())),
        None => Ok(None),
    }
}

/// Validates runtime configuration and assembles [`AppState`] in a single pass.
pub fn build_app_state(
    config: &Config,
    store: Store,
    harnesses: Arc<HarnessRegistry>,
) -> Result<AppState, BackendConfigError> {
    config.validate_runtime()?;
    let kms = build_kms(&config.storage)?;
    let blob = build_blob_store(&config.storage)?;
    let session_fanout = Arc::new(SessionEventFanout::new(store.clone()));
    let models = Arc::new(ma_provider::ModelsClient::new(config.provider_config()));
    Ok(AppState {
        store,
        blob,
        kms,
        max_body_bytes: config.http.max_body_bytes,
        request_body_timeout: Duration::from_secs(config.http.request_body_timeout_seconds),
        enrollment_base_url: config.http.enrollment_base_url.clone(),
        session_fanout,
        models,
        auth_limiter: Arc::new(PreAuthLimiter::new(
            config.http.auth_rate_limit_per_minute,
            config.http.auth_max_concurrent,
        )),
        oidc_issuer: config.http.oidc.as_ref().map(|oidc| oidc.issuer.clone()),
        oauth_runtime: OAuthRuntimeConfig::new(
            config.http.is_production(),
            config.mcp.allowed_hosts.clone(),
            Duration::from_secs(config.harness.model_timeout_seconds.max(1)),
        ),
        harnesses,
        runtime_settings_defaults: RuntimeSettings::from_config(config),
        isolation_guard: Arc::new(IsolationGuard::matched(
            config.http.isolation_profile,
            Instant::now(),
        )),
        worker_launch: config.worker_launch.clone(),
        extensions: config.extensions.clone(),
    })
}

/// Assembles [`HarnessRuntime`] from the server configuration, background store,
/// model resolver, and shared [`AppState`] adapters.
pub fn build_harness_runtime(
    config: &Config,
    background_store: &Store,
    resolver: Arc<dyn ModelRouteResolver>,
    state: &AppState,
) -> Result<HarnessRuntime, BackendConfigError> {
    let web = WebRuntime::from_config(config)
        .map_err(|error| BackendConfigError::WebRuntime(error.to_string()))?;
    let mcp = McpRuntime::new(
        background_store.clone(),
        Arc::clone(&state.kms),
        config.http.is_production(),
        config.mcp.allowed_hosts.clone(),
        Duration::from_secs(config.harness.model_timeout_seconds.max(1)),
    )
    .with_discovery_limits(config.mcp.discovery.limits())
    .with_discovery_cache_config(config.mcp.discovery.cache_config())
    .with_exposure_config(config.mcp.exposure.clone());

    Ok(HarnessRuntime::new(
        background_store.clone(),
        resolver,
        format!("ma-server-{}", uuid::Uuid::now_v7().simple()),
        config.harness.lease_ttl_seconds,
        config.harness.max_model_attempts,
        config.harness.model_timeout_seconds,
    )
    .with_registry(Arc::clone(&state.harnesses))
    .with_preview_store(state.store.clone())
    .with_session_fanout(Arc::clone(&state.session_fanout))
    .with_thinking_content_policy(config.thinking_content_policy())
    .with_blob(Arc::clone(&state.blob))
    .with_mcp(Arc::new(mcp))
    .with_web(Arc::new(web))
    .with_multiagent_quota(config.multiagent.quota()))
}
