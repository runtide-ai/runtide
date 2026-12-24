// SPDX-License-Identifier: Apache-2.0

//! Typed runtime configuration loaded from environment variables.

use std::fmt;
use std::net::SocketAddr;

use secrecy::SecretString;
use thiserror::Error;

const DEFAULT_BIND_ADDR: &str = "127.0.0.1:8080";
const DEFAULT_SERVER_BASE_URL: &str = "http://127.0.0.1:8080";
const DEFAULT_LOCK_CONNECTIONS: u32 = ma_store::DEFAULT_LOCK_CONNECTIONS;
const DEFAULT_MAX_CONNECTIONS: u32 = ma_store::DEFAULT_MAX_CONNECTIONS;
const DEFAULT_DATABASE_ACQUIRE_TIMEOUT_MS: u64 = ma_store::DEFAULT_ACQUIRE_TIMEOUT_MS;
const DEFAULT_MAX_BODY_BYTES: usize = 10 * 1024 * 1024;
const DEFAULT_BLOB_BACKEND: &str = "local";
const DEFAULT_BLOB_DIR: &str = "./data/blobs";
const DEFAULT_S3_REGION: &str = "us-east-1";
const ENV_DATABASE_URL: &str = "MA_DATABASE_URL";
const ENV_DATABASE_BACKGROUND_URL: &str = "MA_DATABASE_BACKGROUND_URL";
const ENV_DATABASE_MIGRATE_URL: &str = "MA_DATABASE_MIGRATE_URL";
const ENV_DATABASE_LISTEN_URL: &str = "MA_DATABASE_LISTEN_URL";
const ENV_DATABASE_POOL_MODE: &str = "MA_DATABASE_POOL_MODE";
const ENV_RETENTION_INTERVAL_SECONDS: &str = "MA_RETENTION_INTERVAL_SECONDS";
const ENV_BIND_ADDR: &str = "MA_BIND_ADDR";
const ENV_AUTO_MIGRATE: &str = "MA_AUTO_MIGRATE";
const ENV_LOCK_CONNECTIONS: &str = "MA_IDEMPOTENCY_LOCK_CONNECTIONS";
const ENV_MAX_CONNECTIONS: &str = "MA_DATABASE_MAX_CONNECTIONS";
const ENV_DATABASE_ACQUIRE_TIMEOUT_MS: &str = "MA_DATABASE_ACQUIRE_TIMEOUT_MS";
const ENV_DATABASE_STATEMENT_TIMEOUT_MS: &str = "MA_DATABASE_STATEMENT_TIMEOUT_MS";
const ENV_DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS: &str =
    "MA_DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS";
const ENV_DATABASE_MAX_LIFETIME_MS: &str = "MA_DATABASE_MAX_LIFETIME_MS";
const ENV_MAX_BODY_BYTES: &str = "MA_MAX_BODY_BYTES";
const ENV_KMS_PROVIDER: &str = "MA_KMS_PROVIDER";
const ENV_KMS_MASTER_KEY: &str = "MA_KMS_MASTER_KEY";
const ENV_VAULT_ADDR: &str = "MA_VAULT_ADDR";
const ENV_VAULT_TOKEN: &str = "MA_VAULT_TOKEN";
const ENV_VAULT_TRANSIT_KEY: &str = "MA_VAULT_TRANSIT_KEY";
const ENV_VAULT_NAMESPACE: &str = "MA_VAULT_NAMESPACE";
const ENV_DEK_CACHE_TTL_SECONDS: &str = "MA_DEK_CACHE_TTL_SECONDS";
const ENV_DEPLOYMENT_PROFILE: &str = "MA_DEPLOYMENT_PROFILE";
const ENV_BLOB_BACKEND: &str = "MA_BLOB_BACKEND";
const ENV_BLOB_DIR: &str = "MA_BLOB_DIR";
const ENV_S3_ENDPOINT: &str = "MA_S3_ENDPOINT";
const ENV_S3_BUCKET: &str = "MA_S3_BUCKET";
const ENV_S3_REGION: &str = "MA_S3_REGION";
const ENV_S3_ACCESS_KEY_ID: &str = "MA_S3_ACCESS_KEY_ID";
const ENV_S3_SECRET_ACCESS_KEY: &str = "MA_S3_SECRET_ACCESS_KEY";
const ENV_SERVER_BASE_URL: &str = "MA_SERVER_BASE_URL";
const ENV_ENROLLMENT_BASE_URL: &str = "MA_ENROLLMENT_BASE_URL";
const ENV_CLI_BASE_URL: &str = "MA_BASE_URL";
const ENV_CLI_API_KEY: &str = "MA_API_KEY";
const ENV_ANTHROPIC_BASE_URL: &str = "ANTHROPIC_BASE_URL";
const ENV_ANTHROPIC_API_KEY: &str = "ANTHROPIC_API_KEY";
const ENV_MODEL_PROVIDER: &str = "MA_MODEL_PROVIDER";
const ENV_MODEL_PROVIDERS_JSON: &str = "MA_MODEL_PROVIDERS_JSON";
const ENV_MA_ANTHROPIC_API_KEY: &str = "MA_ANTHROPIC_API_KEY";
const ENV_MA_ANTHROPIC_BASE_URL: &str = "MA_ANTHROPIC_BASE_URL";
const ENV_HARNESS_LEASE_TTL_SECONDS: &str = "MA_HARNESS_LEASE_TTL_SECONDS";
const ENV_HARNESS_MAX_MODEL_ATTEMPTS: &str = "MA_HARNESS_MAX_MODEL_ATTEMPTS";
const ENV_HARNESS_MODEL_TIMEOUT_SECONDS: &str = "MA_HARNESS_MODEL_TIMEOUT_SECONDS";
const ENV_HARNESS_CONCURRENCY: &str = "MA_HARNESS_CONCURRENCY";
const ENV_THINKING_CONTENT_ENABLED: &str = "MA_THINKING_CONTENT_ENABLED";
const ENV_THINKING_CONTENT_MAX_BYTES: &str = "MA_THINKING_CONTENT_MAX_BYTES";
const ENV_MCP_ALLOWED_HOSTS: &str = "MA_MCP_ALLOWED_HOSTS";
const ENV_MCP_DISCOVERY_TIMEOUT_SECONDS: &str = "MA_MCP_DISCOVERY_TIMEOUT_SECONDS";
const ENV_MCP_MAX_LIST_PAGES: &str = "MA_MCP_MAX_LIST_PAGES";
const ENV_MCP_MAX_TOOLS: &str = "MA_MCP_MAX_TOOLS";
const ENV_MCP_MAX_CURSOR_BYTES: &str = "MA_MCP_MAX_CURSOR_BYTES";
const ENV_MCP_MAX_TOOL_NAME_BYTES: &str = "MA_MCP_MAX_TOOL_NAME_BYTES";
const ENV_MCP_MAX_TOOL_SCHEMA_BYTES: &str = "MA_MCP_MAX_TOOL_SCHEMA_BYTES";
const ENV_MCP_MAX_CATALOG_BYTES: &str = "MA_MCP_MAX_CATALOG_BYTES";
const ENV_MCP_MAX_PAGE_RESPONSE_BYTES: &str = "MA_MCP_MAX_PAGE_RESPONSE_BYTES";
const ENV_MCP_MAX_DESCRIPTION_CHARS: &str = "MA_MCP_MAX_DESCRIPTION_CHARS";
const ENV_MCP_LIST_CACHE_TTL_SECONDS: &str = "MA_MCP_LIST_CACHE_TTL_SECONDS";
const ENV_MCP_LIST_CACHE_MAX_BYTES: &str = "MA_MCP_LIST_CACHE_MAX_BYTES";
const ENV_MCP_LIST_CACHE_MAX_ENTRIES: &str = "MA_MCP_LIST_CACHE_MAX_ENTRIES";
const DEFAULT_MCP_LOAD_MODE: &str = "auto";
pub(crate) const DEFAULT_MCP_MAX_EAGER_TOOLS: usize = 24;
pub(crate) const DEFAULT_MCP_MAX_EAGER_CATALOG_BYTES: usize = 32_768;
const ENV_MCP_LOAD_MODE: &str = "MA_MCP_LOAD_MODE";
const ENV_MCP_MAX_EAGER_TOOLS: &str = "MA_MCP_MAX_EAGER_TOOLS";
const ENV_MCP_MAX_EAGER_CATALOG_BYTES: &str = "MA_MCP_MAX_EAGER_CATALOG_BYTES";
const ENV_MCP_SERVER_POLICIES_JSON: &str = "MA_MCP_SERVER_POLICIES_JSON";
const ENV_OIDC_ISSUER: &str = "MA_OIDC_ISSUER";
const ENV_OIDC_AUDIENCE: &str = "MA_OIDC_AUDIENCE";
const ENV_OIDC_JWKS_URI: &str = "MA_OIDC_JWKS_URI";
const ENV_OIDC_WORKSPACE_CLAIM: &str = "MA_OIDC_WORKSPACE_CLAIM";
const ENV_OIDC_ROLES_CLAIM: &str = "MA_OIDC_ROLES_CLAIM";
const ENV_OIDC_SUBJECT_CLAIM: &str = "MA_OIDC_SUBJECT_CLAIM";
const ENV_LOG_FORMAT: &str = "MA_LOG_FORMAT";
const ENV_METRICS_TOKEN: &str = "MA_METRICS_TOKEN";
const ENV_OTEL_EXPORTER_OTLP_ENDPOINT: &str = "MA_OTEL_EXPORTER_OTLP_ENDPOINT";
const ENV_OTEL_SERVICE_NAME: &str = "MA_OTEL_SERVICE_NAME";
const ENV_OTEL_SAMPLE_RATE: &str = "MA_OTEL_SAMPLE_RATE";
const ENV_AUTH_RATE_LIMIT_PER_MINUTE: &str = "MA_AUTH_RATE_LIMIT_PER_MINUTE";
const ENV_AUTH_MAX_CONCURRENT: &str = "MA_AUTH_MAX_CONCURRENT";
const ENV_ACP_HARNESSES_JSON: &str = "MA_ACP_HARNESSES_JSON";
const ENV_ACP_ALLOW_STDIO_IN_PRODUCTION: &str = "MA_ACP_ALLOW_STDIO_IN_PRODUCTION";
const ENV_WEB_ALLOWED_HOSTS: &str = "MA_WEB_ALLOWED_HOSTS";
const ENV_WEB_TIMEOUT_SECONDS: &str = "MA_WEB_TIMEOUT_SECONDS";
const ENV_WEB_FETCH_MAX_BYTES: &str = "MA_WEB_FETCH_MAX_BYTES";
const ENV_WEB_FETCH_MAX_REDIRECTS: &str = "MA_WEB_FETCH_MAX_REDIRECTS";
const ENV_WEB_SEARCH_ENDPOINT: &str = "MA_WEB_SEARCH_ENDPOINT";
const ENV_WEB_SEARCH_API_KEY: &str = "MA_WEB_SEARCH_API_KEY";
const ENV_MULTIAGENT_MAX_CONCURRENT_THREADS: &str = "MA_MULTIAGENT_MAX_CONCURRENT_THREADS";
const ENV_MULTIAGENT_MAX_THREADS_PER_SESSION: &str = "MA_MULTIAGENT_MAX_THREADS_PER_SESSION";
const DEFAULT_KMS_PROVIDER: &str = "local";
const DEFAULT_DEK_CACHE_TTL_SECONDS: u64 = ma_store::DEFAULT_DEK_CACHE_TTL_SECONDS;
const DEFAULT_MODEL_PROVIDER: &str = "anthropic";
const DEFAULT_ANTHROPIC_BASE_URL: &str = "https://api.anthropic.com";
const DEFAULT_HARNESS_LEASE_TTL_SECONDS: i64 = 30;
const MIN_HARNESS_LEASE_TTL_SECONDS: i64 = 3;
pub(crate) const DEFAULT_HARNESS_MAX_MODEL_ATTEMPTS: u32 = 3;
pub(crate) const DEFAULT_HARNESS_MODEL_TIMEOUT_SECONDS: u64 = 300;
const DEFAULT_HARNESS_CONCURRENCY: u32 = 4;
pub(crate) const DEFAULT_THINKING_CONTENT_MAX_BYTES: usize =
    ma_harness::ThinkingContentPolicy::DEFAULT_MAX_BYTES;
const DEFAULT_RETENTION_INTERVAL_SECONDS: u64 = 300;
const DEFAULT_OIDC_WORKSPACE_CLAIM: &str = "workspace_id";
const DEFAULT_OIDC_ROLES_CLAIM: &str = "roles";
const DEFAULT_OIDC_SUBJECT_CLAIM: &str = "sub";
const DEFAULT_OTEL_SERVICE_NAME: &str = "ma-server";
const DEFAULT_OTEL_SAMPLE_RATE: f64 = 1.0;
const DEFAULT_AUTH_RATE_LIMIT_PER_MINUTE: u32 = 600;
const DEFAULT_AUTH_MAX_CONCURRENT: u32 = 128;
pub(crate) const DEFAULT_WEB_TIMEOUT_SECONDS: u64 = 30;
pub(crate) const DEFAULT_WEB_FETCH_MAX_BYTES: usize = 1024 * 1024;
pub(crate) const DEFAULT_WEB_FETCH_MAX_REDIRECTS: usize = 3;
pub(crate) const DEFAULT_MULTIAGENT_MAX_CONCURRENT_THREADS: u32 = 8;
pub(crate) const DEFAULT_MULTIAGENT_MAX_THREADS_PER_SESSION: u32 = 64;
const DEFAULT_MCP_DISCOVERY_TIMEOUT_SECONDS: u64 =
    ma_harness::mcp::DEFAULT_MCP_DISCOVERY_TIMEOUT_SECONDS;
const DEFAULT_MCP_MAX_LIST_PAGES: usize = ma_harness::mcp::DEFAULT_MCP_MAX_LIST_PAGES;
const DEFAULT_MCP_MAX_TOOLS: usize = ma_harness::mcp::DEFAULT_MCP_MAX_TOOLS;
const DEFAULT_MCP_MAX_CURSOR_BYTES: usize = ma_harness::mcp::DEFAULT_MCP_MAX_CURSOR_BYTES;
const DEFAULT_MCP_MAX_TOOL_NAME_BYTES: usize = ma_harness::mcp::DEFAULT_MCP_MAX_TOOL_NAME_BYTES;
const DEFAULT_MCP_MAX_TOOL_SCHEMA_BYTES: usize = ma_harness::mcp::DEFAULT_MCP_MAX_TOOL_SCHEMA_BYTES;
const DEFAULT_MCP_MAX_CATALOG_BYTES: usize = ma_harness::mcp::DEFAULT_MCP_MAX_CATALOG_BYTES;
const DEFAULT_MCP_MAX_PAGE_RESPONSE_BYTES: usize =
    ma_harness::mcp::DEFAULT_MCP_MAX_PAGE_RESPONSE_BYTES;
const DEFAULT_MCP_MAX_DESCRIPTION_CHARS: usize = ma_harness::mcp::DEFAULT_MCP_MAX_DESCRIPTION_CHARS;
const DEFAULT_MCP_LIST_CACHE_TTL_SECONDS: u64 =
    crate::harness::mcp_cache::DEFAULT_DISCOVERY_CACHE_TTL_SECONDS;
const DEFAULT_MCP_LIST_CACHE_MAX_BYTES: usize =
    crate::harness::mcp_cache::DEFAULT_DISCOVERY_CACHE_MAX_BYTES;
const DEFAULT_MCP_LIST_CACHE_MAX_ENTRIES: usize =
    crate::harness::mcp_cache::DEFAULT_DISCOVERY_CACHE_MAX_ENTRIES;

/// Log output format selected by `MA_LOG_FORMAT`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum LogFormat {
    /// Human-readable text output (default).
    #[default]
    Text,
    /// One structured JSON object per log line.
    Json,
}

impl LogFormat {
    /// Parses `text` or `json`.
    pub fn parse(value: &str) -> Result<Self, ConfigError> {
        match value.trim() {
            "text" => Ok(Self::Text),
            "json" => Ok(Self::Json),
            other => Err(ConfigError::Invalid {
                name: ENV_LOG_FORMAT,
                reason: format!("expected text or json, got {other:?}"),
            }),
        }
    }

    /// Returns the configuration spelling of this format.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Text => "text",
            Self::Json => "json",
        }
    }
}
/// Errors returned while loading [`Config`].
#[derive(Debug, Error, PartialEq, Eq)]
pub enum ConfigError {
    /// A required environment variable is absent or empty.
    #[error("missing required environment variable {0}")]
    Missing(&'static str),
    /// An environment variable is present but invalid.
    #[error("invalid value for {name}: {reason}")]
    Invalid {
        /// Variable name.
        name: &'static str,
        /// Why the value was rejected.
        reason: String,
    },
    /// The configuration file is unreadable, malformed, or has an invalid value.
    #[error("invalid configuration file {path}: {reason}")]
    ConfigFile {
        /// Path of the configuration file.
        path: String,
        /// Why the file was rejected (never includes secret values).
        reason: String,
    },
}

/// Generic OIDC/JWT bearer authentication configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OidcConfig {
    /// Expected token issuer (`iss`).
    pub issuer: String,
    /// Expected token audience (`aud`).
    pub audience: String,
    /// JWKS document URL used to fetch RS256 signing keys.
    pub jwks_uri: String,
    /// Claim name carrying the workspace identifier.
    pub workspace_claim: String,
    /// Claim name carrying role names; OIDC role claims never grant Workspace
    /// roles (membership `principal_roles` is authoritative).
    pub roles_claim: String,
    /// Claim name carrying the external subject.
    pub subject_claim: String,
}

/// Process configuration for `ma-server`.
// `SecretString` has no `PartialEq`, mirroring `ma-worker`'s config.
#[derive(Clone)]
pub struct Config {
    /// Address the HTTP listener binds to.
    pub bind_addr: SocketAddr,
    /// Public base URL used to build absolute server URLs such as enrollment links.
    pub server_base_url: String,
    /// Environment variable that supplied `server_base_url` (canonical name for the default).
    pub server_base_url_env: &'static str,
    /// Effective public base URL used to build user-profile enrollment links.
    pub enrollment_base_url: String,
    /// Environment variable that supplied `enrollment_base_url`.
    pub enrollment_base_url_env: &'static str,
    /// Postgres connection string.
    pub database_url: SecretString,
    /// Optional Postgres connection string for background workers; falls back
    /// to `database_url` when unset (required in production).
    pub database_background_url: Option<SecretString>,
    /// Optional privileged schema-owner connection string for migrations and
    /// constraint validation; falls back to `database_url` when unset.
    pub database_migrate_url: Option<SecretString>,
    /// Optional direct Postgres connection string dedicated to `LISTEN`/`NOTIFY`
    /// connections; required when `database_pool_mode` is `TransactionPooler`.
    pub database_listen_url: Option<SecretString>,
    /// Database pool topology mode (`direct` or `transaction_pooler`).
    pub database_pool_mode: ma_store::DatabasePoolMode,
    /// Interval in seconds between retention sweep runs.
    pub retention_interval_seconds: u64,
    /// Whether the server applies pending migrations at startup.
    pub auto_migrate: bool,
    /// Maximum handler pool connections.
    pub max_connections: u32,
    /// Size of the separate idempotency advisory-lock pool.
    pub lock_connections: u32,
    /// Time to wait for a database connection from either pool, in milliseconds.
    pub database_acquire_timeout_ms: u64,
    /// Per-statement Postgres timeout for both pools, in milliseconds (`1..=3600000`).
    pub database_statement_timeout_ms: u64,
    /// Idle-in-transaction session timeout for both pools, in milliseconds (`1..=3600000`).
    pub database_idle_in_transaction_session_timeout_ms: u64,
    /// Maximum lifetime of pooled Postgres connections, in milliseconds (`1..=86400000`).
    pub database_max_lifetime_ms: u64,
    /// Maximum request body size in bytes.
    pub max_body_bytes: usize,
    /// KMS provider: `local` or `vault`.
    pub kms_provider: String,
    /// Master secret for the development KMS implementation.
    pub kms_master_key: Option<SecretString>,
    /// HashiCorp Vault base URL for the Transit KMS adapter.
    pub vault_addr: Option<String>,
    /// HashiCorp Vault token for the Transit KMS adapter.
    pub vault_token: Option<SecretString>,
    /// HashiCorp Vault Transit key name.
    pub vault_transit_key: Option<String>,
    /// Optional HashiCorp Vault namespace.
    pub vault_namespace: Option<String>,
    /// TTL in seconds for the in-process zeroizing DEK cache (`0` disables caching).
    pub dek_cache_ttl_seconds: u64,
    /// Deployment profile: `production` or `development`.
    pub deployment_profile: String,
    /// Blob backend: `local` or `s3`.
    pub blob_backend: String,
    /// Local blob directory.
    pub blob_dir: String,
    /// S3-compatible endpoint.
    pub s3_endpoint: Option<String>,
    /// S3 bucket.
    pub s3_bucket: Option<String>,
    /// S3 region.
    pub s3_region: String,
    /// S3 access key id.
    pub s3_access_key_id: Option<String>,
    /// S3 secret access key.
    pub s3_secret_access_key: Option<SecretString>,
    /// Default model provider id.
    pub model_provider: String,
    /// Effective model provider profiles (ADR 0057).
    pub model_providers: Vec<ma_provider::ModelProviderProfile>,
    /// Whether `model_providers` came from explicit `MA_MODEL_PROVIDERS_JSON`.
    pub model_providers_explicit: bool,
    /// Anthropic API key (server-side only).
    pub anthropic_api_key: Option<SecretString>,
    /// Anthropic Messages base URL.
    pub anthropic_base_url: String,
    /// Environment variable that supplied `anthropic_base_url`.
    pub anthropic_base_url_env: &'static str,
    /// Harness lease TTL in seconds.
    pub harness_lease_ttl_seconds: i64,
    /// Maximum model attempts per step.
    pub harness_max_model_attempts: u32,
    /// Per-attempt model timeout in seconds.
    pub harness_model_timeout_seconds: u64,
    /// Number of concurrent harness run workers.
    pub harness_concurrency: u32,
    /// Deployment-default enablement for the opt-in `runtide.thinking` extension (ADR 0059).
    ///
    /// Workspaces may override enablement at runtime through the Runtide extension API.
    pub thinking_content_enabled: bool,
    /// Maximum UTF-8 bytes per readable thinking block (1024..=1048576).
    pub thinking_content_max_bytes: usize,
    /// Explicitly allowlisted MCP hostnames in production.
    pub mcp_allowed_hosts: Vec<String>,
    /// Bounded MCP discovery limits (ADR 0053 Phase 1).
    pub mcp_discovery: McpDiscoveryConfig,
    /// Deferred MCP exposure mode and per-server overrides (ADR 0053 Phase 3).
    pub mcp_exposure: McpExposureConfig,
    /// Generic OIDC bearer authentication settings; `None` disables OIDC.
    pub oidc: Option<OidcConfig>,
    /// Log output format (`MA_LOG_FORMAT`).
    pub log_format: LogFormat,
    /// Optional bearer token protecting `/metrics` (`MA_METRICS_TOKEN`).
    pub metrics_token: Option<SecretString>,
    /// Optional OTLP/HTTP traces endpoint (`MA_OTEL_EXPORTER_OTLP_ENDPOINT`).
    pub otel_exporter_otlp_endpoint: Option<String>,
    /// Service name attached to exported spans (`MA_OTEL_SERVICE_NAME`).
    pub otel_service_name: String,
    /// Fraction of requests sampled for traces, 0.0..=1.0 (`MA_OTEL_SAMPLE_RATE`).
    pub otel_sample_rate: f64,
    /// Per-client pre-auth request budget per minute (`MA_AUTH_RATE_LIMIT_PER_MINUTE`).
    pub auth_rate_limit_per_minute: u32,
    /// Global concurrent pre-auth attempts (`MA_AUTH_MAX_CONCURRENT`).
    pub auth_max_concurrent: u32,
    /// Configured external ACP Lane A harness drivers (`MA_ACP_HARNESSES_JSON`).
    pub acp_harnesses: Vec<AcpHarnessConfig>,
    /// Explicit operator confirmation allowing stdio ACP drivers in production.
    pub acp_allow_stdio_in_production: bool,
    /// Server-side `web_fetch`/`web_search` configuration.
    pub web: WebConfig,
    /// Multiagent coordinator thread quota configuration (ADR 0045).
    pub multiagent: MultiagentConfig,
}

fn redacted<T>(value: &Option<T>) -> Option<&'static str> {
    value.as_ref().map(|_| "<redacted>")
}

impl fmt::Debug for Config {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Config")
            .field("bind_addr", &self.bind_addr)
            .field("server_base_url", &self.server_base_url)
            .field("enrollment_base_url", &self.enrollment_base_url)
            .field("database_url", &"<redacted>")
            .field(
                "database_background_url",
                &redacted(&self.database_background_url),
            )
            .field(
                "database_migrate_url",
                &redacted(&self.database_migrate_url),
            )
            .field("database_listen_url", &redacted(&self.database_listen_url))
            .field("database_pool_mode", &self.database_pool_mode)
            .field(
                "retention_interval_seconds",
                &self.retention_interval_seconds,
            )
            .field("auto_migrate", &self.auto_migrate)
            .field("max_connections", &self.max_connections)
            .field("lock_connections", &self.lock_connections)
            .field(
                "database_acquire_timeout_ms",
                &self.database_acquire_timeout_ms,
            )
            .field(
                "database_statement_timeout_ms",
                &self.database_statement_timeout_ms,
            )
            .field(
                "database_idle_in_transaction_session_timeout_ms",
                &self.database_idle_in_transaction_session_timeout_ms,
            )
            .field("database_max_lifetime_ms", &self.database_max_lifetime_ms)
            .field("max_body_bytes", &self.max_body_bytes)
            .field("kms_provider", &self.kms_provider)
            .field("kms_master_key", &redacted(&self.kms_master_key))
            .field("vault_addr", &self.vault_addr)
            .field("vault_token", &redacted(&self.vault_token))
            .field("vault_transit_key", &self.vault_transit_key)
            .field("vault_namespace", &self.vault_namespace)
            .field("dek_cache_ttl_seconds", &self.dek_cache_ttl_seconds)
            .field("deployment_profile", &self.deployment_profile)
            .field("blob_backend", &self.blob_backend)
            .field("blob_dir", &self.blob_dir)
            .field("s3_endpoint", &self.s3_endpoint)
            .field("s3_bucket", &self.s3_bucket)
            .field("s3_region", &self.s3_region)
            .field("s3_access_key_id", &redacted(&self.s3_access_key_id))
            .field(
                "s3_secret_access_key",
                &redacted(&self.s3_secret_access_key),
            )
            .field("model_provider", &self.model_provider)
            .field("model_providers", &self.model_providers)
            .field("model_providers_explicit", &self.model_providers_explicit)
            .field("anthropic_api_key", &redacted(&self.anthropic_api_key))
            .field("anthropic_base_url", &self.anthropic_base_url)
            .field("harness_lease_ttl_seconds", &self.harness_lease_ttl_seconds)
            .field(
                "harness_max_model_attempts",
                &self.harness_max_model_attempts,
            )
            .field(
                "harness_model_timeout_seconds",
                &self.harness_model_timeout_seconds,
            )
            .field("harness_concurrency", &self.harness_concurrency)
            .field("thinking_content_enabled", &self.thinking_content_enabled)
            .field(
                "thinking_content_max_bytes",
                &self.thinking_content_max_bytes,
            )
            .field("mcp_allowed_hosts", &self.mcp_allowed_hosts)
            .field("mcp_discovery", &self.mcp_discovery)
            .field("mcp_exposure", &self.mcp_exposure)
            .field("oidc", &self.oidc)
            .field("log_format", &self.log_format)
            .field("metrics_token", &redacted(&self.metrics_token))
            .field(
                "otel_exporter_otlp_endpoint",
                &self.otel_exporter_otlp_endpoint,
            )
            .field("otel_service_name", &self.otel_service_name)
            .field("otel_sample_rate", &self.otel_sample_rate)
            .field(
                "auth_rate_limit_per_minute",
                &self.auth_rate_limit_per_minute,
            )
            .field("auth_max_concurrent", &self.auth_max_concurrent)
            .field("acp_harnesses", &self.acp_harnesses)
            .field(
                "acp_allow_stdio_in_production",
                &self.acp_allow_stdio_in_production,
            )
            .field("web", &self.web)
            .field("multiagent", &self.multiagent)
            .finish()
    }
}

mod accessors;
mod acp;
mod check;
mod enrollment;
mod env;
mod file;
mod limits;
mod load;
mod mcp;
mod multiagent;
mod oidc;
mod providers;
mod schema;
#[cfg(test)]
mod tests;
mod thinking;
mod validate;
mod web;

pub use acp::{AcpHarnessConfig, AcpHarnessTransportConfig};
pub use check::{config_error_remediation, render_config_error, render_config_report};
pub(crate) use env::validate_public_url;
pub use env::{admin_cli_defaults, log_format_from_env};
pub(crate) use limits::*;
pub use load::{LoadedConfig, ValueSource, log_format_from_env_and_file};
pub use mcp::{McpDiscoveryConfig, McpExposureConfig, McpLoadMode, McpServerPolicy};
pub use multiagent::MultiagentConfig;
pub use web::WebConfig;
