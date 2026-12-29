// SPDX-License-Identifier: Apache-2.0

//! Typed runtime configuration organized by vertical subsystem modules.
//!
//! Each subsystem owns its environment/file constants, typed struct, secret
//! redaction (`Debug`), schema metadata, parsing, runtime validation, and
//! `config check` row rendering.

use thiserror::Error;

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

/// Process configuration for `ma-server`, composed from vertical subsystem configs.
// `SecretString` has no `PartialEq`, mirroring `ma-worker`'s config.
#[derive(Debug, Clone)]
pub struct Config {
    /// HTTP listener, public URLs, deployment/isolation profiles, OIDC, and pre-auth limits.
    pub http: HttpConfig,
    /// Postgres connection URLs, pool topology/timeouts, migrations, and retention cadence.
    pub database: DatabaseConfig,
    /// KMS provider, DEK cache, and local/S3 blob storage settings.
    pub storage: StorageConfig,
    /// Model provider routing, profile catalog, and legacy Anthropic settings.
    pub providers: ProvidersConfig,
    /// Harness execution, thinking-content defaults, and ACP drivers.
    pub harness: HarnessConfig,
    /// MCP allowlist, bounded discovery limits, and deferred exposure policy.
    pub mcp: McpConfig,
    /// Server-side `web_fetch`/`web_search` configuration.
    pub web: WebConfig,
    /// Multiagent coordinator thread quota configuration (ADR 0045).
    pub multiagent: MultiagentConfig,
    /// Structured logging, metrics authentication, and OpenTelemetry export settings.
    pub observability: ObservabilityConfig,
    /// Environment worker auto-launch settings (ADR 0067).
    pub worker_launch: WorkerLaunchConfig,
    /// Opt-in Runtide extension feature switches.
    pub extensions: ExtensionsConfig,
}

impl Config {
    /// Returns the connection string used by background workers.
    #[must_use]
    pub fn background_database_url(&self) -> &secrecy::SecretString {
        self.database.background_url()
    }

    /// Returns the connection string used by migrations and constraint checks.
    #[must_use]
    pub fn migration_database_url(&self) -> &secrecy::SecretString {
        self.database.migration_url()
    }

    /// Returns the thinking-content extension policy snapshot for new attempts.
    #[must_use]
    pub const fn thinking_content_policy(&self) -> ma_harness::ThinkingContentPolicy {
        self.harness.thinking_content_policy()
    }

    /// Builds the shared provider configuration for inference routing and Models API clients.
    #[must_use]
    pub fn provider_config(&self) -> ma_provider::ProviderConfig {
        self.providers.provider_config()
    }
}

mod acp;
mod check;
mod database;
mod env;
mod extensions;
mod file;
mod harness;
mod http;
mod http_transport;
mod limits;
mod load;
mod mcp;
mod multiagent;
mod observability;
mod providers;
mod schema;
mod storage;
#[cfg(test)]
mod tests;
mod validate;
mod web;
mod worker_launch;
mod worker_launch_credentials;
mod worker_launch_meta;

pub use acp::{AcpHarnessConfig, AcpHarnessTransportConfig};
pub use check::{config_error_remediation, render_config_error, render_config_report};
pub use database::DatabaseConfig;
pub use env::validate_public_url;
pub use env::{admin_cli_defaults, log_format_from_env};
pub use extensions::ExtensionsConfig;
pub use harness::HarnessConfig;
pub(crate) use harness::{
    DEFAULT_HARNESS_MAX_MODEL_ATTEMPTS, DEFAULT_HARNESS_MODEL_TIMEOUT_SECONDS,
    DEFAULT_THINKING_CONTENT_MAX_BYTES,
};
pub use http::{HttpConfig, OidcConfig};
pub(crate) use http_transport::DEFAULT_HTTP_REQUEST_BODY_TIMEOUT_SECONDS;
pub(crate) use limits::*;
pub use load::{LoadedConfig, ValueSource, log_format_from_env_and_file};
pub(crate) use mcp::{DEFAULT_MCP_MAX_EAGER_CATALOG_BYTES, DEFAULT_MCP_MAX_EAGER_TOOLS};
pub use mcp::{McpConfig, McpDiscoveryConfig, McpExposureConfig, McpLoadMode, McpServerPolicy};
pub use multiagent::MultiagentConfig;
pub(crate) use multiagent::{
    DEFAULT_MULTIAGENT_MAX_CONCURRENT_THREADS, DEFAULT_MULTIAGENT_MAX_THREADS_PER_SESSION,
};
pub use observability::{LogFormat, ObservabilityConfig};
pub use providers::ProvidersConfig;
pub use storage::StorageConfig;
pub use web::WebConfig;
pub(crate) use web::{
    DEFAULT_WEB_FETCH_MAX_BYTES, DEFAULT_WEB_FETCH_MAX_REDIRECTS, DEFAULT_WEB_TIMEOUT_SECONDS,
};
pub use worker_launch::WorkerLaunchConfig;
