// SPDX-License-Identifier: Apache-2.0

//! Typed harness execution, thinking-content extension, and ACP driver settings.

use super::ConfigError;
use super::acp::{self, AcpHarnessConfig, AcpHarnessTransportConfig};
use super::check::rows::{SettingRow, push_plain};
use super::env::{optional, parse_bool, parse_positive, parse_usize};
use super::limits::{
    MAX_HARNESS_MAX_MODEL_ATTEMPTS, MAX_HARNESS_MODEL_TIMEOUT_SECONDS,
    MAX_THINKING_CONTENT_MAX_BYTES, MIN_THINKING_CONTENT_MAX_BYTES, parse_bounded_positive,
};
use super::load::LoadedConfig;
use super::schema::{SettingSpec, plain};

pub(crate) const ENV_HARNESS_LEASE_TTL_SECONDS: &str = "MA_HARNESS_LEASE_TTL_SECONDS";
pub(crate) const ENV_HARNESS_MAX_MODEL_ATTEMPTS: &str = "MA_HARNESS_MAX_MODEL_ATTEMPTS";
pub(crate) const ENV_HARNESS_MODEL_TIMEOUT_SECONDS: &str = "MA_HARNESS_MODEL_TIMEOUT_SECONDS";
pub(crate) const ENV_HARNESS_CONCURRENCY: &str = "MA_HARNESS_CONCURRENCY";
pub(crate) const ENV_HARNESS_CLAIM_BATCH_SIZE: &str = "MA_HARNESS_CLAIM_BATCH_SIZE";
pub(crate) const ENV_THINKING_CONTENT_ENABLED: &str = "MA_THINKING_CONTENT_ENABLED";
pub(crate) const ENV_THINKING_CONTENT_MAX_BYTES: &str = "MA_THINKING_CONTENT_MAX_BYTES";
pub(crate) const ENV_ACP_HARNESSES_JSON: &str = "MA_ACP_HARNESSES_JSON";
pub(crate) const ENV_ACP_ALLOW_STDIO_IN_PRODUCTION: &str = "MA_ACP_ALLOW_STDIO_IN_PRODUCTION";

const DEFAULT_HARNESS_LEASE_TTL_SECONDS: i64 = 30;
const MIN_HARNESS_LEASE_TTL_SECONDS: i64 = 3;
pub(crate) const DEFAULT_HARNESS_MAX_MODEL_ATTEMPTS: u32 = 3;
pub(crate) const DEFAULT_HARNESS_MODEL_TIMEOUT_SECONDS: u64 = 300;
const DEFAULT_HARNESS_CONCURRENCY: u32 = 4;
pub(crate) const DEFAULT_HARNESS_CLAIM_BATCH_SIZE: u32 = 32;
pub(crate) const MAX_HARNESS_CLAIM_BATCH_SIZE: u32 = 256;
pub(crate) const DEFAULT_THINKING_CONTENT_MAX_BYTES: usize =
    ma_harness::ThinkingContentPolicy::DEFAULT_MAX_BYTES;

/// Harness execution, thinking-content defaults, and external ACP driver settings.
#[derive(Debug, Clone)]
pub struct HarnessConfig {
    /// Harness lease TTL in seconds.
    pub lease_ttl_seconds: i64,
    /// Maximum model attempts per step.
    pub max_model_attempts: u32,
    /// Per-attempt model timeout in seconds.
    pub model_timeout_seconds: u64,
    /// Number of concurrent harness run workers.
    pub concurrency: u32,
    /// Maximum runs claimed in one dispatcher batch (`1..=256`).
    pub claim_batch_size: u32,
    /// Deployment-default enablement for the opt-in `runtide.thinking` extension (ADR 0059).
    pub thinking_content_enabled: bool,
    /// Maximum UTF-8 bytes per readable thinking block (`1024..=1048576`).
    pub thinking_content_max_bytes: usize,
    /// Configured external ACP Lane A harness drivers (`MA_ACP_HARNESSES_JSON`).
    pub acp_harnesses: Vec<AcpHarnessConfig>,
    /// Explicit operator confirmation allowing stdio ACP drivers in production.
    pub acp_allow_stdio_in_production: bool,
}

impl Default for HarnessConfig {
    fn default() -> Self {
        Self {
            lease_ttl_seconds: DEFAULT_HARNESS_LEASE_TTL_SECONDS,
            max_model_attempts: DEFAULT_HARNESS_MAX_MODEL_ATTEMPTS,
            model_timeout_seconds: DEFAULT_HARNESS_MODEL_TIMEOUT_SECONDS,
            concurrency: DEFAULT_HARNESS_CONCURRENCY,
            claim_batch_size: DEFAULT_HARNESS_CLAIM_BATCH_SIZE,
            thinking_content_enabled: false,
            thinking_content_max_bytes: DEFAULT_THINKING_CONTENT_MAX_BYTES,
            acp_harnesses: Vec::new(),
            acp_allow_stdio_in_production: false,
        }
    }
}

impl HarnessConfig {
    /// Returns the thinking-content extension policy snapshot for new attempts.
    #[must_use]
    pub const fn thinking_content_policy(&self) -> ma_harness::ThinkingContentPolicy {
        ma_harness::ThinkingContentPolicy {
            enabled: self.thinking_content_enabled,
            max_bytes: self.thinking_content_max_bytes,
        }
    }

    pub(super) fn parse<F>(lookup: &F) -> Result<Self, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let lease_ttl_seconds = parse_positive::<i64>(
            ENV_HARNESS_LEASE_TTL_SECONDS,
            optional(lookup, ENV_HARNESS_LEASE_TTL_SECONDS),
            DEFAULT_HARNESS_LEASE_TTL_SECONDS,
        )?;
        if lease_ttl_seconds < MIN_HARNESS_LEASE_TTL_SECONDS {
            return Err(ConfigError::Invalid {
                name: ENV_HARNESS_LEASE_TTL_SECONDS,
                reason: format!("must be at least {MIN_HARNESS_LEASE_TTL_SECONDS} seconds"),
            });
        }
        let max_model_attempts = parse_bounded_positive::<u32>(
            ENV_HARNESS_MAX_MODEL_ATTEMPTS,
            optional(lookup, ENV_HARNESS_MAX_MODEL_ATTEMPTS),
            DEFAULT_HARNESS_MAX_MODEL_ATTEMPTS,
            MAX_HARNESS_MAX_MODEL_ATTEMPTS,
        )?;
        let model_timeout_seconds = parse_bounded_positive::<u64>(
            ENV_HARNESS_MODEL_TIMEOUT_SECONDS,
            optional(lookup, ENV_HARNESS_MODEL_TIMEOUT_SECONDS),
            DEFAULT_HARNESS_MODEL_TIMEOUT_SECONDS,
            MAX_HARNESS_MODEL_TIMEOUT_SECONDS,
        )?;
        let concurrency = parse_positive::<u32>(
            ENV_HARNESS_CONCURRENCY,
            optional(lookup, ENV_HARNESS_CONCURRENCY),
            DEFAULT_HARNESS_CONCURRENCY,
        )?;
        let claim_batch_size = parse_bounded_positive::<u32>(
            ENV_HARNESS_CLAIM_BATCH_SIZE,
            optional(lookup, ENV_HARNESS_CLAIM_BATCH_SIZE),
            DEFAULT_HARNESS_CLAIM_BATCH_SIZE,
            MAX_HARNESS_CLAIM_BATCH_SIZE,
        )?;
        let thinking_content_enabled = match optional(lookup, ENV_THINKING_CONTENT_ENABLED) {
            None => false,
            Some(value) => parse_bool(ENV_THINKING_CONTENT_ENABLED, &value)?,
        };
        let thinking_content_max_bytes = match optional(lookup, ENV_THINKING_CONTENT_MAX_BYTES) {
            None => DEFAULT_THINKING_CONTENT_MAX_BYTES,
            Some(value) => {
                let parsed = parse_usize(ENV_THINKING_CONTENT_MAX_BYTES, &value)?;
                validate_thinking_max_bytes(parsed)?;
                parsed
            }
        };
        let acp_harnesses =
            acp::parse_acp_harnesses(optional(lookup, ENV_ACP_HARNESSES_JSON), lookup)?;
        let acp_allow_stdio_in_production =
            match optional(lookup, ENV_ACP_ALLOW_STDIO_IN_PRODUCTION) {
                None => false,
                Some(value) => parse_bool(ENV_ACP_ALLOW_STDIO_IN_PRODUCTION, &value)?,
            };
        Ok(Self {
            lease_ttl_seconds,
            max_model_attempts,
            model_timeout_seconds,
            concurrency,
            claim_batch_size,
            thinking_content_enabled,
            thinking_content_max_bytes,
            acp_harnesses,
            acp_allow_stdio_in_production,
        })
    }

    pub(super) fn validate_runtime(&self, production: bool) -> Result<(), ConfigError> {
        validate_thinking_max_bytes(self.thinking_content_max_bytes)?;
        for harness in &self.acp_harnesses {
            match &harness.transport {
                AcpHarnessTransportConfig::Http { url, cwd, .. } => {
                    ma_harness::mcp::validate_outbound_url(url, "ACP HTTP URL", production, &[])
                        .map_err(|error| ConfigError::Invalid {
                            name: ENV_ACP_HARNESSES_JSON,
                            reason: error.to_string(),
                        })?;
                    if !std::path::Path::new(cwd).is_absolute() {
                        return Err(ConfigError::Invalid {
                            name: ENV_ACP_HARNESSES_JSON,
                            reason: "ACP HTTP cwd must be an absolute path".to_owned(),
                        });
                    }
                }
                AcpHarnessTransportConfig::Stdio { command, cwd, .. } if production => {
                    if !self.acp_allow_stdio_in_production {
                        return Err(ConfigError::Invalid {
                            name: ENV_ACP_ALLOW_STDIO_IN_PRODUCTION,
                            reason: "stdio ACP harnesses are disabled in production; set MA_ACP_ALLOW_STDIO_IN_PRODUCTION=true and use absolute commands"
                                .to_owned(),
                        });
                    }
                    if !std::path::Path::new(command).is_absolute() {
                        return Err(ConfigError::Invalid {
                            name: ENV_ACP_HARNESSES_JSON,
                            reason: "ACP stdio command must be an absolute path in production"
                                .to_owned(),
                        });
                    }
                    if !std::path::Path::new(cwd).is_absolute() {
                        return Err(ConfigError::Invalid {
                            name: ENV_ACP_HARNESSES_JSON,
                            reason: "ACP stdio cwd must be an absolute path".to_owned(),
                        });
                    }
                }
                AcpHarnessTransportConfig::Stdio { cwd, .. } => {
                    if !std::path::Path::new(cwd).is_absolute() {
                        return Err(ConfigError::Invalid {
                            name: ENV_ACP_HARNESSES_JSON,
                            reason: "ACP stdio cwd must be an absolute path".to_owned(),
                        });
                    }
                }
            }
        }
        Ok(())
    }

    pub(super) fn push_rows(&self, rows: &mut Vec<SettingRow>, loaded: &LoadedConfig) {
        push_plain(
            rows,
            loaded,
            "harness_lease_ttl_seconds",
            self.lease_ttl_seconds.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "harness_max_model_attempts",
            self.max_model_attempts.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "harness_model_timeout_seconds",
            self.model_timeout_seconds.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "harness_concurrency",
            self.concurrency.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "harness_claim_batch_size",
            self.claim_batch_size.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "thinking_content_enabled",
            self.thinking_content_enabled.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "thinking_content_max_bytes",
            self.thinking_content_max_bytes.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "acp_harnesses_json",
            format!("{:?}", self.acp_harnesses),
        );
        push_plain(
            rows,
            loaded,
            "acp_allow_stdio_in_production",
            self.acp_allow_stdio_in_production.to_string(),
        );
    }
}

fn validate_thinking_max_bytes(value: usize) -> Result<(), ConfigError> {
    if !(MIN_THINKING_CONTENT_MAX_BYTES..=MAX_THINKING_CONTENT_MAX_BYTES).contains(&value) {
        return Err(ConfigError::Invalid {
            name: ENV_THINKING_CONTENT_MAX_BYTES,
            reason: format!(
                "must be between {MIN_THINKING_CONTENT_MAX_BYTES} and {MAX_THINKING_CONTENT_MAX_BYTES}"
            ),
        });
    }
    Ok(())
}

pub(crate) const SETTINGS: &[SettingSpec] = &[
    plain(
        "harness_lease_ttl_seconds",
        ENV_HARNESS_LEASE_TTL_SECONDS,
        "Harness run lease TTL in seconds (minimum 3).",
    ),
    plain(
        "harness_max_model_attempts",
        ENV_HARNESS_MAX_MODEL_ATTEMPTS,
        "Maximum model attempts per harness step (range 1-10).",
    ),
    plain(
        "harness_model_timeout_seconds",
        ENV_HARNESS_MODEL_TIMEOUT_SECONDS,
        "Per-attempt model timeout in seconds (range 1-3600).",
    ),
    plain(
        "harness_concurrency",
        ENV_HARNESS_CONCURRENCY,
        "Number of concurrent harness run workers (must be positive).",
    ),
    plain(
        "harness_claim_batch_size",
        ENV_HARNESS_CLAIM_BATCH_SIZE,
        "Maximum runnable harness runs claimed per dispatcher batch (range 1-256).",
    ),
    plain(
        "thinking_content_enabled",
        ENV_THINKING_CONTENT_ENABLED,
        "Deployment-default enablement for the optional runtide.thinking extension events and previews; workspaces may override through GET/PATCH /v1/runtide/runtime-settings (default false).",
    ),
    plain(
        "thinking_content_max_bytes",
        ENV_THINKING_CONTENT_MAX_BYTES,
        "Deployment-default maximum UTF-8 bytes persisted or previewed per readable thinking block (1024-1048576); workspace-overridable through runtime settings.",
    ),
    plain(
        "acp_harnesses_json",
        ENV_ACP_HARNESSES_JSON,
        "JSON array of standard Zed ACP v1 harness drivers (rendered with secret fields redacted).",
    ),
    plain(
        "acp_allow_stdio_in_production",
        ENV_ACP_ALLOW_STDIO_IN_PRODUCTION,
        "Explicit operator opt-in for stdio ACP commands in production.",
    ),
];
