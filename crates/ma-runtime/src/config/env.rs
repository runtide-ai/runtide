// SPDX-License-Identifier: Apache-2.0

//! Environment loading boundary and shared value-parsing helpers.

use std::str::FromStr;

use super::http::ENV_CLI_BASE_URL;
use super::observability::{ENV_LOG_FORMAT, parse_log_format_value};
use super::{
    Config, ConfigError, DatabaseConfig, ExtensionsConfig, HarnessConfig, HttpConfig, LogFormat,
    McpConfig, MultiagentConfig, ObservabilityConfig, ProvidersConfig, StorageConfig, WebConfig,
    worker_launch,
};

pub(super) const ENV_CLI_API_KEY: &str = "MA_API_KEY";

/// Validates an http/https public URL without credentials, query, or fragment.
pub fn validate_public_url(name: &'static str, value: &str) -> Result<url::Url, ConfigError> {
    let parsed = url::Url::parse(value).map_err(|error| ConfigError::Invalid {
        name,
        reason: error.to_string(),
    })?;
    if !matches!(parsed.scheme(), "http" | "https")
        || parsed.host().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return Err(ConfigError::Invalid {
            name,
            reason: "expected an http or https URL without credentials, query, or fragment"
                .to_owned(),
        });
    }
    Ok(parsed)
}

/// Reads `MA_LOG_FORMAT` for early startup logging configuration.
#[allow(clippy::disallowed_methods)] // the single boundary allowed to read the environment
pub fn log_format_from_env() -> Result<LogFormat, ConfigError> {
    parse_log_format_value(std::env::var(ENV_LOG_FORMAT).ok())
}

/// Loads optional admin CLI defaults from the process environment.
#[allow(clippy::disallowed_methods)] // the single boundary allowed to read the environment
#[must_use]
pub fn admin_cli_defaults() -> (Option<String>, Option<String>) {
    admin_cli_defaults_from(|name| std::env::var(name).ok())
}

pub(super) fn admin_cli_defaults_from<F>(lookup: F) -> (Option<String>, Option<String>)
where
    F: Fn(&str) -> Option<String>,
{
    // Admin CLI credentials are Runtide-only: never fall back to model-provider
    // variables such as ANTHROPIC_BASE_URL or ANTHROPIC_API_KEY, which point at
    // third-party gateways and must not receive workspace admin keys.
    let base_url = lookup(ENV_CLI_BASE_URL)
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty());
    let api_key = lookup(ENV_CLI_API_KEY)
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty());
    (base_url, api_key)
}

impl Config {
    pub(super) fn from_source<F>(lookup: F) -> Result<Self, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let database = DatabaseConfig::parse(&lookup)?;
        let http = HttpConfig::parse(&lookup)?;
        let storage = StorageConfig::parse(&lookup)?;
        let providers = ProvidersConfig::parse(&lookup, &http.deployment_profile)?;
        let harness = HarnessConfig::parse(&lookup)?;
        let mcp = McpConfig::parse(&lookup)?;
        let web = WebConfig::parse(&lookup)?;
        let multiagent = MultiagentConfig::parse(&lookup)?;
        let observability = ObservabilityConfig::parse(&lookup)?;
        let worker_launch = worker_launch::parse(&lookup)?;
        let extensions = ExtensionsConfig::parse(&lookup)?;
        Ok(Self {
            http,
            database,
            storage,
            providers,
            harness,
            mcp,
            web,
            multiagent,
            observability,
            worker_launch,
            extensions,
        })
    }
}

pub(super) fn optional<F>(lookup: &F, name: &'static str) -> Option<String>
where
    F: Fn(&str) -> Option<String>,
{
    lookup(name)
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

pub(super) fn parse_bool(name: &'static str, value: &str) -> Result<bool, ConfigError> {
    match value.trim() {
        "true" | "1" => Ok(true),
        "false" | "0" => Ok(false),
        other => Err(ConfigError::Invalid {
            name,
            reason: format!("expected true or false, got {other:?}"),
        }),
    }
}

pub(super) fn parse_positive<T>(
    name: &'static str,
    value: Option<String>,
    default: T,
) -> Result<T, ConfigError>
where
    T: FromStr + Ord + Default,
    T::Err: std::fmt::Display,
{
    match value {
        None => Ok(default),
        Some(value) => match value.trim().parse::<T>() {
            Ok(parsed) if parsed > T::default() => Ok(parsed),
            Ok(_) => Err(ConfigError::Invalid {
                name,
                reason: "must be greater than zero".to_owned(),
            }),
            Err(error) => Err(ConfigError::Invalid {
                name,
                reason: error.to_string(),
            }),
        },
    }
}

pub(super) fn parse_non_negative<T>(
    name: &'static str,
    value: Option<String>,
    default: T,
) -> Result<T, ConfigError>
where
    T: FromStr,
    T::Err: std::fmt::Display,
{
    match value {
        None => Ok(default),
        Some(value) => value
            .trim()
            .parse::<T>()
            .map_err(|error| ConfigError::Invalid {
                name,
                reason: error.to_string(),
            }),
    }
}

pub(super) fn parse_usize(name: &'static str, value: &str) -> Result<usize, ConfigError> {
    value
        .trim()
        .parse::<usize>()
        .map_err(|error| ConfigError::Invalid {
            name,
            reason: error.to_string(),
        })
}
