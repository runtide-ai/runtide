// SPDX-License-Identifier: Apache-2.0

//! Top-level launcher configuration validation helpers.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use super::ConfigError;

pub(super) const MAX_CLAIM_BATCH: usize = 8;

pub(super) fn required_string(
    field: &str,
    env_name: &str,
    env: Option<String>,
    file: Option<String>,
) -> Result<String, ConfigError> {
    env.or(file)
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            ConfigError::Invalid(format!(
                "{field} ({env_name}) is required: set it in the configuration file or environment"
            ))
        })
}

pub(super) fn path_field(
    field: &str,
    env_name: &str,
    value: &str,
    must_be_absolute: bool,
) -> Result<PathBuf, ConfigError> {
    if value.contains('\0') {
        return Err(ConfigError::Invalid(format!(
            "invalid {field} ({env_name}) value: contains a NUL byte"
        )));
    }
    let path = PathBuf::from(value.trim());
    if path.as_os_str().is_empty() {
        return Err(ConfigError::Invalid(format!(
            "{field} ({env_name}) must not be empty"
        )));
    }
    if must_be_absolute && !path.is_absolute() {
        return Err(ConfigError::Invalid(format!(
            "{field} ({env_name}) must be an absolute path"
        )));
    }
    Ok(path)
}

pub(super) fn validate_api_url(raw: &str, env_name: &str) -> Result<(), ConfigError> {
    if raw.chars().any(char::is_whitespace) {
        return Err(ConfigError::Invalid(format!(
            "api_url ({env_name}) must not contain whitespace"
        )));
    }
    let url = reqwest::Url::parse(raw).map_err(|_| {
        ConfigError::Invalid(format!("api_url ({env_name}) must be a valid http(s) URL"))
    })?;
    if !url.username().is_empty() || url.password().is_some() {
        return Err(ConfigError::Invalid(format!(
            "api_url ({env_name}) must not contain credentials"
        )));
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err(ConfigError::Invalid(format!(
            "api_url ({env_name}) must not contain a query string or fragment"
        )));
    }
    let host = url
        .host_str()
        .ok_or_else(|| ConfigError::Invalid(format!("api_url ({env_name}) must include a host")))?;
    let loopback = host.eq_ignore_ascii_case("localhost")
        || host
            .trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    match url.scheme() {
        "https" => Ok(()),
        "http" if loopback => Ok(()),
        "http" => Err(ConfigError::Invalid(format!(
            "api_url ({env_name}) must use https unless the host is loopback"
        ))),
        _ => Err(ConfigError::Invalid(format!(
            "api_url ({env_name}) must use http or https"
        ))),
    }
}

pub(super) fn parse_probe_addr(
    raw: &str,
    env_name: &str,
) -> Result<Option<SocketAddr>, ConfigError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let address = trimmed.parse::<SocketAddr>().map_err(|_| {
        ConfigError::Invalid(format!(
            "invalid probe_addr ({env_name}) value: expected a socket address such as 0.0.0.0:9090"
        ))
    })?;
    if address.port() == 0 {
        return Err(ConfigError::Invalid(format!(
            "invalid probe_addr ({env_name}) value: port 0 is not allowed"
        )));
    }
    Ok(Some(address))
}

pub(super) fn validate_numbers(
    reconcile_seconds: u64,
    claim_batch: usize,
    max_concurrent: usize,
    online_timeout_seconds: u64,
    reaper_batch: usize,
    shutdown_grace_seconds: u64,
    env: &EnvNames<'_>,
) -> Result<(), ConfigError> {
    if reconcile_seconds == 0 {
        return Err(ConfigError::Invalid(format!(
            "invalid reconcile_seconds ({}) value: must be positive",
            env.reconcile_seconds
        )));
    }
    if !(1..=MAX_CLAIM_BATCH).contains(&claim_batch) {
        return Err(ConfigError::Invalid(format!(
            "invalid claim_batch ({}) value: must be between 1 and {MAX_CLAIM_BATCH}",
            env.claim_batch
        )));
    }
    if max_concurrent == 0 {
        return Err(ConfigError::Invalid(format!(
            "invalid max_concurrent ({}) value: must be positive",
            env.max_concurrent
        )));
    }
    if online_timeout_seconds == 0 {
        return Err(ConfigError::Invalid(format!(
            "invalid online_timeout_seconds ({}) value: must be positive",
            env.online_timeout_seconds
        )));
    }
    if reaper_batch == 0 {
        return Err(ConfigError::Invalid(format!(
            "invalid reaper_batch ({}) value: must be positive",
            env.reaper_batch
        )));
    }
    if shutdown_grace_seconds == 0 {
        return Err(ConfigError::Invalid(format!(
            "invalid shutdown_grace_seconds ({}) value: must be positive",
            env.shutdown_grace_seconds
        )));
    }
    Ok(())
}

pub(super) struct EnvNames<'a> {
    pub(super) reconcile_seconds: &'a str,
    pub(super) claim_batch: &'a str,
    pub(super) max_concurrent: &'a str,
    pub(super) online_timeout_seconds: &'a str,
    pub(super) reaper_batch: &'a str,
    pub(super) shutdown_grace_seconds: &'a str,
}

pub(super) fn validate_executable(
    path: &Path,
    field: &str,
    env_name: &str,
) -> Result<(), ConfigError> {
    let text = path.to_string_lossy();
    if text.contains('{') || text.contains('}') {
        return Err(ConfigError::Invalid(format!(
            "invalid {field} ({env_name}) value: placeholders are not allowed in the executable position"
        )));
    }
    Ok(())
}
