// SPDX-License-Identifier: Apache-2.0

//! Container sandbox configuration parsing and validation.

use std::time::Duration;

use super::{ConfigError, WorkerConfig};
use crate::sandbox::{
    SandboxEgressMode, parse_egress_allowlist, validate_container_cpus, validate_container_disk_mb,
    validate_container_image, validate_container_memory_mb, validate_container_pids_limit,
    validate_container_runtime,
};

const ENV_SANDBOX_CONTAINER_IMAGE: &str = "MA_SANDBOX_CONTAINER_IMAGE";
const ENV_SANDBOX_CONTAINER_RUNTIME: &str = "MA_SANDBOX_CONTAINER_RUNTIME";
const ENV_SANDBOX_CONTAINER_CPUS: &str = "MA_SANDBOX_CONTAINER_CPUS";
const ENV_SANDBOX_CONTAINER_MEMORY_MB: &str = "MA_SANDBOX_CONTAINER_MEMORY_MB";
const ENV_SANDBOX_CONTAINER_PIDS_LIMIT: &str = "MA_SANDBOX_CONTAINER_PIDS_LIMIT";
const ENV_SANDBOX_CONTAINER_EGRESS: &str = "MA_SANDBOX_CONTAINER_EGRESS";
const ENV_SANDBOX_CONTAINER_DISK_MB: &str = "MA_SANDBOX_CONTAINER_DISK_MB";
const ENV_SANDBOX_CONTAINER_SESSION_MAX_CONTAINERS: &str =
    "MA_SANDBOX_CONTAINER_SESSION_MAX_CONTAINERS";
const ENV_SANDBOX_CONTAINER_SESSION_IDLE_TIMEOUT_SECONDS: &str =
    "MA_SANDBOX_CONTAINER_SESSION_IDLE_TIMEOUT_SECONDS";
const ENV_SANDBOX_CONTAINER_SESSION_CLEANUP_TIMEOUT_SECONDS: &str =
    "MA_SANDBOX_CONTAINER_SESSION_CLEANUP_TIMEOUT_SECONDS";
const ENV_SANDBOX_CONTAINER_EGRESS_ALLOWLIST: &str = "MA_SANDBOX_CONTAINER_EGRESS_ALLOWLIST";
const ENV_SANDBOX_CONTAINER_EGRESS_ALLOW_HTTP: &str = "MA_SANDBOX_CONTAINER_EGRESS_ALLOW_HTTP";
const ENV_SANDBOX_CONTAINER_EGRESS_DNS_TIMEOUT_SECONDS: &str =
    "MA_SANDBOX_CONTAINER_EGRESS_DNS_TIMEOUT_SECONDS";
const ENV_SANDBOX_CONTAINER_EGRESS_CONNECT_TIMEOUT_SECONDS: &str =
    "MA_SANDBOX_CONTAINER_EGRESS_CONNECT_TIMEOUT_SECONDS";
const ENV_SANDBOX_CONTAINER_EGRESS_REQUEST_TIMEOUT_SECONDS: &str =
    "MA_SANDBOX_CONTAINER_EGRESS_REQUEST_TIMEOUT_SECONDS";
const ENV_SANDBOX_CONTAINER_EGRESS_MAX_CONNECTIONS: &str =
    "MA_SANDBOX_CONTAINER_EGRESS_MAX_CONNECTIONS";
const ENV_SANDBOX_CONTAINER_EGRESS_MAX_HEADER_BYTES: &str =
    "MA_SANDBOX_CONTAINER_EGRESS_MAX_HEADER_BYTES";
const ENV_SANDBOX_CONTAINER_EGRESS_MAX_REQUEST_BYTES: &str =
    "MA_SANDBOX_CONTAINER_EGRESS_MAX_REQUEST_BYTES";
const ENV_SANDBOX_CONTAINER_EGRESS_MAX_RESPONSE_BYTES: &str =
    "MA_SANDBOX_CONTAINER_EGRESS_MAX_RESPONSE_BYTES";
const ENV_SANDBOX_CONTAINER_EGRESS_CA_VALIDITY_SECONDS: &str =
    "MA_SANDBOX_CONTAINER_EGRESS_CA_VALIDITY_SECONDS";
const ENV_SANDBOX_CONTAINER_EGRESS_PROXY_PORT: &str = "MA_SANDBOX_CONTAINER_EGRESS_PROXY_PORT";
const ENV_SANDBOX_CONTAINER_EGRESS_HOST_GATEWAY_FIREWALL_ACKNOWLEDGED: &str =
    "MA_SANDBOX_CONTAINER_EGRESS_HOST_GATEWAY_FIREWALL_ACKNOWLEDGED";

impl WorkerConfig {
    /// Applies container sandbox settings from the process environment lookup.
    pub(super) fn apply_container_env_source<F>(&mut self, lookup: &F) -> Result<(), ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        if let Some(value) = lookup(ENV_SANDBOX_CONTAINER_IMAGE) {
            self.sandbox_container_image = Some(value);
        }
        if let Some(value) = lookup(ENV_SANDBOX_CONTAINER_RUNTIME) {
            self.sandbox_container_runtime = value;
        }
        if let Some(value) = lookup("DOCKER_HOST").filter(|value| !value.trim().is_empty()) {
            self.sandbox_container_docker_host = Some(value.trim().to_owned());
        }
        if let Some(value) = lookup("CONTAINER_HOST").filter(|value| !value.trim().is_empty()) {
            self.sandbox_container_container_host = Some(value.trim().to_owned());
        }
        if let Some(value) = lookup(ENV_SANDBOX_CONTAINER_CPUS) {
            self.sandbox_container_cpus = parse_number(ENV_SANDBOX_CONTAINER_CPUS, &value)?;
        }
        if let Some(value) = lookup(ENV_SANDBOX_CONTAINER_MEMORY_MB) {
            self.sandbox_container_memory_mb =
                parse_number(ENV_SANDBOX_CONTAINER_MEMORY_MB, &value)?;
        }
        if let Some(value) = lookup(ENV_SANDBOX_CONTAINER_PIDS_LIMIT) {
            self.sandbox_container_pids_limit =
                parse_number(ENV_SANDBOX_CONTAINER_PIDS_LIMIT, &value)?;
        }
        if let Some(value) = lookup(ENV_SANDBOX_CONTAINER_DISK_MB) {
            self.sandbox_container_disk_mb = parse_number(ENV_SANDBOX_CONTAINER_DISK_MB, &value)?;
        }
        if let Some(value) = lookup(ENV_SANDBOX_CONTAINER_EGRESS) {
            self.sandbox_container_egress =
                SandboxEgressMode::parse(&value).map_err(|message| {
                    ConfigError::Invalid(format!(
                        "invalid {ENV_SANDBOX_CONTAINER_EGRESS}: {message}"
                    ))
                })?;
        }
        if let Some(value) = lookup(ENV_SANDBOX_CONTAINER_EGRESS_ALLOWLIST) {
            self.sandbox_container_egress_config.allowed =
                parse_egress_allowlist(&value).map_err(|error| {
                    ConfigError::Invalid(format!(
                        "invalid {ENV_SANDBOX_CONTAINER_EGRESS_ALLOWLIST}: {error}"
                    ))
                })?;
        }
        if let Some(value) = lookup(ENV_SANDBOX_CONTAINER_EGRESS_ALLOW_HTTP) {
            self.sandbox_container_egress_config.allow_plaintext_http =
                parse_bool(ENV_SANDBOX_CONTAINER_EGRESS_ALLOW_HTTP, &value)?;
        }
        if let Some(value) = lookup(ENV_SANDBOX_CONTAINER_EGRESS_DNS_TIMEOUT_SECONDS) {
            let seconds: u64 =
                parse_number(ENV_SANDBOX_CONTAINER_EGRESS_DNS_TIMEOUT_SECONDS, &value)?;
            self.sandbox_container_egress_config.dns_timeout = Duration::from_secs(seconds);
        }
        if let Some(value) = lookup(ENV_SANDBOX_CONTAINER_EGRESS_CONNECT_TIMEOUT_SECONDS) {
            let seconds: u64 =
                parse_number(ENV_SANDBOX_CONTAINER_EGRESS_CONNECT_TIMEOUT_SECONDS, &value)?;
            self.sandbox_container_egress_config.connect_timeout = Duration::from_secs(seconds);
        }
        if let Some(value) = lookup(ENV_SANDBOX_CONTAINER_EGRESS_REQUEST_TIMEOUT_SECONDS) {
            let seconds: u64 =
                parse_number(ENV_SANDBOX_CONTAINER_EGRESS_REQUEST_TIMEOUT_SECONDS, &value)?;
            self.sandbox_container_egress_config.request_timeout = Duration::from_secs(seconds);
        }
        if let Some(value) = lookup(ENV_SANDBOX_CONTAINER_EGRESS_MAX_CONNECTIONS) {
            self.sandbox_container_egress_config.max_connections =
                parse_number(ENV_SANDBOX_CONTAINER_EGRESS_MAX_CONNECTIONS, &value)?;
        }
        if let Some(value) = lookup(ENV_SANDBOX_CONTAINER_EGRESS_MAX_HEADER_BYTES) {
            self.sandbox_container_egress_config.max_header_bytes =
                parse_number(ENV_SANDBOX_CONTAINER_EGRESS_MAX_HEADER_BYTES, &value)?;
        }
        if let Some(value) = lookup(ENV_SANDBOX_CONTAINER_EGRESS_MAX_REQUEST_BYTES) {
            self.sandbox_container_egress_config.max_request_bytes =
                parse_number(ENV_SANDBOX_CONTAINER_EGRESS_MAX_REQUEST_BYTES, &value)?;
        }
        if let Some(value) = lookup(ENV_SANDBOX_CONTAINER_EGRESS_MAX_RESPONSE_BYTES) {
            self.sandbox_container_egress_config.max_response_bytes =
                parse_number(ENV_SANDBOX_CONTAINER_EGRESS_MAX_RESPONSE_BYTES, &value)?;
        }
        if let Some(value) = lookup(ENV_SANDBOX_CONTAINER_EGRESS_CA_VALIDITY_SECONDS) {
            let seconds: u64 =
                parse_number(ENV_SANDBOX_CONTAINER_EGRESS_CA_VALIDITY_SECONDS, &value)?;
            self.sandbox_container_egress_config.ca_validity = Duration::from_secs(seconds);
        }
        if let Some(value) = lookup(ENV_SANDBOX_CONTAINER_EGRESS_PROXY_PORT) {
            self.sandbox_container_egress_config.proxy_port =
                parse_number(ENV_SANDBOX_CONTAINER_EGRESS_PROXY_PORT, &value)?;
        }
        if let Some(value) = lookup(ENV_SANDBOX_CONTAINER_EGRESS_HOST_GATEWAY_FIREWALL_ACKNOWLEDGED)
        {
            self.sandbox_container_egress_host_gateway_firewall_acknowledged = parse_bool(
                ENV_SANDBOX_CONTAINER_EGRESS_HOST_GATEWAY_FIREWALL_ACKNOWLEDGED,
                &value,
            )?;
        }
        if let Some(value) = lookup(ENV_SANDBOX_CONTAINER_SESSION_MAX_CONTAINERS) {
            self.sandbox_container_session_max_containers =
                parse_number(ENV_SANDBOX_CONTAINER_SESSION_MAX_CONTAINERS, &value)?;
        }
        if let Some(value) = lookup(ENV_SANDBOX_CONTAINER_SESSION_IDLE_TIMEOUT_SECONDS) {
            self.sandbox_container_session_idle_timeout_seconds =
                parse_number(ENV_SANDBOX_CONTAINER_SESSION_IDLE_TIMEOUT_SECONDS, &value)?;
        }
        if let Some(value) = lookup(ENV_SANDBOX_CONTAINER_SESSION_CLEANUP_TIMEOUT_SECONDS) {
            self.sandbox_container_session_cleanup_timeout_seconds = parse_number(
                ENV_SANDBOX_CONTAINER_SESSION_CLEANUP_TIMEOUT_SECONDS,
                &value,
            )?;
        }
        Ok(())
    }

    /// Validates the configured container image (required for the container provider).
    pub(super) fn validate_container_image(&self) -> Result<(), ConfigError> {
        let image = self.sandbox_container_image.as_deref().unwrap_or_default();
        validate_container_image(image).map_err(|message| {
            ConfigError::Invalid(format!("invalid {ENV_SANDBOX_CONTAINER_IMAGE}: {message}"))
        })
    }

    /// Validates container sandbox settings and the session container lifecycle policy.
    pub(super) fn validate_container_settings(&self) -> Result<(), ConfigError> {
        validate_container_runtime(&self.sandbox_container_runtime).map_err(|message| {
            ConfigError::Invalid(format!(
                "invalid {ENV_SANDBOX_CONTAINER_RUNTIME}: {message}"
            ))
        })?;
        validate_container_cpus(self.sandbox_container_cpus).map_err(|message| {
            ConfigError::Invalid(format!("invalid {ENV_SANDBOX_CONTAINER_CPUS}: {message}"))
        })?;
        validate_container_memory_mb(self.sandbox_container_memory_mb).map_err(|message| {
            ConfigError::Invalid(format!(
                "invalid {ENV_SANDBOX_CONTAINER_MEMORY_MB}: {message}"
            ))
        })?;
        validate_container_pids_limit(self.sandbox_container_pids_limit).map_err(|message| {
            ConfigError::Invalid(format!(
                "invalid {ENV_SANDBOX_CONTAINER_PIDS_LIMIT}: {message}"
            ))
        })?;
        validate_container_disk_mb(self.sandbox_container_disk_mb).map_err(|message| {
            ConfigError::Invalid(format!(
                "invalid {ENV_SANDBOX_CONTAINER_DISK_MB}: {message}"
            ))
        })?;
        self.session_lifecycle_policy()
            .validate()
            .map_err(|message| {
                ConfigError::Invalid(format!(
                    "invalid session container lifecycle policy: {message}"
                ))
            })?;
        self.sandbox_container_egress_config
            .validate()
            .map_err(|error| {
                ConfigError::Invalid(format!("invalid egress configuration: {error}"))
            })?;
        if self.sandbox_container_egress_config.proxy_port < 1024 {
            return Err(ConfigError::Invalid(format!(
                "invalid {ENV_SANDBOX_CONTAINER_EGRESS_PROXY_PORT}: must be a fixed port between 1024 and 65535"
            )));
        }
        Ok(())
    }
}

fn parse_number<T>(name: &str, value: &str) -> Result<T, ConfigError>
where
    T: std::str::FromStr,
{
    value.parse::<T>().map_err(|_| {
        ConfigError::Invalid(format!(
            "invalid {name} value {value:?}: expected a positive number"
        ))
    })
}

fn parse_bool(name: &str, value: &str) -> Result<bool, ConfigError> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(ConfigError::Invalid(format!(
            "invalid {name} value {value:?}: expected true or false"
        ))),
    }
}
