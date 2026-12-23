// SPDX-License-Identifier: Apache-2.0

//! Top-level worker configuration validation.

use super::*;

impl WorkerConfig {
    /// Validates configuration values.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.validate_with_sandbox_provider(true)
    }

    /// Validates configuration values for an explicitly injected sandbox factory.
    ///
    /// The configured provider name is only metadata for the default local factory; an injected
    /// factory is admitted at claim time from its declared capabilities instead.
    pub(crate) fn validate_for_injected_sandbox(&self) -> Result<(), ConfigError> {
        self.validate_with_sandbox_provider(false)
    }

    fn validate_with_sandbox_provider(
        &self,
        check_local_provider: bool,
    ) -> Result<(), ConfigError> {
        if check_local_provider {
            match self.sandbox_provider {
                SandboxProvider::Local => {
                    if self.deployment_profile == DeploymentProfile::Production {
                        return Err(ConfigError::Invalid(
                            "production deployment profile refuses the local sandbox provider; set MA_DEPLOYMENT_PROFILE=development to allow local sandboxes".to_owned(),
                        ));
                    }
                }
                SandboxProvider::Container => self.validate_container_image()?,
                SandboxProvider::Kubernetes => self.validate_kubernetes_settings()?,
            }
        }
        if self.sandbox_container_egress.is_proxied()
            && self.sandbox_provider != SandboxProvider::Container
        {
            return Err(ConfigError::Invalid(
                "sandbox container egress proxied requires the container sandbox provider"
                    .to_owned(),
            ));
        }
        if self.sandbox_container_egress.is_proxied()
            && !self.sandbox_container_egress_host_gateway_firewall_acknowledged
        {
            return Err(ConfigError::Invalid(
                "sandbox container egress proxied requires MA_SANDBOX_CONTAINER_EGRESS_HOST_GATEWAY_FIREWALL_ACKNOWLEDGED=true after enforcing the host/network firewall prerequisite (see docs/adr/0042-proxied-egress-host-firewall-prerequisite.md)".to_owned(),
            ));
        }
        if self.deployment_profile == DeploymentProfile::Production
            && self.sandbox_container_egress_config.allow_plaintext_http
        {
            return Err(ConfigError::Invalid(
                "MA_SANDBOX_CONTAINER_EGRESS_ALLOW_HTTP is not allowed in the production deployment profile".to_owned(),
            ));
        }
        self.validate_container_settings()?;
        validate_base_url(&self.base_url, self.deployment_profile)?;
        if self.environment_id.trim().is_empty() {
            return Err(ConfigError::Invalid(
                "environment_id is required".to_owned(),
            ));
        }
        if self.environment_key.expose_secret().trim().is_empty() {
            return Err(ConfigError::Invalid(
                "environment_key is required".to_owned(),
            ));
        }
        if self.worker_id.trim().is_empty() {
            return Err(ConfigError::Invalid("worker_id is required".to_owned()));
        }
        if self.worker_id.len() > MAX_LABEL_VALUE_LENGTH
            || self
                .worker_id
                .chars()
                .any(|character| character.is_control() || character.is_whitespace())
        {
            return Err(ConfigError::Invalid(
                "worker_id must not contain whitespace or control characters and must be at most 256 bytes".to_owned(),
            ));
        }
        if self.concurrency == 0 {
            return Err(ConfigError::Invalid(
                "concurrency must be positive".to_owned(),
            ));
        }
        let (_, clamped_from) = self.resolve_max_attachments()?;
        if let Some(default) = clamped_from {
            tracing::warn!(
                default_max_attachments = default,
                effective_max_attachments = self.sandbox_container_session_max_containers,
                "MA_WORKER_MAX_ATTACHMENTS default was clamped to the configured provider session container cap; set MA_WORKER_MAX_ATTACHMENTS explicitly"
            );
        }
        if self.poll_block_ms > 999 {
            return Err(ConfigError::Invalid(
                "poll_block_ms must be between 0 and 999".to_owned(),
            ));
        }
        if self.reclaim_older_than_ms < 1 {
            return Err(ConfigError::Invalid(
                "reclaim_older_than_ms must be at least 1".to_owned(),
            ));
        }
        if self.heartbeat_ttl_seconds < 1 {
            return Err(ConfigError::Invalid(
                "heartbeat_ttl_seconds must be positive".to_owned(),
            ));
        }
        if self.heartbeat_interval_seconds < 1
            || self.heartbeat_interval_seconds >= self.heartbeat_ttl_seconds as u64
        {
            return Err(ConfigError::Invalid(
                "heartbeat_interval_seconds must be positive and less than heartbeat_ttl_seconds"
                    .to_owned(),
            ));
        }
        if self.stream_connect_timeout_seconds < 1 {
            return Err(ConfigError::Invalid(
                "stream_connect_timeout_seconds must be positive".to_owned(),
            ));
        }
        if self.stream_idle_timeout_seconds < 1 {
            return Err(ConfigError::Invalid(
                "stream_idle_timeout_seconds must be positive".to_owned(),
            ));
        }
        if self.bash_timeout_ms < 1 || self.bash_timeout_ms > MAX_TOOL_TIMEOUT_MS {
            return Err(ConfigError::Invalid(format!(
                "bash_timeout_ms must be between 1 and {MAX_TOOL_TIMEOUT_MS}"
            )));
        }
        if self.max_output_bytes < 1 {
            return Err(ConfigError::Invalid(
                "max_output_bytes must be positive".to_owned(),
            ));
        }
        if self.max_search_results < 1 {
            return Err(ConfigError::Invalid(
                "max_search_results must be positive".to_owned(),
            ));
        }
        Ok(())
    }
}
