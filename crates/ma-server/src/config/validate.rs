// SPDX-License-Identifier: Apache-2.0

//! Deployment-profile validation for runtime configuration.

use super::*;

fn is_loopback_host(host: Option<url::Host<&str>>) -> bool {
    match host {
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        Some(url::Host::Domain(host)) => host.eq_ignore_ascii_case("localhost"),
        None => false,
    }
}

fn reject_non_loopback_http(name: &'static str, parsed: &url::Url) -> Result<(), ConfigError> {
    if parsed.scheme() == "http" && !is_loopback_host(parsed.host()) {
        return Err(ConfigError::Invalid {
            name,
            reason: "plaintext http is allowed only for loopback addresses outside production"
                .to_owned(),
        });
    }
    Ok(())
}

fn require_https(name: &'static str, value: &str) -> Result<(), ConfigError> {
    let parsed = url::Url::parse(value).map_err(|error| ConfigError::Invalid {
        name,
        reason: error.to_string(),
    })?;
    if parsed.scheme() != "https" || parsed.host().is_none() {
        return Err(ConfigError::Invalid {
            name,
            reason: "must use https in the production deployment profile".to_owned(),
        });
    }
    Ok(())
}

impl Config {
    /// Validates deployment-profile requirements checked at server startup.
    pub fn validate_runtime(&self) -> Result<(), ConfigError> {
        self.validate_acp_harnesses()?;
        if !(MIN_THINKING_CONTENT_MAX_BYTES..=MAX_THINKING_CONTENT_MAX_BYTES)
            .contains(&self.thinking_content_max_bytes)
        {
            return Err(ConfigError::Invalid {
                name: ENV_THINKING_CONTENT_MAX_BYTES,
                reason: format!(
                    "must be between {MIN_THINKING_CONTENT_MAX_BYTES} and {MAX_THINKING_CONTENT_MAX_BYTES}"
                ),
            });
        }
        let base_url =
            url::Url::parse(&self.server_base_url).map_err(|error| ConfigError::Invalid {
                name: self.server_base_url_env,
                reason: error.to_string(),
            })?;
        let enrollment_base_url =
            url::Url::parse(&self.enrollment_base_url).map_err(|error| ConfigError::Invalid {
                name: self.enrollment_base_url_env,
                reason: error.to_string(),
            })?;
        let anthropic_base_url =
            url::Url::parse(&self.anthropic_base_url).map_err(|error| ConfigError::Invalid {
                name: self.anthropic_base_url_env,
                reason: error.to_string(),
            })?;
        if self.database_pool_mode == ma_store::DatabasePoolMode::TransactionPooler
            && self.database_listen_url.is_none()
        {
            return Err(ConfigError::Invalid {
                name: ENV_DATABASE_LISTEN_URL,
                reason: "required when MA_DATABASE_POOL_MODE=transaction_pooler for Postgres LISTEN/NOTIFY"
                    .to_owned(),
            });
        }
        if self.deployment_profile != "production" {
            reject_non_loopback_http(self.server_base_url_env, &base_url)?;
            reject_non_loopback_http(self.enrollment_base_url_env, &enrollment_base_url)?;
            reject_non_loopback_http(self.anthropic_base_url_env, &anthropic_base_url)?;
            return Ok(());
        }
        if self.database_background_url.is_none() {
            return Err(ConfigError::Invalid {
                name: ENV_DATABASE_BACKGROUND_URL,
                reason:
                    "required in the production deployment profile for RLS-safe background workers"
                        .to_owned(),
            });
        }
        if self.auto_migrate {
            return Err(ConfigError::Invalid {
                name: ENV_AUTO_MIGRATE,
                reason: "must be false in production; run `ma-server migrate` with a privileged MA_DATABASE_MIGRATE_URL".to_owned(),
            });
        }
        if self.kms_provider != "vault" {
            return Err(ConfigError::Invalid {
                name: ENV_KMS_PROVIDER,
                reason: "production deployment profile requires the vault KMS provider; set MA_KMS_PROVIDER=vault"
                    .to_owned(),
            });
        }
        if self.blob_backend != "s3" {
            return Err(ConfigError::Invalid {
                name: ENV_BLOB_BACKEND,
                reason: "production deployment profile requires the s3 blob backend; set MA_BLOB_BACKEND=s3"
                    .to_owned(),
            });
        }
        require_https(self.server_base_url_env, &self.server_base_url)?;
        require_https(self.enrollment_base_url_env, &self.enrollment_base_url)?;
        require_https(self.anthropic_base_url_env, &self.anthropic_base_url)?;
        if self.kms_provider == "vault"
            && let Some(address) = self.vault_addr.as_deref()
        {
            require_https(ENV_VAULT_ADDR, address)?;
        }
        if let Some(oidc) = &self.oidc {
            require_https(ENV_OIDC_ISSUER, &oidc.issuer)?;
            require_https(ENV_OIDC_JWKS_URI, &oidc.jwks_uri)?;
        }
        if let Some(endpoint) = self.s3_endpoint.as_deref() {
            require_https(ENV_S3_ENDPOINT, endpoint)?;
        } else if self.blob_backend == "s3" {
            return Err(ConfigError::Missing(ENV_S3_ENDPOINT));
        }
        if let Some(endpoint) = self.otel_exporter_otlp_endpoint.as_deref() {
            require_https(ENV_OTEL_EXPORTER_OTLP_ENDPOINT, endpoint)?;
        }
        if let Some(endpoint) = self.web.search_endpoint.as_deref() {
            require_https(ENV_WEB_SEARCH_ENDPOINT, endpoint)?;
        }
        Ok(())
    }

    fn validate_acp_harnesses(&self) -> Result<(), ConfigError> {
        let production = self.deployment_profile == "production";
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
}
