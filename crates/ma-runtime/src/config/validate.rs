// SPDX-License-Identifier: Apache-2.0

//! Deployment-profile validation coordinated across vertical subsystem configs.

use super::{Config, ConfigError};

fn is_loopback_host(host: Option<url::Host<&str>>) -> bool {
    match host {
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        Some(url::Host::Domain(host)) => host.eq_ignore_ascii_case("localhost"),
        None => false,
    }
}

pub(super) fn reject_non_loopback_http(
    name: &'static str,
    parsed: &url::Url,
) -> Result<(), ConfigError> {
    if parsed.scheme() == "http" && !is_loopback_host(parsed.host()) {
        return Err(ConfigError::Invalid {
            name,
            reason: "plaintext http is allowed only for loopback addresses outside production"
                .to_owned(),
        });
    }
    Ok(())
}

pub(super) fn require_https(name: &'static str, value: &str) -> Result<(), ConfigError> {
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
        let production = self.http.is_production();
        self.harness.validate_runtime(production)?;
        self.worker_launch.validate_credentials(production)?;
        self.database.validate_runtime(production)?;
        self.http.validate_runtime()?;
        self.providers.validate_runtime(production)?;
        self.storage.validate_runtime(production)?;
        self.observability.validate_runtime(production)?;
        self.web.validate_runtime(production)?;
        Ok(())
    }
}
