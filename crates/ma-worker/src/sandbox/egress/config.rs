// SPDX-License-Identifier: Apache-2.0

//! Bounded configuration for the session-scoped credential-injecting egress proxy.

use std::collections::BTreeSet;
use std::time::Duration;

use thiserror::Error;

use super::{EgressAllowEntry, EgressPolicy, EgressPolicyError};

/// Default DNS resolution timeout for the proxy.
pub(crate) const DEFAULT_EGRESS_DNS_TIMEOUT: Duration = Duration::from_secs(5);
/// Default upstream TCP/TLS connect timeout for the proxy.
pub(crate) const DEFAULT_EGRESS_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Default bound for one proxied request/response exchange.
pub(crate) const DEFAULT_EGRESS_REQUEST_TIMEOUT: Duration = Duration::from_secs(120);
/// Default maximum concurrent connections accepted by one session proxy.
pub(crate) const DEFAULT_EGRESS_MAX_CONNECTIONS: usize = 32;
/// Default maximum proxy request-header bytes.
pub(crate) const DEFAULT_EGRESS_MAX_HEADER_BYTES: usize = 32 * 1024;
/// Default maximum proxied request-body bytes.
pub(crate) const DEFAULT_EGRESS_MAX_REQUEST_BYTES: usize = 16 * 1024 * 1024;
/// Default maximum proxied response-body bytes.
pub(crate) const DEFAULT_EGRESS_MAX_RESPONSE_BYTES: usize = 64 * 1024 * 1024;
/// Default lifetime of the ephemeral per-session CA and leaf certificates.
pub(crate) const DEFAULT_EGRESS_CA_VALIDITY: Duration = Duration::from_secs(24 * 60 * 60);
/// Default fixed per-session proxy listener port (bind address is the session gateway IP).
pub(crate) const DEFAULT_EGRESS_PROXY_PORT: u16 = 3128;

const MIN_TIMEOUT: Duration = Duration::from_secs(1);
const MAX_DNS_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_CONNECT_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_REQUEST_TIMEOUT: Duration = Duration::from_secs(600);
const MAX_CONNECTIONS_LIMIT: usize = 1024;
const MIN_HEADER_BYTES: usize = 1024;
const MAX_HEADER_BYTES_LIMIT: usize = 256 * 1024;
const MIN_BODY_BYTES: usize = 1024;
const MAX_REQUEST_BYTES_LIMIT: usize = 128 * 1024 * 1024;
const MAX_RESPONSE_BYTES_LIMIT: usize = 256 * 1024 * 1024;
const MIN_CA_VALIDITY: Duration = Duration::from_secs(60 * 60);
const MAX_CA_VALIDITY: Duration = Duration::from_secs(30 * 24 * 60 * 60);

/// Configuration error for egress proxy settings and allowlists.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum EgressConfigError {
    /// The allowlist string could not be parsed.
    #[error("invalid egress allowlist: {0}")]
    InvalidAllowlist(String),
    /// One allowlist entry was rejected by policy validation.
    #[error("invalid egress allowlist entry: {0}")]
    InvalidEntry(#[from] EgressPolicyError),
    /// A bounded setting is zero, too small, or too large.
    #[error("invalid egress setting {field}: {message}")]
    InvalidSetting {
        /// Bounded setting name.
        field: &'static str,
        /// Why the value was rejected.
        message: &'static str,
    },
}

/// Bounded egress proxy configuration. Defaults deny every destination and plaintext HTTP.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EgressConfig {
    /// Exact hostname/port allowlist entries.
    pub allowed: BTreeSet<EgressAllowEntry>,
    /// Allow explicit plaintext `http://` proxying for allowed destinations.
    ///
    /// Production deployments reject plaintext HTTP; HTTPS uses `CONNECT` interception.
    pub allow_plaintext_http: bool,
    /// Bound for proxy-side DNS resolution.
    pub dns_timeout: Duration,
    /// Bound for connecting to a pinned upstream address.
    pub connect_timeout: Duration,
    /// Bound for one complete proxied request/response exchange.
    pub request_timeout: Duration,
    /// Maximum concurrently handled connections per session proxy.
    pub max_connections: usize,
    /// Maximum request-header bytes accepted from the sandbox.
    pub max_header_bytes: usize,
    /// Maximum request-body bytes forwarded upstream.
    pub max_request_bytes: usize,
    /// Maximum response-body bytes returned to the sandbox.
    pub max_response_bytes: usize,
    /// Validity period of the ephemeral per-session CA and leaf certificates.
    pub ca_validity: Duration,
    /// Listener port bound on the per-session network gateway address. `0` selects an
    /// ephemeral port for tests; production worker config requires a fixed port (`>= 1024`) so
    /// the host firewall prerequisite can permit only the proxy port.
    pub proxy_port: u16,
}

impl Default for EgressConfig {
    fn default() -> Self {
        Self {
            allowed: BTreeSet::new(),
            allow_plaintext_http: false,
            dns_timeout: DEFAULT_EGRESS_DNS_TIMEOUT,
            connect_timeout: DEFAULT_EGRESS_CONNECT_TIMEOUT,
            request_timeout: DEFAULT_EGRESS_REQUEST_TIMEOUT,
            max_connections: DEFAULT_EGRESS_MAX_CONNECTIONS,
            max_header_bytes: DEFAULT_EGRESS_MAX_HEADER_BYTES,
            max_request_bytes: DEFAULT_EGRESS_MAX_REQUEST_BYTES,
            max_response_bytes: DEFAULT_EGRESS_MAX_RESPONSE_BYTES,
            ca_validity: DEFAULT_EGRESS_CA_VALIDITY,
            proxy_port: DEFAULT_EGRESS_PROXY_PORT,
        }
    }
}

impl EgressConfig {
    /// Adds an exact allowlist entry.
    pub fn allow_entry(&mut self, entry: EgressAllowEntry) {
        self.allowed.insert(entry);
    }

    /// Allows HTTPS on port 443 for one exact hostname.
    pub fn allow_https(&mut self, host: &str) -> Result<(), EgressConfigError> {
        self.allowed.insert(EgressAllowEntry::https(host)?);
        Ok(())
    }

    /// Builds a deny-by-default policy from the configured allowlist.
    #[must_use]
    pub fn policy(&self) -> EgressPolicy {
        let mut policy = EgressPolicy::new();
        for entry in &self.allowed {
            policy.allow_entry(entry.clone());
        }
        policy
    }

    /// Validates every bounded setting and allowlist entry.
    pub fn validate(&self) -> Result<(), EgressConfigError> {
        for entry in &self.allowed {
            EgressAllowEntry::new(entry.host(), entry.port())?;
        }
        check_range(
            "dns_timeout",
            self.dns_timeout,
            MIN_TIMEOUT,
            MAX_DNS_TIMEOUT,
        )?;
        check_range(
            "connect_timeout",
            self.connect_timeout,
            MIN_TIMEOUT,
            MAX_CONNECT_TIMEOUT,
        )?;
        check_range(
            "request_timeout",
            self.request_timeout,
            MIN_TIMEOUT,
            MAX_REQUEST_TIMEOUT,
        )?;
        check_count(
            "max_connections",
            self.max_connections,
            1,
            MAX_CONNECTIONS_LIMIT,
        )?;
        check_count(
            "max_header_bytes",
            self.max_header_bytes,
            MIN_HEADER_BYTES,
            MAX_HEADER_BYTES_LIMIT,
        )?;
        check_count(
            "max_request_bytes",
            self.max_request_bytes,
            MIN_BODY_BYTES,
            MAX_REQUEST_BYTES_LIMIT,
        )?;
        check_count(
            "max_response_bytes",
            self.max_response_bytes,
            MIN_BODY_BYTES,
            MAX_RESPONSE_BYTES_LIMIT,
        )?;
        check_range(
            "ca_validity",
            self.ca_validity,
            MIN_CA_VALIDITY,
            MAX_CA_VALIDITY,
        )?;
        if self.proxy_port != 0 && self.proxy_port < 1024 {
            return Err(EgressConfigError::InvalidSetting {
                field: "proxy_port",
                message: "must be 0 (ephemeral, tests only) or a fixed port >= 1024",
            });
        }
        Ok(())
    }
}

fn check_range(
    field: &'static str,
    value: Duration,
    minimum: Duration,
    maximum: Duration,
) -> Result<(), EgressConfigError> {
    if value < minimum || value > maximum {
        return Err(EgressConfigError::InvalidSetting {
            field,
            message: "value is outside the bounded range",
        });
    }
    Ok(())
}

fn check_count(
    field: &'static str,
    value: usize,
    minimum: usize,
    maximum: usize,
) -> Result<(), EgressConfigError> {
    if value < minimum || value > maximum {
        return Err(EgressConfigError::InvalidSetting {
            field,
            message: "value is outside the bounded range",
        });
    }
    Ok(())
}

/// Parses a comma-separated allowlist of exact `host` (port 443) or `host:port` entries.
pub fn parse_egress_allowlist(raw: &str) -> Result<BTreeSet<EgressAllowEntry>, EgressConfigError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(BTreeSet::new());
    }
    let mut entries = BTreeSet::new();
    for item in trimmed.split(',') {
        let item = item.trim();
        if item.is_empty() {
            return Err(EgressConfigError::InvalidAllowlist(
                "empty allowlist entry".to_owned(),
            ));
        }
        let (host, port) = match item.rsplit_once(':') {
            Some((host, port_text)) => {
                if host.contains(':') {
                    return Err(EgressConfigError::InvalidAllowlist(
                        "IP literals and IPv6 addresses are not allowed".to_owned(),
                    ));
                }
                let port = port_text.parse::<u16>().map_err(|_| {
                    EgressConfigError::InvalidAllowlist("port must be an integer".to_owned())
                })?;
                (host, Some(port))
            }
            None => (item, None),
        };
        let entry = match port {
            Some(port) => EgressAllowEntry::new(host, port)?,
            None => EgressAllowEntry::https(host)?,
        };
        entries.insert(entry);
    }
    Ok(entries)
}
