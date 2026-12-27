// SPDX-License-Identifier: Apache-2.0

//! Shared outbound URL policy and pinned HTTP client construction.
//!
//! Outbound requests to user-controlled URLs validate the URL against the
//! deployment profile and host allowlist, resolve the destination once with a
//! bounded timeout, reject non-global addresses in production unless the host
//! is allowlisted, and pin the checked addresses into the HTTP client so DNS
//! rebinding cannot redirect the connection after validation.
//!
//! Every client built here refuses redirects. Connection pooling stays
//! enabled: pooled keep-alive connections are bound to the socket address of
//! their pinned origin, and reusing one does not perform a new DNS lookup.

use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use ma_tls::ensure_crypto_provider;
use thiserror::Error;
use url::Url;

/// Failure classification for outbound URL validation and resolution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboundErrorKind {
    /// URL or address-policy rejection (permanent for the same input).
    Policy,
    /// Host resolution timeout, lookup failure, or empty answer.
    Resolution,
}

/// Failure from outbound URL validation or address resolution.
///
/// The message is operator-safe and contains no credentials.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
#[error("{message}")]
pub struct OutboundError {
    /// Failure classification.
    pub kind: OutboundErrorKind,
    /// Operator-safe failure message.
    pub message: String,
}

impl OutboundError {
    fn policy(message: impl Into<String>) -> Self {
        Self {
            kind: OutboundErrorKind::Policy,
            message: message.into(),
        }
    }

    fn resolution(message: impl Into<String>) -> Self {
        Self {
            kind: OutboundErrorKind::Resolution,
            message: message.into(),
        }
    }
}

/// Failure resolving a normalized host to socket addresses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum HostResolutionError {
    /// Resolution did not finish before the deadline.
    #[error("host resolution timed out")]
    TimedOut,
    /// The resolver failed to produce addresses.
    #[error("host could not be resolved")]
    Failed,
    /// The resolver returned no addresses.
    #[error("host resolved to no addresses")]
    Empty,
}

/// Timeouts configured on a pinned outbound HTTP client.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PinnedClientTimeouts {
    /// Overall request timeout enforced by the client, when present.
    pub timeout: Option<Duration>,
    /// TCP connect timeout enforced by the client, when present.
    pub connect_timeout: Option<Duration>,
}

/// Validates a user-controlled outbound URL (`mcp_server_url`, OAuth
/// `token_endpoint`, or ACP HTTP endpoint) against the deployment profile and
/// host allowlist.
pub fn validate_outbound_url(
    raw_url: &str,
    subject: &str,
    production: bool,
    allowed_hosts: &[String],
) -> Result<Url, OutboundError> {
    let parsed = Url::parse(raw_url)
        .map_err(|error| OutboundError::policy(format!("invalid {subject}: {error}")))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(OutboundError::policy(format!(
            "{subject} must use http or https"
        )));
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(OutboundError::policy(format!(
            "{subject} must not contain embedded credentials"
        )));
    }
    if parsed.fragment().is_some() {
        return Err(OutboundError::policy(format!(
            "{subject} must not contain a fragment"
        )));
    }
    if production && parsed.scheme() != "https" {
        return Err(OutboundError::policy(format!(
            "{subject} must use https in production"
        )));
    }
    let host = normalized_host(
        parsed
            .host_str()
            .ok_or_else(|| OutboundError::policy(format!("{subject} has no host")))?,
    );
    if production && is_private_or_local_host(&host) && !host_allowlisted(&host, allowed_hosts) {
        return Err(OutboundError::policy(format!(
            "{subject} targets a private or local host without an allowlist entry"
        )));
    }
    Ok(parsed)
}

/// Returns whether `ip` is a globally routable unicast address.
#[must_use]
pub fn is_public_ip(ip: IpAddr) -> bool {
    ma_domain::net::is_global_ip(ip)
}

/// Lowercases a host and trims trailing DNS root dots and IPv6 brackets.
#[must_use]
pub fn normalized_host(host: &str) -> String {
    let host = host.trim().to_ascii_lowercase();
    let host = host
        .strip_prefix('[')
        .and_then(|value| value.strip_suffix(']'))
        .unwrap_or(&host);
    host.trim_end_matches('.').to_owned()
}

/// Returns whether `host` matches an entry of `allowed_hosts` after
/// normalization.
#[must_use]
pub fn host_allowlisted(host: &str, allowed_hosts: &[String]) -> bool {
    let host = normalized_host(host);
    allowed_hosts
        .iter()
        .any(|allowed| normalized_host(allowed.trim()) == host)
}

fn is_private_or_local_host(host: &str) -> bool {
    let host = normalized_host(host);
    if host == "localhost" || host.ends_with(".localhost") || host == "localhost.localdomain" {
        return true;
    }
    if let Ok(ip) = host.parse::<IpAddr>() {
        return !is_public_ip(ip);
    }
    false
}

/// Resolves a normalized host (or literal IP) to socket addresses within
/// `timeout`.
pub async fn resolve_host(
    host: &str,
    port: u16,
    timeout: Duration,
) -> Result<Vec<SocketAddr>, HostResolutionError> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(vec![SocketAddr::new(ip, port)]);
    }
    let resolved = tokio::time::timeout(timeout, tokio::net::lookup_host((host, port)))
        .await
        .map_err(|_| HostResolutionError::TimedOut)?
        .map_err(|_| HostResolutionError::Failed)?;
    let addrs: Vec<SocketAddr> = resolved.collect();
    if addrs.is_empty() {
        return Err(HostResolutionError::Empty);
    }
    Ok(addrs)
}

/// Resolves a validated outbound URL to addresses and rejects non-global
/// destinations in production unless the host is allowlisted.
///
/// The returned addresses are intended for client-side DNS pinning so the
/// checked address is the connected address; `override_host` is the hostname
/// to pin them to (`None` for literal-IP hosts).
pub async fn resolve_outbound_addrs(
    parsed: &Url,
    subject: &str,
    production: bool,
    allowed_hosts: &[String],
    timeout: Duration,
) -> Result<(Vec<SocketAddr>, Option<String>), OutboundError> {
    let raw_host = parsed
        .host_str()
        .ok_or_else(|| OutboundError::policy(format!("{subject} has no host")))?;
    let host = normalized_host(raw_host);
    let port = parsed
        .port_or_known_default()
        .ok_or_else(|| OutboundError::policy(format!("{subject} has no port")))?;
    let address = resolve_host(&host, port, timeout)
        .await
        .map_err(|error| OutboundError::resolution(format!("{subject} {error}")))?;
    if production
        && !host_allowlisted(&host, allowed_hosts)
        && address.iter().any(|addr| !is_public_ip(addr.ip()))
    {
        return Err(OutboundError::policy(format!(
            "{subject} host resolves to a non-global address without an allowlist entry"
        )));
    }
    let is_literal_ip = host.parse::<IpAddr>().is_ok();
    let override_host = if is_literal_ip {
        None
    } else {
        Some(raw_host.to_ascii_lowercase())
    };
    Ok((address, override_host))
}

/// Builds the shared client builder with redirects disabled and DNS pinned to
/// the already-validated addresses.
///
/// The caller must finish with `build()`. Production code uses
/// [`build_pinned_http_client`]; tests use this builder to disable ambient
/// environment proxies for deterministic loopback assertions.
pub(crate) fn pinned_client_builder(
    override_host: Option<&str>,
    addrs: &[SocketAddr],
    timeouts: PinnedClientTimeouts,
) -> reqwest::ClientBuilder {
    let mut builder = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none());
    if let Some(timeout) = timeouts.timeout {
        builder = builder.timeout(timeout);
    }
    if let Some(connect_timeout) = timeouts.connect_timeout {
        builder = builder.connect_timeout(connect_timeout);
    }
    if let Some(host) = override_host {
        builder = builder.resolve_to_addrs(host, addrs);
    }
    builder
}

/// Builds an outbound HTTP client that never follows redirects and pins
/// `override_host` to the already-validated `addrs`.
///
/// Connection pooling keeps reqwest's defaults, so keep-alive connections can
/// be reused within an operation. A pooled connection is tied to the pinned
/// socket address of its origin; reuse does not re-resolve DNS or reach an
/// unchecked address.
pub fn build_pinned_http_client(
    override_host: Option<&str>,
    addrs: &[SocketAddr],
    timeouts: PinnedClientTimeouts,
) -> Result<reqwest::Client, reqwest::Error> {
    ensure_crypto_provider();
    pinned_client_builder(override_host, addrs, timeouts).build()
}
