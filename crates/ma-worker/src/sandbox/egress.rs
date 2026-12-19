// SPDX-License-Identifier: Apache-2.0

//! Egress policy and credential-injection seam for session containers (ADR 0040).
//!
//! The seam is pure decision logic plus a host-side credential resolver trait. It never places a
//! real credential in the sandbox: [`EgressPolicy::evaluate`] returns a logical
//! [`CredentialBinding`] and [`inject_credential`] resolves the secret only for the host-side
//! proxy. Defaults are deny-all and gateway-unavailable so callers fail closed.

mod ca;
mod config;
mod credentials;
pub(crate) mod proxy;
mod resolver;
mod upstream;

pub use ca::{EgressTlsError, EphemeralEgressCa};
pub use config::{EgressConfig, EgressConfigError, parse_egress_allowlist};
pub use credentials::{
    EgressCredentialScope, EgressCredentialStore, basic_authorization_secret,
    git_resource_credential_id,
};
pub use proxy::{EgressProxyError, EgressProxyIdentity, EgressProxySession};
pub use resolver::{EgressResolveError, EgressResolver, SystemEgressResolver};
pub use upstream::{
    EgressUpstream, ReqwestUpstream, UpstreamError, UpstreamRequest, UpstreamResponse,
};

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::net::IpAddr;

use async_trait::async_trait;
use ma_domain::net::is_global_ip;
use secrecy::{ExposeSecret, SecretString};
use thiserror::Error;

/// Default HTTPS port for allowlist entries and destinations.
pub const DEFAULT_HTTPS_PORT: u16 = 443;

/// Maximum DNS name length accepted for an allowlist entry.
const MAX_HOST_LENGTH: usize = 253;
/// Maximum length of one DNS label.
const MAX_DNS_LABEL_LENGTH: usize = 63;
/// Maximum length of a credential binding id.
const MAX_CREDENTIAL_ID_LENGTH: usize = 128;
/// Maximum length of an injected header name.
const MAX_HEADER_NAME_LENGTH: usize = 64;

/// Availability state of the host-side egress proxy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum EgressGatewayState {
    /// The proxy cannot enforce policy; every request is denied.
    #[default]
    Unavailable,
    /// The proxy is reachable and enforces the configured policy.
    Available,
}

impl EgressGatewayState {
    /// Whether the proxy can enforce policy.
    #[must_use]
    pub const fn is_available(self) -> bool {
        matches!(self, Self::Available)
    }
}

/// Configuration error for an egress allowlist or credential binding.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum EgressPolicyError {
    /// The host is not a valid lowercase-normalizable DNS hostname.
    #[error("egress allowlist host is invalid: {0}")]
    InvalidHost(&'static str),
    /// The port is zero.
    #[error("egress allowlist port must not be zero")]
    InvalidPort,
    /// The credential binding refers to a destination that is not allowlisted.
    #[error("egress destination is not allowlisted")]
    DestinationNotAllowlisted,
    /// A credential binding already exists for the destination.
    #[error("egress credential binding already exists for destination")]
    DuplicateCredentialBinding,
    /// The configured injection header is invalid or reserved.
    #[error("egress credential header is invalid: {0}")]
    InvalidCredentialHeader(&'static str),
    /// The credential binding id is invalid.
    #[error("egress credential id is invalid: {0}")]
    InvalidCredentialId(&'static str),
}

/// Why an egress request was denied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EgressDenyReason {
    /// The host-side egress proxy is unavailable; there is no direct fallback.
    ProxyUnavailable,
    /// The requested destination host is malformed or an IP literal.
    InvalidHost,
    /// The requested destination port is zero.
    InvalidPort,
    /// The exact host and port are not in the allowlist.
    HostNotAllowlisted,
    /// DNS resolution returned no addresses.
    UnresolvedHost,
    /// At least one resolved address is not globally routable (SSRF/private network).
    NonGlobalAddress,
}

/// Result of evaluating one egress request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EgressDecision {
    /// The proxy may forward the request; a logical binding names any host-side credential to
    /// inject. The returned binding never contains a secret value.
    Allow {
        /// Logical credential binding to resolve host-side, if any.
        credential: Option<CredentialBinding>,
    },
    /// The proxy must refuse the request without contacting the destination.
    Deny(EgressDenyReason),
}

/// A validated hostname and port allowed through the proxy.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct EgressAllowEntry {
    host: String,
    port: u16,
}

impl EgressAllowEntry {
    /// Creates an HTTPS allowlist entry on port 443.
    pub fn https(host: &str) -> Result<Self, EgressPolicyError> {
        Self::new(host, DEFAULT_HTTPS_PORT)
    }

    /// Creates an allowlist entry for an exact hostname and port.
    pub fn new(host: &str, port: u16) -> Result<Self, EgressPolicyError> {
        if port == 0 {
            return Err(EgressPolicyError::InvalidPort);
        }
        let host = normalize_host(host)?;
        Ok(Self { host, port })
    }

    /// The normalized lowercase hostname.
    #[must_use]
    pub fn host(&self) -> &str {
        &self.host
    }

    /// The allowed TCP port.
    #[must_use]
    pub fn port(&self) -> u16 {
        self.port
    }
}

/// A destination requested through the egress proxy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EgressDestination {
    /// Requested hostname. It is validated during evaluation.
    pub host: String,
    /// Requested TCP port (typically 443).
    pub port: u16,
}

impl EgressDestination {
    /// Creates an HTTPS destination on port 443.
    #[must_use]
    pub fn https(host: impl Into<String>) -> Self {
        Self {
            host: host.into(),
            port: DEFAULT_HTTPS_PORT,
        }
    }

    /// Creates a destination with an explicit port.
    #[must_use]
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        Self {
            host: host.into(),
            port,
        }
    }
}

/// Logical reference to a credential that the host-side proxy injects for one destination.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CredentialBinding {
    credential_id: String,
    header_name: String,
}

impl CredentialBinding {
    /// Default header for Git/API bearer-style credential injection.
    pub const DEFAULT_HEADER: &'static str = "authorization";

    /// Creates a binding that injects the default `Authorization` header.
    pub fn authorization(credential_id: impl Into<String>) -> Result<Self, EgressPolicyError> {
        Self::new(credential_id, Self::DEFAULT_HEADER)
    }

    /// Creates a binding for a validated credential id and HTTP header name.
    ///
    /// Header names are normalized to lowercase; reserved/hop-by-hop headers are rejected so a
    /// binding cannot alter routing or proxy control headers.
    pub fn new(
        credential_id: impl Into<String>,
        header_name: impl Into<String>,
    ) -> Result<Self, EgressPolicyError> {
        let credential_id = credential_id.into();
        validate_credential_id(&credential_id)?;
        let header_name = validate_header_name(&header_name.into())?;
        Ok(Self {
            credential_id,
            header_name,
        })
    }

    /// The opaque credential reference resolved only on the host side.
    #[must_use]
    pub fn credential_id(&self) -> &str {
        &self.credential_id
    }

    /// The lowercase HTTP header name the proxy replaces upstream.
    #[must_use]
    pub fn header_name(&self) -> &str {
        &self.header_name
    }
}

/// Host-side egress policy. The default policy allows nothing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EgressPolicy {
    allowed: BTreeSet<EgressAllowEntry>,
    credentials: BTreeMap<EgressAllowEntry, CredentialBinding>,
}

impl EgressPolicy {
    /// Creates an empty deny-all policy.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds one already validated allowlist entry.
    pub fn allow_entry(&mut self, entry: EgressAllowEntry) {
        self.allowed.insert(entry);
    }

    /// Allows HTTPS port 443 for an exact hostname.
    pub fn allow_https(&mut self, host: &str) -> Result<(), EgressPolicyError> {
        let entry = EgressAllowEntry::https(host)?;
        self.allowed.insert(entry);
        Ok(())
    }

    /// Allows HTTPS port 443 for an exact hostname and binds a credential to it.
    pub fn allow_https_with_credential(
        &mut self,
        host: &str,
        binding: CredentialBinding,
    ) -> Result<(), EgressPolicyError> {
        let entry = EgressAllowEntry::https(host)?;
        self.allowed.insert(entry.clone());
        self.bind_credential(entry, binding)
    }

    /// Binds a credential to an allowlisted destination; duplicate bindings are rejected.
    pub fn bind_credential(
        &mut self,
        entry: EgressAllowEntry,
        binding: CredentialBinding,
    ) -> Result<(), EgressPolicyError> {
        if !self.allowed.contains(&entry) {
            return Err(EgressPolicyError::DestinationNotAllowlisted);
        }
        if self.credentials.contains_key(&entry) {
            return Err(EgressPolicyError::DuplicateCredentialBinding);
        }
        self.credentials.insert(entry, binding);
        Ok(())
    }

    /// Returns the credential binding for an allowlisted destination, if configured.
    #[must_use]
    pub fn credential_for(&self, entry: &EgressAllowEntry) -> Option<&CredentialBinding> {
        self.credentials.get(entry)
    }

    /// Evaluates one destination against the policy.
    ///
    /// Checks run in fail-closed order: the gateway must be available, the host must be a valid
    /// non-IP hostname, the exact host/port must be allowlisted, DNS must have produced at least
    /// one address, and every resolved address must be globally routable. The caller must connect
    /// only to the checked addresses.
    #[must_use]
    pub fn evaluate(
        &self,
        destination: &EgressDestination,
        gateway: EgressGatewayState,
        resolved_addresses: &[IpAddr],
    ) -> EgressDecision {
        if !gateway.is_available() {
            return EgressDecision::Deny(EgressDenyReason::ProxyUnavailable);
        }
        let host = match normalize_host(&destination.host) {
            Ok(host) => host,
            Err(_) => return EgressDecision::Deny(EgressDenyReason::InvalidHost),
        };
        if destination.port == 0 {
            return EgressDecision::Deny(EgressDenyReason::InvalidPort);
        }
        let entry = EgressAllowEntry {
            host,
            port: destination.port,
        };
        if !self.allowed.contains(&entry) {
            return EgressDecision::Deny(EgressDenyReason::HostNotAllowlisted);
        }
        if resolved_addresses.is_empty() {
            return EgressDecision::Deny(EgressDenyReason::UnresolvedHost);
        }
        if resolved_addresses.iter().any(|ip| !is_global_ip(*ip)) {
            return EgressDecision::Deny(EgressDenyReason::NonGlobalAddress);
        }
        EgressDecision::Allow {
            credential: self.credentials.get(&entry).cloned(),
        }
    }
}

/// Host-side gateway seam for the credential-injecting egress proxy.
#[async_trait]
pub trait EgressGateway: Send + Sync {
    /// Reports whether the proxy can enforce policy; unavailable fails closed.
    async fn state(&self) -> EgressGatewayState;
    /// Returns the policy enforced for every proxied request.
    fn policy(&self) -> &EgressPolicy;
}

/// Error resolving a credential binding on the host side.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum EgressError {
    /// The credential is not available for this binding.
    #[error("egress credential is unavailable")]
    CredentialUnavailable,
    /// The binding is not supported by the provider.
    #[error("egress credential binding is unsupported")]
    UnsupportedBinding,
}

/// Host-side credential resolver used by the egress proxy.
///
/// Implementations retrieve secrets scoped to the session/workspace and claim generation. The
/// returned secret is held only by the trusted proxy and must never enter the sandbox, logs, or
/// events.
pub trait EgressCredentialProvider: Send + Sync {
    /// Resolves the secret value for `binding`.
    fn resolve(&self, binding: &CredentialBinding) -> Result<SecretString, EgressError>;
}

/// Authored header injected into an upstream request by the host-side proxy.
///
/// `Debug` output redacts the secret value.
#[derive(Clone)]
pub struct InjectedCredential {
    header_name: String,
    header_value: SecretString,
}

impl fmt::Debug for InjectedCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InjectedCredential")
            .field("header_name", &self.header_name)
            .field("header_value", &"<redacted>")
            .finish()
    }
}

impl InjectedCredential {
    /// The upstream header name the proxy must replace.
    #[must_use]
    pub fn header_name(&self) -> &str {
        &self.header_name
    }

    /// Exposes the secret header value to the host-side proxy only.
    #[must_use]
    pub fn expose_header_value(&self) -> &str {
        self.header_value.expose_secret()
    }
}

/// Resolves a binding through the host-side provider and returns the injectable header.
///
/// The sandbox never receives this value; it is applied by the proxy after destination and
/// allowlist validation.
pub fn inject_credential(
    provider: &dyn EgressCredentialProvider,
    binding: &CredentialBinding,
) -> Result<InjectedCredential, EgressError> {
    let header_value = provider.resolve(binding)?;
    Ok(InjectedCredential {
        header_name: binding.header_name().to_owned(),
        header_value,
    })
}

fn normalize_host(raw: &str) -> Result<String, EgressPolicyError> {
    if raw.is_empty() || raw.len() > MAX_HOST_LENGTH || !raw.is_ascii() {
        return Err(EgressPolicyError::InvalidHost(
            "must be a 1-253 character ASCII hostname",
        ));
    }
    if raw.trim() != raw || raw.ends_with('.') || raw.starts_with('.') {
        return Err(EgressPolicyError::InvalidHost(
            "must not contain surrounding whitespace or empty labels",
        ));
    }
    if raw.parse::<IpAddr>().is_ok() {
        return Err(EgressPolicyError::InvalidHost(
            "IP literals are not allowed; allowlist hostnames",
        ));
    }
    let host = raw.to_ascii_lowercase();
    let labels: Vec<&str> = host.split('.').collect();
    if labels.len() < 2 {
        return Err(EgressPolicyError::InvalidHost(
            "must contain at least one dot",
        ));
    }
    for label in labels {
        if label.is_empty()
            || label.len() > MAX_DNS_LABEL_LENGTH
            || label.starts_with('-')
            || label.ends_with('-')
            || !label
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        {
            return Err(EgressPolicyError::InvalidHost(
                "contains an invalid DNS label",
            ));
        }
    }
    Ok(host)
}

fn validate_credential_id(value: &str) -> Result<(), EgressPolicyError> {
    if value.is_empty()
        || value.len() > MAX_CREDENTIAL_ID_LENGTH
        || !value.is_ascii()
        || value.bytes().any(|byte| {
            !(byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':' | b'/'))
        })
    {
        return Err(EgressPolicyError::InvalidCredentialId(
            "must be 1-128 ASCII letters, digits, or -_.:/",
        ));
    }
    Ok(())
}

fn validate_header_name(raw: &str) -> Result<String, EgressPolicyError> {
    if raw.is_empty() || raw.len() > MAX_HEADER_NAME_LENGTH || !raw.is_ascii() {
        return Err(EgressPolicyError::InvalidCredentialHeader(
            "must be a 1-64 character ASCII header name",
        ));
    }
    let name = raw.to_ascii_lowercase();
    if !name
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Err(EgressPolicyError::InvalidCredentialHeader(
            "contains unsupported characters",
        ));
    }
    if matches!(
        name.as_str(),
        "host"
            | "content-length"
            | "transfer-encoding"
            | "connection"
            | "upgrade"
            | "te"
            | "trailer"
            | "keep-alive"
            | "proxy-authorization"
            | "proxy-authenticate"
            | "proxy-connection"
            | "cookie"
    ) {
        return Err(EgressPolicyError::InvalidCredentialHeader(
            "reserved or hop-by-hop headers cannot be injection targets",
        ));
    }
    Ok(name)
}
