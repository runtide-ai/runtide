// SPDX-License-Identifier: Apache-2.0

//! HTTP listener, public/enrollment URLs, deployment/isolation profiles, OIDC,
//! and pre-auth rate-limit configuration.

use std::net::SocketAddr;
use std::str::FromStr;

use ma_domain::authorization::IsolationProfile;

use super::ConfigError;
use super::check::rows::{SettingRow, push_optional, push_plain};
use super::env::{optional, parse_positive, parse_usize, validate_public_url};
use super::load::LoadedConfig;
use super::schema::{SettingSpec, plain};
use super::validate::{reject_non_loopback_http, require_https};

pub(crate) const ENV_BIND_ADDR: &str = "MA_BIND_ADDR";
pub(crate) const ENV_MAX_BODY_BYTES: &str = "MA_MAX_BODY_BYTES";
pub(crate) const ENV_SERVER_BASE_URL: &str = "MA_SERVER_BASE_URL";
pub(crate) const ENV_ENROLLMENT_BASE_URL: &str = "MA_ENROLLMENT_BASE_URL";
pub(crate) const ENV_CLI_BASE_URL: &str = "MA_BASE_URL";
pub(crate) const ENV_DEPLOYMENT_PROFILE: &str = "MA_DEPLOYMENT_PROFILE";
pub(crate) const ENV_ISOLATION_PROFILE: &str = "MA_ISOLATION_PROFILE";
pub(crate) const ENV_OIDC_ISSUER: &str = "MA_OIDC_ISSUER";
pub(crate) const ENV_OIDC_AUDIENCE: &str = "MA_OIDC_AUDIENCE";
pub(crate) const ENV_OIDC_JWKS_URI: &str = "MA_OIDC_JWKS_URI";
pub(crate) const ENV_OIDC_WORKSPACE_CLAIM: &str = "MA_OIDC_WORKSPACE_CLAIM";
pub(crate) const ENV_OIDC_ROLES_CLAIM: &str = "MA_OIDC_ROLES_CLAIM";
pub(crate) const ENV_OIDC_SUBJECT_CLAIM: &str = "MA_OIDC_SUBJECT_CLAIM";
pub(crate) const ENV_AUTH_RATE_LIMIT_PER_MINUTE: &str = "MA_AUTH_RATE_LIMIT_PER_MINUTE";
pub(crate) const ENV_AUTH_MAX_CONCURRENT: &str = "MA_AUTH_MAX_CONCURRENT";

const DEFAULT_BIND_ADDR: &str = "127.0.0.1:8080";
const DEFAULT_SERVER_BASE_URL: &str = "http://127.0.0.1:8080";
pub(super) const DEFAULT_MAX_BODY_BYTES: usize = 10 * 1024 * 1024;
pub(super) const DEFAULT_OIDC_WORKSPACE_CLAIM: &str = "workspace_id";
pub(super) const DEFAULT_OIDC_ROLES_CLAIM: &str = "roles";
pub(super) const DEFAULT_OIDC_SUBJECT_CLAIM: &str = "sub";
pub(super) const DEFAULT_AUTH_RATE_LIMIT_PER_MINUTE: u32 = 600;
pub(super) const DEFAULT_AUTH_MAX_CONCURRENT: u32 = 128;

/// Generic OIDC/JWT bearer authentication configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OidcConfig {
    /// Expected token issuer (`iss`).
    pub issuer: String,
    /// Expected token audience (`aud`).
    pub audience: String,
    /// JWKS document URL used to fetch RS256 signing keys.
    pub jwks_uri: String,
    /// Claim name carrying the workspace identifier.
    pub workspace_claim: String,
    /// Claim name carrying role names; OIDC role claims never grant Workspace
    /// roles (membership `principal_roles` is authoritative).
    pub roles_claim: String,
    /// Claim name carrying the external subject.
    pub subject_claim: String,
}

/// HTTP server listener, public URLs, deployment profiles, and authentication limits.
#[derive(Debug, Clone)]
pub struct HttpConfig {
    /// Address the HTTP listener binds to.
    pub bind_addr: SocketAddr,
    /// Maximum request body size in bytes.
    pub max_body_bytes: usize,
    /// Maximum concurrent accepted HTTP listener connections (`MA_HTTP_MAX_CONNECTIONS`).
    pub max_connections: u32,
    /// Deadline for reading a request head and for idle keep-alive connections
    /// (`MA_HTTP_HEADER_READ_TIMEOUT_SECONDS`).
    pub header_read_timeout_seconds: u64,
    /// Wall-clock deadline for reading a request body
    /// (`MA_HTTP_REQUEST_BODY_TIMEOUT_SECONDS`).
    pub request_body_timeout_seconds: u64,
    /// Public base URL used to build absolute server URLs such as enrollment links.
    pub server_base_url: String,
    /// Environment variable that supplied `server_base_url` (canonical name for the default).
    pub server_base_url_env: &'static str,
    /// Effective public base URL used to build user-profile enrollment links.
    pub enrollment_base_url: String,
    /// Environment variable that supplied `enrollment_base_url`.
    pub enrollment_base_url_env: &'static str,
    /// Deployment profile: `production` or `development`.
    pub deployment_profile: String,
    /// Deployment isolation profile (`MA_ISOLATION_PROFILE`).
    pub isolation_profile: IsolationProfile,
    /// Generic OIDC bearer authentication settings; `None` disables OIDC.
    pub oidc: Option<OidcConfig>,
    /// Per-client pre-auth request budget per minute (`MA_AUTH_RATE_LIMIT_PER_MINUTE`).
    pub auth_rate_limit_per_minute: u32,
    /// Global concurrent pre-auth attempts (`MA_AUTH_MAX_CONCURRENT`).
    pub auth_max_concurrent: u32,
}

/// Normalizes the configured OIDC issuer with the shared ASCII-space and
/// trailing-slash rules, then validates it as a public URL.
pub(crate) fn validate_oidc_issuer(value: &str) -> Result<String, ConfigError> {
    let issuer = ma_store::identity_global::normalize_oidc_issuer(value).map_err(|error| {
        ConfigError::Invalid {
            name: ENV_OIDC_ISSUER,
            reason: error.to_string(),
        }
    })?;
    validate_public_url(ENV_OIDC_ISSUER, &issuer)?;
    Ok(issuer)
}

fn parse_base_url(raw: String, env: &'static str) -> Result<String, ConfigError> {
    let base = raw.trim().trim_end_matches('/').to_owned();
    validate_public_url(env, &base)?;
    Ok(base)
}

fn parse_server_base_url<F>(lookup: &F) -> Result<(String, &'static str), ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    let (raw, env) = match optional(lookup, ENV_SERVER_BASE_URL) {
        Some(value) => (value, ENV_SERVER_BASE_URL),
        None => match optional(lookup, ENV_CLI_BASE_URL) {
            Some(value) => (value, ENV_CLI_BASE_URL),
            None => (DEFAULT_SERVER_BASE_URL.to_owned(), ENV_SERVER_BASE_URL),
        },
    };
    Ok((parse_base_url(raw, env)?, env))
}

fn parse_enrollment_base_url<F>(
    lookup: &F,
    server_base_url: &str,
    server_base_url_env: &'static str,
) -> Result<(String, &'static str), ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    match optional(lookup, ENV_ENROLLMENT_BASE_URL) {
        Some(value) => Ok((
            parse_base_url(value, ENV_ENROLLMENT_BASE_URL)?,
            ENV_ENROLLMENT_BASE_URL,
        )),
        None => Ok((server_base_url.to_owned(), server_base_url_env)),
    }
}

fn parse_isolation_profile<F>(lookup: &F) -> Result<IsolationProfile, ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    match optional(lookup, ENV_ISOLATION_PROFILE) {
        None => Ok(IsolationProfile::WorkspaceShared),
        Some(value) => IsolationProfile::parse(&value).ok_or_else(|| ConfigError::Invalid {
            name: ENV_ISOLATION_PROFILE,
            reason: format!(
                "expected workspace_shared, owner_scoped, or owner_scoped_strict, got {value:?}"
            ),
        }),
    }
}

fn parse_oidc<F>(lookup: &F) -> Result<Option<OidcConfig>, ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    let issuer = optional(lookup, ENV_OIDC_ISSUER);
    let audience = optional(lookup, ENV_OIDC_AUDIENCE);
    let jwks_uri = optional(lookup, ENV_OIDC_JWKS_URI);
    match (issuer, audience, jwks_uri) {
        (None, None, None) => Ok(None),
        (Some(issuer), Some(audience), Some(jwks_uri)) => {
            let issuer = validate_oidc_issuer(&issuer)?;
            validate_public_url(ENV_OIDC_JWKS_URI, &jwks_uri)?;
            Ok(Some(OidcConfig {
                issuer,
                audience,
                jwks_uri,
                workspace_claim: optional(lookup, ENV_OIDC_WORKSPACE_CLAIM)
                    .unwrap_or_else(|| DEFAULT_OIDC_WORKSPACE_CLAIM.to_owned()),
                roles_claim: optional(lookup, ENV_OIDC_ROLES_CLAIM)
                    .unwrap_or_else(|| DEFAULT_OIDC_ROLES_CLAIM.to_owned()),
                subject_claim: optional(lookup, ENV_OIDC_SUBJECT_CLAIM)
                    .unwrap_or_else(|| DEFAULT_OIDC_SUBJECT_CLAIM.to_owned()),
            }))
        }
        (issuer, audience, _jwks_uri) => {
            let name = if issuer.is_none() {
                ENV_OIDC_ISSUER
            } else if audience.is_none() {
                ENV_OIDC_AUDIENCE
            } else {
                ENV_OIDC_JWKS_URI
            };
            Err(ConfigError::Invalid {
                name,
                reason:
                    "MA_OIDC_ISSUER, MA_OIDC_AUDIENCE, and MA_OIDC_JWKS_URI must be set together"
                        .to_owned(),
            })
        }
    }
}

impl HttpConfig {
    /// Whether the server is running in the production deployment profile.
    #[must_use]
    pub fn is_production(&self) -> bool {
        self.deployment_profile == "production"
    }

    pub(super) fn parse<F>(lookup: &F) -> Result<Self, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let bind_raw =
            optional(lookup, ENV_BIND_ADDR).unwrap_or_else(|| DEFAULT_BIND_ADDR.to_owned());
        let bind_addr = SocketAddr::from_str(&bind_raw).map_err(|error| ConfigError::Invalid {
            name: ENV_BIND_ADDR,
            reason: error.to_string(),
        })?;
        let max_body_bytes = match optional(lookup, ENV_MAX_BODY_BYTES) {
            None => DEFAULT_MAX_BODY_BYTES,
            Some(value) => parse_usize(ENV_MAX_BODY_BYTES, &value)?,
        };
        if max_body_bytes == 0 {
            return Err(ConfigError::Invalid {
                name: ENV_MAX_BODY_BYTES,
                reason: "must be greater than zero".to_owned(),
            });
        }
        let transport = super::http_transport::HttpTransportConfig::parse(lookup)?;
        let max_connections = transport.max_connections;
        let header_read_timeout_seconds = transport.header_read_timeout_seconds;
        let request_body_timeout_seconds = transport.request_body_timeout_seconds;
        let (server_base_url, server_base_url_env) = parse_server_base_url(lookup)?;
        let (enrollment_base_url, enrollment_base_url_env) =
            parse_enrollment_base_url(lookup, &server_base_url, server_base_url_env)?;
        let deployment_profile =
            optional(lookup, ENV_DEPLOYMENT_PROFILE).unwrap_or_else(|| "production".to_owned());
        if !matches!(deployment_profile.as_str(), "production" | "development") {
            return Err(ConfigError::Invalid {
                name: ENV_DEPLOYMENT_PROFILE,
                reason: "expected production or development".to_owned(),
            });
        }
        let isolation_profile = parse_isolation_profile(lookup)?;
        let oidc = parse_oidc(lookup)?;
        let auth_rate_limit_per_minute = parse_positive::<u32>(
            ENV_AUTH_RATE_LIMIT_PER_MINUTE,
            optional(lookup, ENV_AUTH_RATE_LIMIT_PER_MINUTE),
            DEFAULT_AUTH_RATE_LIMIT_PER_MINUTE,
        )?;
        let auth_max_concurrent = parse_positive::<u32>(
            ENV_AUTH_MAX_CONCURRENT,
            optional(lookup, ENV_AUTH_MAX_CONCURRENT),
            DEFAULT_AUTH_MAX_CONCURRENT,
        )?;
        Ok(Self {
            bind_addr,
            max_body_bytes,
            max_connections,
            header_read_timeout_seconds,
            request_body_timeout_seconds,
            server_base_url,
            server_base_url_env,
            enrollment_base_url,
            enrollment_base_url_env,
            deployment_profile,
            isolation_profile,
            oidc,
            auth_rate_limit_per_minute,
            auth_max_concurrent,
        })
    }

    pub(super) fn validate_runtime(&self) -> Result<(), ConfigError> {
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
        if !self.is_production() {
            reject_non_loopback_http(self.server_base_url_env, &base_url)?;
            reject_non_loopback_http(self.enrollment_base_url_env, &enrollment_base_url)?;
            return Ok(());
        }
        require_https(self.server_base_url_env, &self.server_base_url)?;
        require_https(self.enrollment_base_url_env, &self.enrollment_base_url)?;
        if let Some(oidc) = &self.oidc {
            require_https(ENV_OIDC_ISSUER, &oidc.issuer)?;
            require_https(ENV_OIDC_JWKS_URI, &oidc.jwks_uri)?;
        }
        Ok(())
    }

    pub(super) fn push_rows(&self, rows: &mut Vec<SettingRow>, loaded: &LoadedConfig) {
        push_plain(rows, loaded, "bind_addr", self.bind_addr.to_string());
        push_plain(
            rows,
            loaded,
            "max_body_bytes",
            self.max_body_bytes.to_string(),
        );
        super::http_transport::HttpTransportConfig {
            max_connections: self.max_connections,
            header_read_timeout_seconds: self.header_read_timeout_seconds,
            request_body_timeout_seconds: self.request_body_timeout_seconds,
        }
        .push_rows(rows, loaded);
        push_plain(
            rows,
            loaded,
            "deployment_profile",
            self.deployment_profile.clone(),
        );
        push_plain(
            rows,
            loaded,
            "isolation_profile",
            self.isolation_profile.as_str(),
        );
        push_plain(
            rows,
            loaded,
            "server_base_url",
            self.server_base_url.clone(),
        );
        push_plain(
            rows,
            loaded,
            "enrollment_base_url",
            self.enrollment_base_url.clone(),
        );
        let oidc = self.oidc.as_ref();
        push_optional(
            rows,
            loaded,
            "oidc_issuer",
            oidc.map(|oidc| oidc.issuer.clone()),
        );
        push_optional(
            rows,
            loaded,
            "oidc_audience",
            oidc.map(|oidc| oidc.audience.clone()),
        );
        push_optional(
            rows,
            loaded,
            "oidc_jwks_uri",
            oidc.map(|oidc| oidc.jwks_uri.clone()),
        );
        push_optional(
            rows,
            loaded,
            "oidc_workspace_claim",
            oidc.map(|oidc| oidc.workspace_claim.clone()),
        );
        push_optional(
            rows,
            loaded,
            "oidc_roles_claim",
            oidc.map(|oidc| oidc.roles_claim.clone()),
        );
        push_optional(
            rows,
            loaded,
            "oidc_subject_claim",
            oidc.map(|oidc| oidc.subject_claim.clone()),
        );
        push_plain(
            rows,
            loaded,
            "auth_rate_limit_per_minute",
            self.auth_rate_limit_per_minute.to_string(),
        );
        push_plain(
            rows,
            loaded,
            "auth_max_concurrent",
            self.auth_max_concurrent.to_string(),
        );
    }
}

pub(crate) const SETTINGS: &[SettingSpec] = &[
    plain(
        "bind_addr",
        ENV_BIND_ADDR,
        "HTTP listen socket address, for example 0.0.0.0:8080.",
    ),
    plain(
        "max_body_bytes",
        ENV_MAX_BODY_BYTES,
        "Maximum HTTP request body size in bytes (must be positive).",
    ),
    plain(
        "deployment_profile",
        ENV_DEPLOYMENT_PROFILE,
        "Deployment profile: production or development.",
    ),
    plain(
        "isolation_profile",
        ENV_ISOLATION_PROFILE,
        "Deployment isolation profile: workspace_shared (default), owner_scoped, or owner_scoped_strict.",
    ),
    SettingSpec {
        key: "server_base_url",
        env: ENV_SERVER_BASE_URL,
        aliases: &[ENV_CLI_BASE_URL],
        secret: false,
        description: "Public base URL for absolute server URLs; falls back to MA_BASE_URL.",
    },
    plain(
        "enrollment_base_url",
        ENV_ENROLLMENT_BASE_URL,
        "Public base URL for user-profile enrollment links; defaults to server_base_url.",
    ),
    plain(
        "oidc_issuer",
        ENV_OIDC_ISSUER,
        "OIDC/JWT expected token issuer; set together with audience and JWKS URI.",
    ),
    plain(
        "oidc_audience",
        ENV_OIDC_AUDIENCE,
        "OIDC/JWT expected token audience.",
    ),
    plain(
        "oidc_jwks_uri",
        ENV_OIDC_JWKS_URI,
        "OIDC/JWT JWKS document URL used to fetch signing keys.",
    ),
    plain(
        "oidc_workspace_claim",
        ENV_OIDC_WORKSPACE_CLAIM,
        "OIDC claim name carrying the workspace identifier.",
    ),
    plain(
        "oidc_roles_claim",
        ENV_OIDC_ROLES_CLAIM,
        "OIDC claim name carrying role names.",
    ),
    plain(
        "oidc_subject_claim",
        ENV_OIDC_SUBJECT_CLAIM,
        "OIDC claim name carrying the external subject.",
    ),
    plain(
        "auth_rate_limit_per_minute",
        ENV_AUTH_RATE_LIMIT_PER_MINUTE,
        "Per-client pre-auth request budget per minute.",
    ),
    plain(
        "auth_max_concurrent",
        ENV_AUTH_MAX_CONCURRENT,
        "Global concurrent pre-auth attempts.",
    ),
];
