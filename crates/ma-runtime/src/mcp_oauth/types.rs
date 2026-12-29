// SPDX-License-Identifier: Apache-2.0

//! OAuth credential state, refresh configuration, and validation wire types.

use std::time::Duration;

use serde_json::{Value, json};
use time::OffsetDateTime;

use super::DEFAULT_OAUTH_TIMEOUT;
use super::parse::{form_encode, non_empty_string, parse_rfc3339};

/// Captured, scrubbed HTTP response used in validation diagnostics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapturedHttpResponse {
    /// HTTP status code.
    pub status_code: u16,
    /// Response `Content-Type` header value.
    pub content_type: String,
    /// Response body, truncated and with secrets scrubbed.
    pub body: String,
    /// Whether `body` was truncated.
    pub body_truncated: bool,
}

impl CapturedHttpResponse {
    /// Renders the capture as the wire JSON object.
    #[must_use]
    pub fn to_json(&self) -> Value {
        json!({
            "status_code": self.status_code,
            "content_type": self.content_type,
            "body": self.body,
            "body_truncated": self.body_truncated,
        })
    }
}

/// OAuth client authentication mode at the token endpoint.
#[derive(Clone)]
pub enum TokenEndpointAuth {
    /// Public client without a secret.
    None,
    /// `client_secret` form field.
    ClientSecretPost(String),
    /// HTTP Basic authentication using RFC 6749 encoding.
    ClientSecretBasic(String),
}

impl std::fmt::Debug for TokenEndpointAuth {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::None => write!(formatter, "None"),
            Self::ClientSecretPost(_) => write!(formatter, "ClientSecretPost(<redacted>)"),
            Self::ClientSecretBasic(_) => write!(formatter, "ClientSecretBasic(<redacted>)"),
        }
    }
}

/// Decrypted refresh configuration for an `mcp_oauth` credential.
#[derive(Clone)]
pub struct OAuthRefreshConfig {
    /// Refresh token sent to the token endpoint.
    pub refresh_token: String,
    /// OAuth token endpoint URL.
    pub token_endpoint: String,
    /// OAuth client identifier.
    pub client_id: String,
    /// Optional scope parameter.
    pub scope: Option<String>,
    /// Optional resource indicator.
    pub resource: Option<String>,
    /// Client authentication mode.
    pub auth: TokenEndpointAuth,
}

impl std::fmt::Debug for OAuthRefreshConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OAuthRefreshConfig")
            .field("refresh_token", &"<redacted>")
            .field("token_endpoint", &self.token_endpoint)
            .field("client_id", &self.client_id)
            .field("scope", &self.scope)
            .field("resource", &self.resource)
            .field("auth", &self.auth)
            .finish()
    }
}

impl OAuthRefreshConfig {
    pub(super) fn parse(value: &Value) -> Option<Self> {
        let object = value.as_object()?;
        let refresh_token = non_empty_string(object.get("refresh_token"))?;
        let token_endpoint = non_empty_string(object.get("token_endpoint"))?;
        let client_id = non_empty_string(object.get("client_id"))?;
        let auth_object = object.get("token_endpoint_auth")?.as_object()?;
        let auth = match auth_object.get("type").and_then(Value::as_str)? {
            "none" => TokenEndpointAuth::None,
            "client_secret_post" => TokenEndpointAuth::ClientSecretPost(non_empty_string(
                auth_object.get("client_secret"),
            )?),
            "client_secret_basic" => TokenEndpointAuth::ClientSecretBasic(non_empty_string(
                auth_object.get("client_secret"),
            )?),
            _ => return None,
        };
        Some(Self {
            refresh_token,
            token_endpoint,
            client_id,
            scope: non_empty_string(object.get("scope")),
            resource: non_empty_string(object.get("resource")),
            auth,
        })
    }
}

/// Parsed secret and public state of an `mcp_oauth` credential.
#[derive(Clone)]
pub struct OAuthCredentialState {
    /// Current access token, when present.
    pub access_token: Option<String>,
    /// Current access-token expiry, when present.
    pub expires_at: Option<OffsetDateTime>,
    /// Refresh configuration, when present and valid.
    pub refresh: Option<OAuthRefreshConfig>,
}

impl std::fmt::Debug for OAuthCredentialState {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OAuthCredentialState")
            .field(
                "access_token",
                &self.access_token.as_ref().map(|_| "<redacted>"),
            )
            .field("expires_at", &self.expires_at)
            .field("refresh", &self.refresh)
            .finish()
    }
}

impl OAuthCredentialState {
    /// Parses state from the credential's public projection and decrypted secret.
    #[must_use]
    pub fn parse(public: &Value, secret: &Value) -> Self {
        let access_token = secret
            .get("access_token")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(str::to_owned);
        let expires_at = public
            .get("expires_at")
            .and_then(Value::as_str)
            .or_else(|| secret.get("expires_at").and_then(Value::as_str))
            .and_then(parse_rfc3339);
        let refresh = secret.get("refresh").and_then(OAuthRefreshConfig::parse);
        Self {
            access_token,
            expires_at,
            refresh,
        }
    }

    /// Returns whether a refresh token is configured.
    #[must_use]
    pub fn has_refresh_token(&self) -> bool {
        self.refresh.is_some()
    }

    /// Collects secret values that must be scrubbed from captured responses.
    #[must_use]
    pub fn scrub_secrets(&self) -> Vec<String> {
        let mut secrets = Vec::new();
        if let Some(access_token) = &self.access_token {
            secrets.push(access_token.clone());
        }
        if let Some(refresh) = &self.refresh {
            secrets.push(refresh.refresh_token.clone());
            match &refresh.auth {
                TokenEndpointAuth::None => {}
                TokenEndpointAuth::ClientSecretPost(secret)
                | TokenEndpointAuth::ClientSecretBasic(secret) => {
                    secrets.push(secret.clone());
                    secrets.push(format!("{}:{}", refresh.client_id, secret));
                    secrets.push(format!(
                        "{}:{}",
                        form_encode(&refresh.client_id),
                        form_encode(secret)
                    ));
                }
            }
        }
        secrets
    }
}

/// Outcome of one refresh attempt.
#[derive(Debug, Clone)]
pub enum RefreshOutcome {
    /// A fresh (or already refreshed) access token is available.
    Succeeded {
        /// Usable access token.
        access_token: String,
        /// Access-token expiry when known.
        expires_at: Option<OffsetDateTime>,
        /// Whether another writer refreshed the credential first.
        already_fresh: bool,
    },
    /// The credential has no refresh configuration.
    NoRefreshToken {
        /// Existing access token, if any.
        access_token: Option<String>,
    },
    /// The token endpoint definitively rejected the refresh grant.
    Failed {
        /// Scrubbed response observation, when an HTTP response was received.
        http_response: Option<CapturedHttpResponse>,
    },
    /// The token endpoint was unreachable or returned a transient response.
    ConnectError {
        /// Scrubbed response observation, when an HTTP response was received.
        http_response: Option<CapturedHttpResponse>,
    },
    /// Another writer rotated or updated the credential concurrently.
    Conflict,
    /// The credential or its vault is no longer active.
    NotFound,
}

/// Timing configuration for the single-flight refresh lease.
#[derive(Debug, Clone)]
pub struct OAuthTiming {
    /// Lease time-to-live.
    pub lease_ttl: Duration,
    /// Heartbeat renewal interval.
    pub heartbeat_interval: Duration,
    /// Total time a waiter polls for a winner.
    pub wait_timeout: Duration,
    /// First waiter poll delay.
    pub wait_initial: Duration,
    /// Maximum waiter poll delay.
    pub wait_max: Duration,
}

impl Default for OAuthTiming {
    fn default() -> Self {
        Self {
            lease_ttl: Duration::from_secs(30),
            heartbeat_interval: Duration::from_secs(10),
            wait_timeout: Duration::from_secs(15),
            wait_initial: Duration::from_millis(25),
            wait_max: Duration::from_millis(250),
        }
    }
}

/// Deployment profile and host allowlist captured for validation handlers.
#[derive(Debug, Clone)]
pub struct OAuthRuntimeConfig {
    /// Whether production egress restrictions apply.
    pub production: bool,
    /// Host allowlist that overrides private-host blocking.
    pub allowed_hosts: Vec<String>,
    /// Outbound request timeout.
    pub timeout: Duration,
}

impl Default for OAuthRuntimeConfig {
    fn default() -> Self {
        Self {
            production: false,
            allowed_hosts: Vec::new(),
            timeout: DEFAULT_OAUTH_TIMEOUT,
        }
    }
}

impl OAuthRuntimeConfig {
    /// Builds a runtime configuration with a clamped outbound request timeout.
    #[must_use]
    pub fn new(production: bool, allowed_hosts: Vec<String>, timeout: Duration) -> Self {
        Self {
            production,
            allowed_hosts,
            timeout: timeout
                .min(DEFAULT_OAUTH_TIMEOUT)
                .max(Duration::from_millis(1)),
        }
    }
}
