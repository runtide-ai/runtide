// SPDX-License-Identifier: Apache-2.0

//! Shared MCP OAuth refresh exchange, guarded HTTP, and validation probes.

mod timeout;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use ma_harness::mcp;
use ma_store::Store;
use ma_store::kms::Kms;
use ma_store::vaults::{CommitRotatedOutcome, CredentialRow, RotatedOAuthToken};
use serde_json::{Map, Value, json};
use std::sync::Arc;
use std::time::Duration;
use time::OffsetDateTime;

/// Default outbound timeout for OAuth refresh and validation probes.
pub const DEFAULT_OAUTH_TIMEOUT: Duration = Duration::from_secs(10);
/// Maximum captured response body length in characters.
pub const MAX_CAPTURE_CHARS: usize = 2048;
const MAX_TOKEN_PARSE_BYTES: usize = 8 * 1024;
const MAX_PROBE_READ_BYTES: usize = 8 * 1024;
const TEN_YEARS_SECONDS: i64 = 10 * 365 * 24 * 60 * 60;
const SLACK_PERMANENT_ERRORS: &[&str] = &[
    "invalid_refresh_token",
    "invalid_grant",
    "invalid_client",
    "invalid_auth",
    "account_inactive",
    "token_revoked",
    "unauthorized_client",
];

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
    fn parse(value: &Value) -> Option<Self> {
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

/// Cancellation-safe guard for an active OAuth refresh lease and its heartbeat task.
///
/// Dropping this guard (for example when an enclosing `tokio::select!` cancels
/// an in-flight refresh on `user.interrupt` or harness lease loss) immediately
/// aborts the heartbeat task and schedules a best-effort lease release so the
/// credential cannot remain locked indefinitely.
struct RefreshLeaseGuard {
    heartbeat: tokio::task::JoinHandle<()>,
    store: Store,
    workspace_id: String,
    vault_id: String,
    credential_id: String,
    owner: String,
    released: bool,
}

impl RefreshLeaseGuard {
    async fn release(mut self) {
        self.heartbeat.abort();
        self.released = true;
        let _ = self
            .store
            .release_credential_refresh_lease(
                &self.workspace_id,
                &self.vault_id,
                &self.credential_id,
                &self.owner,
            )
            .await;
    }
}

impl Drop for RefreshLeaseGuard {
    fn drop(&mut self) {
        self.heartbeat.abort();
        if !self.released
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            let store = self.store.clone();
            let workspace_id = self.workspace_id.clone();
            let vault_id = self.vault_id.clone();
            let credential_id = self.credential_id.clone();
            let owner = self.owner.clone();
            handle.spawn(async move {
                let _ = store
                    .release_credential_refresh_lease(
                        &workspace_id,
                        &vault_id,
                        &credential_id,
                        &owner,
                    )
                    .await;
            });
        }
    }
}

/// Shared service for guarded OAuth refresh exchanges and MCP probes.
#[derive(Clone)]
pub struct McpOAuthService {
    store: Store,
    kms: Arc<dyn Kms>,
    production: bool,
    allowed_hosts: Vec<String>,
    timeout: Duration,
    timing: OAuthTiming,
}

impl std::fmt::Debug for McpOAuthService {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("McpOAuthService")
            .field("production", &self.production)
            .field("allowed_hosts", &self.allowed_hosts)
            .field("timeout", &self.timeout)
            .field("timing", &self.timing)
            .finish_non_exhaustive()
    }
}

impl McpOAuthService {
    /// Creates a service bound to the store, KMS, and egress policy.
    #[must_use]
    pub fn new(
        store: Store,
        kms: Arc<dyn Kms>,
        production: bool,
        allowed_hosts: Vec<String>,
        timeout: Duration,
    ) -> Self {
        Self {
            store,
            kms,
            production,
            allowed_hosts,
            timeout,
            timing: OAuthTiming::default(),
        }
    }

    /// Overrides the single-flight lease timing (used by tests).
    #[must_use]
    pub fn with_timing(mut self, timing: OAuthTiming) -> Self {
        self.timing = timing;
        self
    }

    /// Refreshes an `mcp_oauth` credential using single-flight DB leasing.
    ///
    /// A caller that passes the stale access token / expiry it observed gets
    /// the committed winner when another writer already rotated the token.
    /// The rotated token is persisted before it is returned; a commit
    /// conflict never dispatches the consumed refresh token.
    #[allow(clippy::too_many_arguments)]
    pub async fn refresh_credential(
        &self,
        workspace_id: &str,
        vault_id: &str,
        credential_id: &str,
        stale_access_token: Option<&str>,
        stale_expires_at: Option<OffsetDateTime>,
        actor: &str,
    ) -> Result<RefreshOutcome, ma_store::StoreError> {
        let Some((initial_row, initial_state)) = self
            .load_active_state(workspace_id, vault_id, credential_id)
            .await?
        else {
            return Ok(RefreshOutcome::NotFound);
        };
        if initial_row.auth_type != "mcp_oauth" {
            return Ok(RefreshOutcome::NoRefreshToken {
                access_token: initial_state.access_token,
            });
        }
        if let Some(winner) =
            self.winner_if_advanced(&initial_state, stale_access_token, stale_expires_at)
        {
            return Ok(winner);
        }
        if initial_state.refresh.is_none() {
            return Ok(RefreshOutcome::NoRefreshToken {
                access_token: initial_state.access_token,
            });
        }
        let owner = format!("mcp-oauth-{}", uuid::Uuid::now_v7().simple());
        let deadline = tokio::time::Instant::now() + self.timing.wait_timeout;
        let mut wait = self.timing.wait_initial;
        let mut current_row = initial_row;
        let mut current_state = initial_state;
        loop {
            let Some(claimed) = self
                .store
                .claim_credential_refresh_lease(
                    workspace_id,
                    vault_id,
                    credential_id,
                    &current_row.secret_nonce,
                    &current_row.secret_ciphertext,
                    &owner,
                    self.timing.lease_ttl,
                )
                .await?
            else {
                let Some((next_row, next_state)) = self
                    .load_active_state(workspace_id, vault_id, credential_id)
                    .await?
                else {
                    return Ok(RefreshOutcome::NotFound);
                };
                if let Some(winner) =
                    self.winner_if_advanced(&next_state, stale_access_token, stale_expires_at)
                {
                    return Ok(winner);
                }
                if next_row.secret_nonce != current_row.secret_nonce
                    || next_row.secret_ciphertext != current_row.secret_ciphertext
                {
                    return Ok(RefreshOutcome::Conflict);
                }
                if next_state.refresh.is_none() {
                    return Ok(RefreshOutcome::NoRefreshToken {
                        access_token: next_state.access_token,
                    });
                }
                if tokio::time::Instant::now() >= deadline {
                    return Ok(RefreshOutcome::ConnectError {
                        http_response: None,
                    });
                }
                tokio::time::sleep(wait).await;
                wait = (wait * 2).min(self.timing.wait_max);
                current_row = next_row;
                current_state = next_state;
                continue;
            };
            let Some(refresh) = current_state.refresh.clone() else {
                let _ = self
                    .store
                    .release_credential_refresh_lease(workspace_id, vault_id, credential_id, &owner)
                    .await;
                return Ok(RefreshOutcome::NoRefreshToken {
                    access_token: current_state.access_token,
                });
            };
            let guard = RefreshLeaseGuard {
                heartbeat: self.spawn_heartbeat(workspace_id, vault_id, credential_id, &owner),
                store: self.store.clone(),
                workspace_id: workspace_id.to_owned(),
                vault_id: vault_id.to_owned(),
                credential_id: credential_id.to_owned(),
                owner: owner.clone(),
                released: false,
            };
            let result = self
                .exchange_and_commit(
                    workspace_id,
                    vault_id,
                    credential_id,
                    &claimed,
                    &current_state,
                    &refresh,
                    stale_access_token,
                    stale_expires_at,
                    &owner,
                    actor,
                )
                .await;
            guard.release().await;
            return result;
        }
    }

    /// Sends one MCP `initialize` JSON-RPC probe with the supplied bearer.
    ///
    /// Returns `None` for transport, DNS, timeout, or egress failures; HTTP
    /// responses are captured and scrubbed with `secrets`.
    pub async fn probe_mcp_initialize(
        &self,
        mcp_server_url: &str,
        bearer: Option<&str>,
        secrets: &[String],
    ) -> Option<CapturedHttpResponse> {
        let body = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": "credential-validation",
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {
                    "name": "runtide",
                    "version": "credential-validation"
                }
            }
        }))
        .ok()?;
        let mut headers = vec![
            ("content-type", "application/json".to_owned()),
            ("accept", "application/json, text/event-stream".to_owned()),
        ];
        if let Some(token) = bearer.filter(|value| !value.is_empty()) {
            headers.push(("authorization", format!("Bearer {token}")));
        }
        let response = self
            .guarded_post(
                mcp_server_url,
                "MCP server URL",
                &headers,
                &body,
                MAX_PROBE_READ_BYTES,
            )
            .await?;
        Some(self.capture_response(&response, secrets))
    }

    async fn load_active_state(
        &self,
        workspace_id: &str,
        vault_id: &str,
        credential_id: &str,
    ) -> Result<Option<(CredentialRow, OAuthCredentialState)>, ma_store::StoreError> {
        let Some(row) = self
            .store
            .load_active_credential(workspace_id, vault_id, credential_id)
            .await?
        else {
            return Ok(None);
        };
        let secret = self
            .store
            .decrypt_credential_secret(workspace_id, &row, self.kms.as_ref())
            .await?;
        let state = OAuthCredentialState::parse(&row.auth_public, &secret);
        Ok(Some((row, state)))
    }

    fn winner_if_advanced(
        &self,
        state: &OAuthCredentialState,
        stale_access_token: Option<&str>,
        stale_expires_at: Option<OffsetDateTime>,
    ) -> Option<RefreshOutcome> {
        if !token_or_expiry_advanced(state, stale_access_token, stale_expires_at) {
            return None;
        }
        let access_token = state.access_token.clone()?;
        Some(RefreshOutcome::Succeeded {
            access_token,
            expires_at: state.expires_at,
            already_fresh: true,
        })
    }

    fn spawn_heartbeat(
        &self,
        workspace_id: &str,
        vault_id: &str,
        credential_id: &str,
        owner: &str,
    ) -> tokio::task::JoinHandle<()> {
        let store = self.store.clone();
        let workspace_id = workspace_id.to_owned();
        let vault_id = vault_id.to_owned();
        let credential_id = credential_id.to_owned();
        let owner = owner.to_owned();
        let ttl = self.timing.lease_ttl;
        let interval = self
            .timing
            .heartbeat_interval
            .min(self.timing.lease_ttl / 2)
            .max(Duration::from_millis(1));
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await;
            loop {
                ticker.tick().await;
                // `tokio::spawn` does not inherit task-local state; re-enter
                // the workspace RLS context so the lease renewal matches rows
                // when the server connects under a restricted application role.
                let renewed = ma_store::rls::with_workspace_context(
                    workspace_id.clone(),
                    store.renew_credential_refresh_lease(
                        &workspace_id,
                        &vault_id,
                        &credential_id,
                        &owner,
                        ttl,
                    ),
                )
                .await;
                match renewed {
                    Ok(true) => {}
                    _ => break,
                }
            }
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn exchange_and_commit(
        &self,
        workspace_id: &str,
        vault_id: &str,
        credential_id: &str,
        claimed: &CredentialRow,
        state: &OAuthCredentialState,
        refresh: &OAuthRefreshConfig,
        stale_access_token: Option<&str>,
        stale_expires_at: Option<OffsetDateTime>,
        owner: &str,
        actor: &str,
    ) -> Result<RefreshOutcome, ma_store::StoreError> {
        let (body, headers, scrub) = build_refresh_request(refresh, state);
        let response = self
            .guarded_post(
                &refresh.token_endpoint,
                "OAuth token endpoint",
                &headers,
                &body,
                MAX_TOKEN_PARSE_BYTES,
            )
            .await;
        let Some(response) = response else {
            return Ok(RefreshOutcome::ConnectError {
                http_response: None,
            });
        };
        if response.status_code >= 200 && response.status_code < 300 {
            let parsed = parse_token_body(&response.text, response.read_truncated);
            let mut capture = self.capture_response(&response, &scrub);
            capture.body = "[redacted]".to_owned();
            capture.body_truncated = false;
            return match parsed {
                ParsedExchange::Issued(rotated) => {
                    self.commit_rotation(
                        workspace_id,
                        vault_id,
                        credential_id,
                        claimed,
                        &rotated,
                        stale_access_token,
                        stale_expires_at,
                        owner,
                        actor,
                    )
                    .await
                }
                ParsedExchange::Failed => Ok(RefreshOutcome::Failed {
                    http_response: Some(capture),
                }),
                ParsedExchange::ConnectError => Ok(RefreshOutcome::ConnectError {
                    http_response: Some(capture),
                }),
            };
        }
        let capture = self.capture_response(&response, &scrub);
        let outcome = if response.status_code == 429 || response.status_code >= 500 {
            RefreshOutcome::ConnectError {
                http_response: Some(capture),
            }
        } else if (400..500).contains(&response.status_code) {
            RefreshOutcome::Failed {
                http_response: Some(capture),
            }
        } else {
            RefreshOutcome::ConnectError {
                http_response: Some(capture),
            }
        };
        Ok(outcome)
    }

    #[allow(clippy::too_many_arguments)]
    async fn commit_rotation(
        &self,
        workspace_id: &str,
        vault_id: &str,
        credential_id: &str,
        claimed: &CredentialRow,
        rotated: &RotatedOAuthToken,
        stale_access_token: Option<&str>,
        stale_expires_at: Option<OffsetDateTime>,
        owner: &str,
        actor: &str,
    ) -> Result<RefreshOutcome, ma_store::StoreError> {
        match self
            .store
            .commit_rotated_oauth_token(
                workspace_id,
                vault_id,
                credential_id,
                &claimed.secret_nonce,
                &claimed.secret_ciphertext,
                owner,
                rotated,
                self.kms.as_ref(),
                actor,
            )
            .await?
        {
            CommitRotatedOutcome::Committed(_) => Ok(RefreshOutcome::Succeeded {
                access_token: rotated.access_token.clone(),
                expires_at: rotated.expires_at,
                already_fresh: false,
            }),
            CommitRotatedOutcome::NotFound => Ok(RefreshOutcome::NotFound),
            CommitRotatedOutcome::Conflict => {
                let Some((_, state)) = self
                    .load_active_state(workspace_id, vault_id, credential_id)
                    .await?
                else {
                    return Ok(RefreshOutcome::NotFound);
                };
                Ok(self
                    .winner_if_advanced(&state, stale_access_token, stale_expires_at)
                    .unwrap_or(RefreshOutcome::Conflict))
            }
        }
    }

    async fn guarded_post(
        &self,
        raw_url: &str,
        subject: &str,
        headers: &[(&str, String)],
        body: &str,
        max_read_bytes: usize,
    ) -> Option<HttpResponseData> {
        let parsed =
            mcp::validate_outbound_url(raw_url, subject, self.production, &self.allowed_hosts)
                .ok()?;
        let (addrs, override_host) = mcp::resolve_outbound_addrs(
            &parsed,
            subject,
            self.production,
            &self.allowed_hosts,
            self.timeout,
        )
        .await
        .ok()?;
        ma_tls::ensure_crypto_provider();
        let mut builder = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .pool_max_idle_per_host(0)
            .timeout(self.timeout);
        if let Some(override_host) = override_host {
            builder = builder.resolve_to_addrs(&override_host, &addrs);
        }
        let client = builder.build().ok()?;
        let mut request = client.post(parsed);
        for (name, value) in headers {
            request = request.header(*name, value.as_str());
        }
        let send = async {
            let response = request.body(body.to_owned()).send().await.ok()?;
            let status_code = response.status().as_u16();
            let content_type = response
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                .unwrap_or("")
                .to_owned();
            let mut response = response;
            let mut bytes = Vec::new();
            let mut read_truncated = false;
            loop {
                match response.chunk().await {
                    Ok(Some(chunk)) => {
                        let remaining = max_read_bytes.saturating_sub(bytes.len());
                        if chunk.len() > remaining {
                            bytes.extend_from_slice(&chunk[..remaining]);
                            read_truncated = true;
                            break;
                        }
                        bytes.extend_from_slice(&chunk);
                    }
                    Ok(None) => break,
                    Err(_) => return None,
                }
            }
            Some(HttpResponseData {
                status_code,
                content_type,
                text: String::from_utf8_lossy(&bytes).into_owned(),
                read_truncated,
            })
        };
        tokio::time::timeout(self.timeout, send).await.ok()?
    }

    fn capture_response(
        &self,
        response: &HttpResponseData,
        secrets: &[String],
    ) -> CapturedHttpResponse {
        let scrubbed = scrub_text(&response.text, secrets);
        let body_truncated =
            response.read_truncated || scrubbed.chars().count() > MAX_CAPTURE_CHARS;
        let body: String = scrubbed.chars().take(MAX_CAPTURE_CHARS).collect();
        CapturedHttpResponse {
            status_code: response.status_code,
            content_type: response.content_type.clone(),
            body,
            body_truncated,
        }
    }
}

struct HttpResponseData {
    status_code: u16,
    content_type: String,
    text: String,
    read_truncated: bool,
}

enum ParsedExchange {
    Issued(RotatedOAuthToken),
    Failed,
    ConnectError,
}

fn build_refresh_request(
    refresh: &OAuthRefreshConfig,
    state: &OAuthCredentialState,
) -> (String, Vec<(&'static str, String)>, Vec<String>) {
    let mut form = url::form_urlencoded::Serializer::new(String::new());
    form.append_pair("grant_type", "refresh_token");
    form.append_pair("refresh_token", &refresh.refresh_token);
    form.append_pair("client_id", &refresh.client_id);
    if let Some(scope) = refresh.scope.as_deref() {
        form.append_pair("scope", scope);
    }
    if let Some(resource) = refresh.resource.as_deref() {
        form.append_pair("resource", resource);
    }
    let mut headers = vec![
        (
            "content-type",
            "application/x-www-form-urlencoded".to_owned(),
        ),
        ("accept", "application/json".to_owned()),
    ];
    let mut header_secret = None;
    match &refresh.auth {
        TokenEndpointAuth::None => {}
        TokenEndpointAuth::ClientSecretPost(secret) => {
            form.append_pair("client_secret", secret);
        }
        TokenEndpointAuth::ClientSecretBasic(secret) => {
            let encoded_pair = format!(
                "{}:{}",
                form_encode(&refresh.client_id),
                form_encode(secret)
            );
            let header = format!("Basic {}", BASE64.encode(encoded_pair.as_bytes()));
            header_secret = Some(header.clone());
            headers.push(("authorization", header));
        }
    }
    let mut scrub = state.scrub_secrets();
    if let Some(header) = &header_secret {
        scrub.push(header.clone());
    }
    (form.finish(), headers, scrub)
}

fn parse_token_body(text: &str, truncated: bool) -> ParsedExchange {
    if truncated {
        return ParsedExchange::ConnectError;
    }
    let Ok(value) = serde_json::from_str::<Value>(text) else {
        return ParsedExchange::ConnectError;
    };
    let Some(object) = value.as_object() else {
        return ParsedExchange::ConnectError;
    };
    if object.get("ok") == Some(&Value::Bool(false)) {
        let error = object.get("error").and_then(Value::as_str).unwrap_or("");
        return if SLACK_PERMANENT_ERRORS.contains(&error) {
            ParsedExchange::Failed
        } else {
            ParsedExchange::ConnectError
        };
    }
    let nested = object.get("authed_user").and_then(Value::as_object);
    let payload: &Map<String, Value> = if non_empty_string(object.get("access_token")).is_some() {
        object
    } else if let Some(nested) = nested
        && non_empty_string(nested.get("access_token")).is_some()
    {
        nested
    } else {
        object
    };
    let Some(access_token) = non_empty_string(payload.get("access_token")) else {
        return ParsedExchange::ConnectError;
    };
    let refresh_token = non_empty_string(payload.get("refresh_token"));
    let expires_at = payload
        .get("expires_in")
        .and_then(json_seconds)
        .map(|seconds| OffsetDateTime::now_utc() + time::Duration::seconds(seconds));
    ParsedExchange::Issued(RotatedOAuthToken {
        access_token,
        refresh_token,
        expires_at,
    })
}

fn json_seconds(value: &Value) -> Option<i64> {
    let seconds = value
        .as_i64()
        .or_else(|| value.as_u64().and_then(|value| i64::try_from(value).ok()))?;
    if seconds < 0 {
        return None;
    }
    Some(seconds.min(TEN_YEARS_SECONDS))
}

fn token_or_expiry_advanced(
    state: &OAuthCredentialState,
    stale_access_token: Option<&str>,
    stale_expires_at: Option<OffsetDateTime>,
) -> bool {
    if let Some(stale) = stale_access_token {
        if let Some(current) = &state.access_token
            && current != stale
        {
            return true;
        }
        if state.access_token.is_none() && !stale.is_empty() {
            return false;
        }
    }
    match (state.expires_at, stale_expires_at) {
        (Some(current), Some(stale)) => current > stale,
        (Some(_), None) => true,
        _ => false,
    }
}

fn scrub_text(text: &str, secrets: &[String]) -> String {
    let mut variants = Vec::new();
    for secret in secrets {
        if secret.is_empty() {
            continue;
        }
        let form = form_encode(secret);
        let percent = form.replace('+', "%20");
        let json_escaped = serde_json::to_string(secret)
            .ok()
            .and_then(|quoted| {
                quoted
                    .strip_prefix('"')
                    .and_then(|value| value.strip_suffix('"'))
                    .map(str::to_owned)
            })
            .unwrap_or_default();
        for variant in [
            secret.clone(),
            form,
            percent,
            BASE64.encode(secret.as_bytes()),
            json_escaped,
        ] {
            if !variant.is_empty() {
                variants.push(variant);
            }
        }
    }
    variants.sort_by_key(|value| std::cmp::Reverse(value.len()));
    variants.dedup();
    let mut scrubbed = text.to_owned();
    for variant in variants {
        if scrubbed.contains(&variant) {
            scrubbed = scrubbed.replace(&variant, "[redacted]");
        }
    }
    scrubbed
}

fn form_encode(value: &str) -> String {
    url::form_urlencoded::byte_serialize(value.as_bytes()).fold(String::new(), |mut out, part| {
        out.push_str(part);
        out
    })
}

fn non_empty_string(value: Option<&Value>) -> Option<String> {
    value
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
        .map(str::to_owned)
}

fn parse_rfc3339(text: &str) -> Option<OffsetDateTime> {
    OffsetDateTime::parse(text, &time::format_description::well_known::Rfc3339).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use url::Url;

    #[test]
    fn scrub_redacts_raw_encoded_base64_and_json_forms() {
        let secret = "s3cr3t/+ value";
        let raw = secret.to_owned();
        let form = form_encode(secret);
        let percent = form.replace('+', "%20");
        let base64 = BASE64.encode(secret.as_bytes());
        let json_escaped = "s3cr3t/\\/+ value";
        assert!(json_escaped.contains("value"));
        let body = format!(
            "{{\"a\":\"{json_escaped}\",\"b\":\"{raw}\",\"c\":\"{form}\",\"d\":\"{percent}\",\"e\":\"{base64}\"}}"
        );
        let scrubbed = scrub_text(&body, &[secret.to_owned()]);
        assert!(!scrubbed.contains(secret), "{scrubbed}");
        assert!(!scrubbed.contains(&form), "{scrubbed}");
        assert!(!scrubbed.contains(&percent), "{scrubbed}");
        assert!(!scrubbed.contains(&base64), "{scrubbed}");
        assert!(scrubbed.contains("[redacted]"), "{scrubbed}");
    }

    #[test]
    fn token_or_expiry_advanced_detects_winner() {
        let state = OAuthCredentialState {
            access_token: Some("new".to_owned()),
            expires_at: None,
            refresh: None,
        };
        assert!(token_or_expiry_advanced(&state, Some("old"), None));
        assert!(!token_or_expiry_advanced(&state, Some("new"), None));
        let later = OffsetDateTime::now_utc() + time::Duration::seconds(60);
        let earlier = OffsetDateTime::now_utc();
        let state = OAuthCredentialState {
            access_token: Some("same".to_owned()),
            expires_at: Some(later),
            refresh: None,
        };
        assert!(token_or_expiry_advanced(
            &state,
            Some("same"),
            Some(earlier)
        ));
        assert!(token_or_expiry_advanced(&state, Some("same"), None));
    }

    #[test]
    fn parses_token_response_and_slack_fallback() {
        let ParsedExchange::Issued(rotated) = parse_token_body(
            r#"{"access_token":"a","refresh_token":"r","expires_in":120}"#,
            false,
        ) else {
            panic!("expected issued token");
        };
        assert_eq!(rotated.access_token, "a");
        assert_eq!(rotated.refresh_token.as_deref(), Some("r"));
        assert!(rotated.expires_at.is_some());

        let ParsedExchange::Issued(rotated) = parse_token_body(
            r#"{"ok":true,"authed_user":{"access_token":"ua","refresh_token":"ur"}}"#,
            false,
        ) else {
            panic!("expected slack issued token");
        };
        assert_eq!(rotated.access_token, "ua");
        assert_eq!(rotated.refresh_token.as_deref(), Some("ur"));

        assert!(matches!(
            parse_token_body(r#"{"ok":false,"error":"invalid_refresh_token"}"#, false),
            ParsedExchange::Failed
        ));
        assert!(matches!(
            parse_token_body(r#"{"ok":false,"error":"internal_error"}"#, false),
            ParsedExchange::ConnectError
        ));
        assert!(matches!(
            parse_token_body(r#"{"token_type":"Bearer"}"#, false),
            ParsedExchange::ConnectError
        ));
    }

    #[test]
    fn public_refresh_config_projection_never_contains_secrets() {
        let secret = json!({
            "access_token": "access-secret",
            "refresh": {
                "refresh_token": "refresh-secret",
                "token_endpoint": "https://auth.example.com/token",
                "client_id": "client",
                "scope": "read",
                "resource": "https://mcp.example.com",
                "token_endpoint_auth": {
                    "type": "client_secret_basic",
                    "client_secret": "client-secret"
                }
            }
        });
        let state = OAuthCredentialState::parse(&json!({}), &secret);
        assert!(state.has_refresh_token());
        let debug = format!("{state:?}");
        assert!(!debug.contains("access-secret"), "{debug}");
        assert!(!debug.contains("refresh-secret"), "{debug}");
        assert!(!debug.contains("client-secret"), "{debug}");
        let scrub = state.scrub_secrets().join(" ");
        assert!(scrub.contains("access-secret"));
        assert!(scrub.contains("refresh-secret"));
        assert!(scrub.contains("client-secret"));
    }

    #[test]
    fn rejects_credentials_and_fragments_in_urls() {
        let error = mcp::validate_outbound_url(
            "https://user:pass@example.com/token",
            "OAuth token endpoint",
            true,
            &[],
        )
        .expect_err("embedded credentials rejected");
        assert!(error.message.contains("embedded credentials"));
        let error = mcp::validate_outbound_url(
            "https://example.com/token#frag",
            "OAuth token endpoint",
            true,
            &[],
        )
        .expect_err("fragment rejected");
        assert!(error.message.contains("fragment"));
        let error = mcp::validate_outbound_url(
            "http://example.com/token",
            "OAuth token endpoint",
            true,
            &[],
        )
        .expect_err("http rejected in production");
        assert!(error.message.contains("https"));
    }

    #[test]
    fn blocks_private_and_special_ip_ranges_in_production() {
        for url in [
            "https://127.0.0.1/token",
            "https://10.0.0.5/token",
            "https://172.16.0.5/token",
            "https://192.168.1.10/token",
            "https://169.254.169.254/latest/meta-data",
            "https://100.64.0.5/token",
            "https://[::1]/token",
            "https://[fc00::1]/token",
            "https://[fe80::1]/token",
            "https://[::ffff:127.0.0.1]/token",
            "https://[64:ff9b::7f00:1]/token",
            "https://[2002:7f00:1::]/token",
            "https://localhost/token",
        ] {
            assert!(
                mcp::validate_outbound_url(url, "OAuth token endpoint", true, &[]).is_err(),
                "{url} should be blocked"
            );
        }
        let parsed = Url::parse("https://127.0.0.1/token").expect("url");
        assert!(
            mcp::validate_outbound_url(
                parsed.as_str(),
                "OAuth token endpoint",
                true,
                &["127.0.0.1".to_owned()]
            )
            .is_ok(),
            "allowlisted host is permitted"
        );
        // Development permits loopback fixtures.
        assert!(
            mcp::validate_outbound_url(
                "http://127.0.0.1:8080/token",
                "OAuth token endpoint",
                false,
                &[]
            )
            .is_ok()
        );
        assert!(!mcp::is_public_ip("169.254.169.254".parse().expect("ip")));
        assert!(!mcp::is_public_ip("64:ff9b::7f00:1".parse().expect("ip")));
        assert!(!mcp::is_public_ip("2002:7f00:1::".parse().expect("ip")));
        assert!(mcp::is_public_ip("93.184.216.34".parse().expect("ip")));
    }
    #[test]
    fn builds_refresh_requests_and_redacts_client_auth_headers() {
        let base = |auth| OAuthRefreshConfig {
            refresh_token: "refresh-old".to_owned(),
            token_endpoint: "https://auth.example.com/token".to_owned(),
            client_id: "client-id".to_owned(),
            scope: Some("read write".to_owned()),
            resource: Some("https://mcp.example.com".to_owned()),
            auth,
        };
        let state_for = |refresh: OAuthRefreshConfig| OAuthCredentialState {
            access_token: Some("access-old".to_owned()),
            expires_at: None,
            refresh: Some(refresh),
        };
        let none_refresh = base(TokenEndpointAuth::None);
        let state = state_for(none_refresh.clone());
        let (form, headers, scrub) = build_refresh_request(&none_refresh, &state);
        assert!(form.contains("grant_type=refresh_token"));
        assert!(form.contains("refresh_token=refresh-old"));
        assert!(form.contains("scope=read+write"));
        assert!(form.contains("resource=https%3A%2F%2Fmcp.example.com"));
        assert!(headers.iter().all(|(name, _)| *name != "authorization"));
        assert!(scrub.contains(&"refresh-old".to_owned()));
        assert_eq!(format!("{:?}", TokenEndpointAuth::None), "None");

        let post_refresh = base(TokenEndpointAuth::ClientSecretPost(
            "post-secret".to_owned(),
        ));
        let state = state_for(post_refresh.clone());
        let (form, headers, scrub) = build_refresh_request(&post_refresh, &state);
        assert!(form.contains("client_secret=post-secret"));
        assert!(headers.iter().all(|(name, _)| *name != "authorization"));
        assert!(scrub.contains(&"post-secret".to_owned()));
        assert_eq!(
            format!(
                "{:?}",
                TokenEndpointAuth::ClientSecretPost("post-secret".to_owned())
            ),
            "ClientSecretPost(<redacted>)"
        );

        let basic_refresh = base(TokenEndpointAuth::ClientSecretBasic(
            "basic-secret".to_owned(),
        ));
        let state = state_for(basic_refresh.clone());
        let (form, headers, scrub) = build_refresh_request(&basic_refresh, &state);
        assert!(!form.contains("basic-secret"));
        let (_, authorization) = headers
            .iter()
            .find(|(name, _)| *name == "authorization")
            .expect("basic authorization header");
        assert!(authorization.starts_with("Basic "));
        assert!(scrub.contains(authorization));
        assert_eq!(
            format!(
                "{:?}",
                TokenEndpointAuth::ClientSecretBasic("basic-secret".to_owned())
            ),
            "ClientSecretBasic(<redacted>)"
        );
    }

    #[test]
    fn parses_refresh_configurations_and_rejects_incomplete_shapes() {
        for bad in [
            json!(null),
            json!({}),
            json!({"refresh_token": "", "token_endpoint": "https://a", "client_id": "c", "token_endpoint_auth": {"type": "none"}}),
            json!({"refresh_token": "r", "token_endpoint": "", "client_id": "c", "token_endpoint_auth": {"type": "none"}}),
            json!({"refresh_token": "r", "token_endpoint": "https://a", "client_id": "", "token_endpoint_auth": {"type": "none"}}),
            json!({"refresh_token": "r", "token_endpoint": "https://a", "client_id": "c"}),
            json!({"refresh_token": "r", "token_endpoint": "https://a", "client_id": "c", "token_endpoint_auth": {"type": "private_key"}}),
            json!({"refresh_token": "r", "token_endpoint": "https://a", "client_id": "c", "token_endpoint_auth": {"type": "client_secret_basic"}}),
        ] {
            assert!(OAuthRefreshConfig::parse(&bad).is_none(), "{bad}");
        }
        let none = OAuthRefreshConfig::parse(&json!({
            "refresh_token": "refresh-secret-value",
            "token_endpoint": "https://a",
            "client_id": "c",
            "token_endpoint_auth": {"type": "none"}
        }))
        .expect("none auth");
        assert_eq!(none.refresh_token, "refresh-secret-value");
        let post = OAuthRefreshConfig::parse(&json!({
            "refresh_token": "refresh-secret-value",
            "token_endpoint": "https://a",
            "client_id": "c",
            "token_endpoint_auth": {"type": "client_secret_post", "client_secret": "client-secret-value"}
        }))
        .expect("post auth");
        assert!(matches!(post.auth, TokenEndpointAuth::ClientSecretPost(_)));
        let debug = format!("{post:?}");
        assert!(!debug.contains("refresh-secret-value"), "{debug}");
        assert!(!debug.contains("client-secret-value"), "{debug}");
        assert!(debug.contains("<redacted>"));

        let state = OAuthCredentialState::parse(
            &json!({"expires_at": "2030-01-01T00:00:00Z"}),
            &json!({"access_token": "a", "expires_at": "bad"}),
        );
        assert_eq!(state.access_token.as_deref(), Some("a"));
        assert!(state.expires_at.is_some());
        assert!(!state.has_refresh_token());
        let debug = format!("{state:?}");
        assert!(!debug.contains("\"a\""), "{debug}");
        let empty = OAuthCredentialState::parse(&json!({}), &json!({}));
        assert!(empty.access_token.is_none());
        assert!(empty.expires_at.is_none());
    }

    #[test]
    fn parses_token_payloads_and_expiry_bounds() {
        assert!(matches!(
            parse_token_body(r#"{"access_token":"a"}"#, true),
            ParsedExchange::ConnectError
        ));
        assert!(matches!(
            parse_token_body("not json", false),
            ParsedExchange::ConnectError
        ));
        assert!(matches!(
            parse_token_body("[]", false),
            ParsedExchange::ConnectError
        ));
        assert!(matches!(
            parse_token_body(r#"{"access_token":""}"#, false),
            ParsedExchange::ConnectError
        ));
        assert!(matches!(
            parse_token_body(r#"{"ok":false}"#, false),
            ParsedExchange::ConnectError
        ));
        let ParsedExchange::Issued(rotated) = parse_token_body(
            r#"{"access_token":"top","authed_user":{"access_token":"nested"}}"#,
            false,
        ) else {
            panic!("expected top-level token");
        };
        assert_eq!(rotated.access_token, "top");
        let ParsedExchange::Issued(rotated) =
            parse_token_body(r#"{"access_token":"a","expires_in":-5}"#, false)
        else {
            panic!("expected issued token");
        };
        assert!(rotated.expires_at.is_none());
        let ParsedExchange::Issued(rotated) =
            parse_token_body(r#"{"access_token":"a","expires_in":"3600"}"#, false)
        else {
            panic!("expected issued token");
        };
        assert!(rotated.expires_at.is_none());
        let ParsedExchange::Issued(rotated) =
            parse_token_body(r#"{"access_token":"a","expires_in":999999999999}"#, false)
        else {
            panic!("expected issued token");
        };
        let expiry = rotated.expires_at.expect("clamped expiry");
        assert!(expiry > OffsetDateTime::now_utc() + time::Duration::days(3000));
        assert_eq!(json_seconds(&json!(12)), Some(12));
        assert_eq!(json_seconds(&json!(-1)), None);
        assert_eq!(json_seconds(&json!("12")), None);
        assert_eq!(json_seconds(&json!(u64::MAX)), None);
        assert!(parse_rfc3339("2030-01-01T00:00:00Z").is_some());
        assert_eq!(parse_rfc3339("bad"), None);
        assert_eq!(form_encode("a b+c/d"), "a+b%2Bc%2Fd");
        assert_eq!(non_empty_string(Some(&json!(""))), None);
        assert_eq!(non_empty_string(Some(&json!("x"))), Some("x".to_owned()));
    }

    #[tokio::test]
    async fn timing_and_service_debug_redact_and_cap_values() {
        let timing = OAuthTiming {
            lease_ttl: Duration::from_millis(100),
            heartbeat_interval: Duration::from_millis(50),
            wait_timeout: Duration::from_millis(75),
            wait_initial: Duration::from_millis(10),
            wait_max: Duration::from_millis(25),
        };
        assert_eq!(timing.lease_ttl, Duration::from_millis(100));
        assert_eq!(timing.heartbeat_interval, Duration::from_millis(50));
        assert_eq!(timing.wait_timeout, Duration::from_millis(75));
        assert_eq!(timing.wait_initial, Duration::from_millis(10));
        assert_eq!(timing.wait_max, Duration::from_millis(25));
        let defaults = OAuthTiming::default();
        assert!(defaults.lease_ttl > defaults.heartbeat_interval);
        let store =
            Store::connect_lazy("postgres://user:pass@localhost/runtide").expect("lazy store");
        let service = McpOAuthService::new(
            store,
            Arc::new(ma_store::kms::LocalKms::new("oauth-test-key")),
            true,
            vec!["auth.example.com".to_owned()],
            Duration::from_secs(30),
        )
        .with_timing(defaults);
        let debug = format!("{service:?}");
        assert!(debug.contains("production: true"), "{debug}");
        assert!(!debug.contains("oauth-test-key"), "{debug}");
        let config = OAuthRuntimeConfig::new(true, Vec::new(), Duration::from_secs(60));
        assert!(config.timeout <= DEFAULT_OAUTH_TIMEOUT);
    }
}
