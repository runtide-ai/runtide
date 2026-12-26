// SPDX-License-Identifier: Apache-2.0

//! Internal launcher API client and response types.
//!
//! Requests use the launcher bearer credential with no beta or version
//! headers. Plaintext lease tokens and worker credentials stay in memory and
//! never appear in error strings or `Debug` output.

use std::fmt;
use std::time::Duration;

use async_trait::async_trait;
use ma_api::launcher::{
    ClaimBatchResponse, ClaimsRequestBody, CredentialRequestBody, CredentialResponseWire,
    ReportRequestBody, ReportResponseWire, SnapshotQueryParams, SnapshotResponseWire,
};
use ma_domain::worker_launch::{
    LAUNCH_LEASE_LOST, LAUNCH_NOT_CLAIMABLE, LAUNCHER_UNAUTHORIZED, is_valid_launch_id,
};
use ma_tls::ensure_crypto_provider;
use reqwest::header::{ACCEPT, CACHE_CONTROL};
use reqwest::{Method, Response};
use secrecy::ExposeSecret;
use serde::Deserialize;
use thiserror::Error;

use crate::credential::LauncherCredential;

mod types;

pub use types::{
    ClaimBatch, ClaimRequest, ClaimedLaunch, CredentialRequest, DesiredState, IssuedCredential,
    LaunchState, ReportEvent, ReportRequest, ReportResponse, Snapshot, SnapshotQuery, SnapshotRow,
    parse_timestamp, wire_timestamp,
};

const ERROR_MESSAGE_MAX_CHARS: usize = 512;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Launcher internal API client errors.
#[derive(Debug, Error)]
pub enum ClientError {
    /// Transport or HTTP client failure.
    #[error("launcher request failed: {0}")]
    Transport(String),
    /// Server returned an error envelope.
    #[error("server returned HTTP {status} ({kind}, code {code:?}): {message}")]
    Api {
        /// HTTP status code.
        status: u16,
        /// Server error classification.
        kind: String,
        /// Stable details.error_code when present.
        code: Option<String>,
        /// Safe server message.
        message: String,
    },
    /// Invalid local request arguments.
    #[error("invalid launcher request: {0}")]
    InvalidRequest(String),
    /// Response body or headers did not match the contract.
    #[error("invalid launcher response: {0}")]
    InvalidResponse(String),
}

impl ClientError {
    /// Returns the server `details.error_code` when this was an API error.
    #[must_use]
    pub fn error_code(&self) -> Option<&str> {
        match self {
            Self::Api { code, .. } => code.as_deref(),
            _ => None,
        }
    }

    /// Returns the HTTP status for an API error.
    #[must_use]
    pub fn status(&self) -> Option<u16> {
        match self {
            Self::Api { status, .. } => Some(*status),
            _ => None,
        }
    }

    /// Whether the server reported `launch_lease_lost`.
    #[must_use]
    pub fn is_lease_lost(&self) -> bool {
        self.error_code() == Some(LAUNCH_LEASE_LOST)
    }

    /// Whether the server reported `launch_not_claimable`.
    #[must_use]
    pub fn is_not_claimable(&self) -> bool {
        self.error_code() == Some(LAUNCH_NOT_CLAIMABLE)
    }

    /// Whether the server reported `launcher_unauthorized`.
    #[must_use]
    pub fn is_unauthorized(&self) -> bool {
        self.error_code() == Some(LAUNCHER_UNAUTHORIZED) || self.status() == Some(401)
    }
}

/// Internal launcher API operation set.
#[async_trait]
pub trait LauncherApi: Send + Sync + fmt::Debug {
    /// Claims eligible launches.
    async fn claims(&self, request: ClaimRequest) -> Result<ClaimBatch, ClientError>;
    /// Submits one report for a claimed launch.
    async fn report(
        &self,
        launch_request_id: &str,
        request: ReportRequest,
    ) -> Result<ReportResponse, ClientError>;
    /// Issues or rotates a launch-bound worker credential.
    async fn issue_credential(
        &self,
        launch_request_id: &str,
        request: CredentialRequest,
    ) -> Result<IssuedCredential, ClientError>;
    /// Fetches one bounded snapshot page.
    async fn snapshot(&self, request: SnapshotQuery) -> Result<Snapshot, ClientError>;
}

/// HTTP client for the internal launcher API.
#[derive(Debug)]
pub struct LauncherClient {
    base_url: String,
    http: reqwest::Client,
    credential: LauncherCredential,
}

impl LauncherClient {
    /// Creates a client for `api_url` with a validated launcher credential.
    pub fn new(api_url: &str, credential: LauncherCredential) -> Result<Self, ClientError> {
        ensure_crypto_provider();
        let http = reqwest::Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(|error| ClientError::Transport(safe_transport_error(&error)))?;
        Ok(Self {
            base_url: api_url.trim_end_matches('/').to_owned(),
            http,
            credential,
        })
    }

    fn request(&self, method: Method, path: &str) -> reqwest::RequestBuilder {
        self.http
            .request(method, format!("{}{path}", self.base_url))
            .bearer_auth(self.credential.expose())
            .header(ACCEPT, "application/json")
    }

    async fn send_json<T: serde::de::DeserializeOwned>(
        request: reqwest::RequestBuilder,
    ) -> Result<T, ClientError> {
        let response = request
            .send()
            .await
            .map_err(|error| ClientError::Transport(safe_transport_error(&error)))?;
        let status = response.status().as_u16();
        if !(200..300).contains(&status) {
            return Err(decode_error(status, response).await);
        }
        ensure_no_store(&response)?;
        let bytes = response
            .bytes()
            .await
            .map_err(|error| ClientError::Transport(safe_transport_error(&error)))?;
        serde_json::from_slice(&bytes).map_err(|error| {
            ClientError::InvalidResponse(format!("could not decode response JSON: {error}"))
        })
    }
}

fn safe_transport_error(error: &reqwest::Error) -> String {
    let mut text: String = error
        .to_string()
        .chars()
        .take(ERROR_MESSAGE_MAX_CHARS)
        .collect();
    if error.is_timeout() {
        text = format!("request timed out: {text}");
    }
    text
}

fn truncate_message(message: &str) -> String {
    let mut bounded: String = message.chars().take(ERROR_MESSAGE_MAX_CHARS).collect();
    if message.chars().count() > ERROR_MESSAGE_MAX_CHARS {
        bounded.push_str("...");
    }
    bounded
}

fn ensure_no_store(response: &Response) -> Result<(), ClientError> {
    let Some(value) = response
        .headers()
        .get(CACHE_CONTROL)
        .and_then(|value| value.to_str().ok())
    else {
        return Err(ClientError::InvalidResponse(
            "response is missing Cache-Control: no-store".to_owned(),
        ));
    };
    let has_no_store = value
        .split(',')
        .map(str::trim)
        .any(|token| token.eq_ignore_ascii_case("no-store"));
    if !has_no_store {
        return Err(ClientError::InvalidResponse(
            "response Cache-Control is missing no-store".to_owned(),
        ));
    }
    Ok(())
}

#[derive(Debug, Deserialize)]
struct ErrorEnvelope {
    error: ErrorBody,
}

#[derive(Debug, Deserialize)]
struct ErrorBody {
    #[serde(rename = "type")]
    kind: String,
    message: String,
    #[serde(default)]
    details: Option<ma_api::ErrorDetails>,
}

async fn decode_error(status: u16, response: Response) -> ClientError {
    let bytes = response.bytes().await.unwrap_or_default();
    match serde_json::from_slice::<ErrorEnvelope>(&bytes) {
        Ok(envelope) => ClientError::Api {
            status,
            kind: envelope.error.kind,
            code: envelope.error.details.map(|details| details.error_code),
            message: truncate_message(&envelope.error.message),
        },
        Err(_) => ClientError::Api {
            status,
            kind: "unknown_error".to_owned(),
            code: None,
            message: "server returned an unrecognized error envelope".to_owned(),
        },
    }
}

fn validate_launch_id(launch_request_id: &str) -> Result<(), ClientError> {
    if !is_valid_launch_id(launch_request_id) {
        let preview: String = launch_request_id.chars().take(64).collect();
        return Err(ClientError::InvalidRequest(format!(
            "invalid launch request id: {preview}"
        )));
    }
    Ok(())
}

#[async_trait]
impl LauncherApi for LauncherClient {
    async fn claims(&self, request: ClaimRequest) -> Result<ClaimBatch, ClientError> {
        let body = ClaimsRequestBody {
            limit: Some(request.limit),
            lease_owner: Some(request.lease_owner),
        };
        let wire: ClaimBatchResponse = Self::send_json(
            self.request(Method::POST, "/internal/launcher/claims")
                .json(&body),
        )
        .await?;
        ClaimBatch::try_from(wire).map_err(ClientError::InvalidResponse)
    }

    async fn report(
        &self,
        launch_request_id: &str,
        request: ReportRequest,
    ) -> Result<ReportResponse, ClientError> {
        validate_launch_id(launch_request_id)?;
        let body = ReportRequestBody {
            lease_token: request.lease_token.expose_secret().to_owned(),
            event: request.event.as_str().to_owned(),
            worker_id: request.worker_id,
            provider_ref: request.provider_ref,
            error_code: request.error_code,
            error_message: request.error_message,
        };
        let path = format!("/internal/launcher/launches/{launch_request_id}/reports");
        let wire: ReportResponseWire =
            Self::send_json(self.request(Method::POST, &path).json(&body)).await?;
        ReportResponse::try_from(wire).map_err(ClientError::InvalidResponse)
    }

    async fn issue_credential(
        &self,
        launch_request_id: &str,
        request: CredentialRequest,
    ) -> Result<IssuedCredential, ClientError> {
        validate_launch_id(launch_request_id)?;
        let body = CredentialRequestBody {
            lease_token: request.lease_token.expose_secret().to_owned(),
            worker_id: request.worker_id,
            rotate: Some(request.rotate),
        };
        let path = format!("/internal/launcher/launches/{launch_request_id}/credentials");
        let wire: CredentialResponseWire =
            Self::send_json(self.request(Method::POST, &path).json(&body)).await?;
        Ok(IssuedCredential::from(wire))
    }

    async fn snapshot(&self, request: SnapshotQuery) -> Result<Snapshot, ClientError> {
        let params = SnapshotQueryParams {
            limit: request.limit,
            cursor: request.cursor,
        };
        let wire: SnapshotResponseWire = Self::send_json(
            self.request(Method::GET, "/internal/launcher/snapshot")
                .query(&params),
        )
        .await?;
        Snapshot::try_from(wire).map_err(ClientError::InvalidResponse)
    }
}
