// SPDX-License-Identifier: Apache-2.0

//! Vaults and envelope-encrypted credentials.

use serde_json::{Map, Value};
use sqlx::FromRow;
use time::OffsetDateTime;

mod auth;
mod credentials;
mod oauth;
mod vault_crud;

pub use auth::public_oauth_refresh;
pub(crate) use auth::sync_oauth_public_projection;
pub(crate) use oauth::{update_supersedes_refresh_lease, validate_merged_oauth_secret};

pub(crate) fn duration_millis(duration: std::time::Duration) -> i64 {
    i64::try_from(duration.as_millis())
        .unwrap_or(i64::MAX)
        .max(1)
}

const CREDENTIAL_COLUMNS: &str = "id, workspace_id, vault_id, display_name, metadata, auth_type, \
    auth_public, secret_nonce, secret_ciphertext, secret_dek_version, archived_at, \
    oauth_refresh_lease_owner, oauth_refresh_lease_expires_at, created_at, updated_at";
const CREDENTIAL_COLUMNS_C: &str = "c.id, c.workspace_id, c.vault_id, c.display_name, c.metadata, \
    c.auth_type, c.auth_public, c.secret_nonce, c.secret_ciphertext, c.secret_dek_version, \
    c.archived_at, c.oauth_refresh_lease_owner, c.oauth_refresh_lease_expires_at, \
    c.created_at, c.updated_at";

/// Stored vault.
#[derive(Debug, Clone, FromRow)]
pub struct VaultRow {
    /// Vault identifier.
    pub id: String,
    /// Owning workspace.
    pub workspace_id: String,
    /// Display name.
    pub display_name: String,
    /// Free-form metadata.
    pub metadata: Value,
    /// Archive timestamp.
    pub archived_at: Option<OffsetDateTime>,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
    /// Update timestamp.
    pub updated_at: OffsetDateTime,
}

/// Stored credential with encrypted secret payload.
#[derive(Debug, Clone, FromRow)]
pub struct CredentialRow {
    /// Credential identifier.
    pub id: String,
    /// Owning workspace.
    pub workspace_id: String,
    /// Parent vault identifier.
    pub vault_id: String,
    /// Optional display name.
    pub display_name: Option<String>,
    /// Free-form metadata.
    pub metadata: Value,
    /// Authentication type.
    pub auth_type: String,
    /// Non-secret response projection.
    pub auth_public: Value,
    /// AES-GCM nonce.
    pub secret_nonce: Vec<u8>,
    /// AES-GCM ciphertext of the full auth payload.
    pub secret_ciphertext: Vec<u8>,
    /// Workspace DEK version used to seal `secret_ciphertext`.
    pub secret_dek_version: i32,
    /// Owner of the active OAuth refresh lease, if any.
    pub oauth_refresh_lease_owner: Option<String>,
    /// Expiry of the active OAuth refresh lease, if any.
    pub oauth_refresh_lease_expires_at: Option<OffsetDateTime>,
    /// Archive timestamp.
    pub archived_at: Option<OffsetDateTime>,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
    /// Update timestamp.
    pub updated_at: OffsetDateTime,
}

/// Mutable vault fields.
#[derive(Debug, Clone, Default)]
pub struct VaultUpdate {
    /// New display name.
    pub display_name: Option<String>,
    /// New metadata.
    pub metadata: Option<Map<String, Value>>,
}

/// Active credential resolved for an MCP server request.
#[derive(Clone, PartialEq, Eq)]
pub struct ResolvedMcpCredential {
    /// Credential identifier.
    pub credential_id: String,
    /// Owning vault identifier.
    pub vault_id: String,
    /// Authentication type (`static_bearer` or `mcp_oauth`).
    pub auth_type: String,
    /// Configured MCP server URL binding.
    pub mcp_server_url: String,
    /// Bearer token material. Never log or serialize this value.
    pub bearer_token: String,
    /// Access-token expiry when one is configured.
    pub expires_at: Option<OffsetDateTime>,
    /// Whether the credential carries an OAuth refresh configuration.
    pub refreshable: bool,
}

impl std::fmt::Debug for ResolvedMcpCredential {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ResolvedMcpCredential")
            .field("credential_id", &self.credential_id)
            .field("vault_id", &self.vault_id)
            .field("auth_type", &self.auth_type)
            .field("mcp_server_url", &self.mcp_server_url)
            .field("bearer_token", &"<redacted>")
            .field("expires_at", &self.expires_at)
            .field("refreshable", &self.refreshable)
            .finish()
    }
}

/// Rotated OAuth token values to persist after one refresh exchange.
#[derive(Clone)]
pub struct RotatedOAuthToken {
    /// Fresh access token.
    pub access_token: String,
    /// Rotated refresh token, or `None` to keep the stored one.
    pub refresh_token: Option<String>,
    /// Fresh expiry, or `None` when the token endpoint omitted `expires_in`.
    pub expires_at: Option<OffsetDateTime>,
}

impl std::fmt::Debug for RotatedOAuthToken {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RotatedOAuthToken")
            .field("access_token", &"<redacted>")
            .field(
                "refresh_token",
                &self.refresh_token.as_ref().map(|_| "<redacted>"),
            )
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

/// Outcome of committing a rotated OAuth token.
#[derive(Debug, Clone)]
pub enum CommitRotatedOutcome {
    /// The rotation was persisted.
    Committed(Box<CredentialRow>),
    /// The lease owner or secret compare-and-swap no longer matched.
    Conflict,
    /// The credential or its vault is no longer active.
    NotFound,
}

/// Mutable credential fields.
#[derive(Debug, Clone, Default)]
pub struct CredentialUpdate {
    /// New display name.
    pub display_name: Option<String>,
    /// New metadata.
    pub metadata: Option<Map<String, Value>>,
    /// Auth update payload.
    pub auth: Option<Value>,
}
