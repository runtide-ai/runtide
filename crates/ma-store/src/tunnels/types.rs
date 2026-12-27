// SPDX-License-Identifier: Apache-2.0

//! Tunnel and certificate rows, decrypted token values, and registration and
//! list filter inputs.

use std::fmt;

use sqlx::FromRow;
use time::OffsetDateTime;

/// Stored tunnel row.
#[derive(Debug, Clone, FromRow)]
pub struct TunnelRow {
    /// Tunnel identifier.
    pub id: String,
    /// Owning workspace.
    pub workspace_id: String,
    /// Globally unique assigned domain.
    pub domain: String,
    /// Optional display name.
    pub display_name: Option<String>,
    /// Stable identifier for the current connector token.
    pub token_id: String,
    /// AES-GCM nonce for the connector token.
    pub token_nonce: Vec<u8>,
    /// AES-GCM ciphertext for the connector token.
    pub token_ciphertext: Vec<u8>,
    /// Encryption format version for the connector token.
    pub token_encryption_version: i16,
    /// Workspace DEK version used to seal `token_ciphertext`.
    pub token_dek_version: i32,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
    /// Update timestamp.
    pub updated_at: OffsetDateTime,
    /// Archive timestamp.
    pub archived_at: Option<OffsetDateTime>,
}

/// Stored tunnel certificate row.
#[derive(Debug, Clone, FromRow)]
pub struct TunnelCertificateRow {
    /// Certificate identifier.
    pub id: String,
    /// Owning workspace.
    pub workspace_id: String,
    /// Owning tunnel.
    pub tunnel_id: String,
    /// Lowercase hex SHA-256 fingerprint of the DER certificate.
    pub fingerprint: String,
    /// Certificate expiry.
    pub expires_at: Option<OffsetDateTime>,
    /// Registration timestamp.
    pub created_at: OffsetDateTime,
    /// Archive timestamp.
    pub archived_at: Option<OffsetDateTime>,
}

/// Decrypted connector token values. Never log this value.
#[derive(Clone, PartialEq, Eq)]
pub struct TunnelTokenSecret {
    /// Stable token identifier.
    pub id: String,
    /// Connector token plaintext.
    pub token: String,
}

impl fmt::Debug for TunnelTokenSecret {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TunnelTokenSecret")
            .field("id", &self.id)
            .field("token", &"<redacted>")
            .finish()
    }
}

/// Parsed certificate fields for registration.
#[derive(Debug, Clone)]
pub struct NewTunnelCertificate<'a> {
    /// PEM-encoded certificate.
    pub ca_certificate_pem: &'a str,
    /// Lowercase hex SHA-256 fingerprint of the DER certificate.
    pub fingerprint: &'a str,
    /// Certificate expiry.
    pub expires_at: Option<OffsetDateTime>,
}

/// Tunnel list filters.
#[derive(Debug, Clone, Default)]
pub struct TunnelListFilters {
    /// Whether archived tunnels are included.
    pub include_archived: bool,
    /// Composite cursor timestamp.
    pub after_created_at: Option<OffsetDateTime>,
    /// Composite cursor tunnel ID.
    pub after_id: Option<String>,
}

/// Tunnel certificate list filters.
#[derive(Debug, Clone, Default)]
pub struct TunnelCertificateListFilters {
    /// Whether archived certificates are included.
    pub include_archived: bool,
    /// Composite cursor timestamp.
    pub after_created_at: Option<OffsetDateTime>,
    /// Composite cursor certificate ID.
    pub after_id: Option<String>,
}
