// SPDX-License-Identifier: Apache-2.0

//! MCP tunnels, encrypted connector tokens, and CA certificate persistence.
use serde_json::json;
use sqlx::{FromRow, Postgres, QueryBuilder};
use std::fmt;
use time::OffsetDateTime;
use zeroize::Zeroizing;

use crate::kms::{Kms, field_aad, open, random_bytes, seal};
use crate::pagination::push_composite_cursor;
use crate::{Store, StoreError, map_unique_conflict};

const TUNNEL_COLUMNS: &str = "id, workspace_id, domain, display_name, token_id, token_nonce, \
    token_ciphertext, token_encryption_version, token_dek_version, created_at, updated_at, \
    archived_at";
const CERTIFICATE_COLUMNS: &str = "id, workspace_id, tunnel_id, fingerprint, expires_at, \
    created_at, archived_at";
const MAX_NON_ARCHIVED_CERTIFICATES: i64 = 2;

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

/// Generates a fresh connector token value.
pub fn generate_tunnel_token() -> Result<String, StoreError> {
    let bytes = random_bytes(32)?;
    Ok(format!("tnt_{}", hex::encode(bytes)))
}

impl Store {
    fn tunnel_token_aad(workspace_id: &str, tunnel_id: &str) -> Vec<u8> {
        field_aad(workspace_id, tunnel_id, "tunnel_token")
    }

    fn open_tunnel_token(
        dek: &[u8; 32],
        workspace_id: &str,
        tunnel_id: &str,
        nonce: &[u8],
        ciphertext: &[u8],
    ) -> Result<String, StoreError> {
        let aad = Self::tunnel_token_aad(workspace_id, tunnel_id);
        let plaintext = Zeroizing::new(open(dek, &aad, nonce, ciphertext)?);
        String::from_utf8(plaintext.to_vec())
            .map_err(|_| StoreError::Crypto("tunnel token is not valid UTF-8".to_owned()))
    }

    /// Creates a tunnel with an encrypted connector token.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_tunnel(
        &self,
        id: &str,
        workspace_id: &str,
        domain: &str,
        display_name: Option<&str>,
        token_id: &str,
        token_plaintext: &str,
        kms: &dyn Kms,
        actor: impl Into<crate::attribution::ResourceAttribution>,
    ) -> Result<TunnelRow, StoreError> {
        let attribution: crate::attribution::ResourceAttribution = actor.into();
        let active = self.get_or_create_active_dek(workspace_id, kms).await?;
        let aad = Self::tunnel_token_aad(workspace_id, id);
        let (nonce, ciphertext) = seal(&active.key, &aad, token_plaintext.as_bytes())?;
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let row = sqlx::query_as::<_, TunnelRow>(&format!(
            "INSERT INTO tunnels \
             (id, workspace_id, domain, display_name, token_id, token_nonce, \
              token_ciphertext, token_encryption_version, token_dek_version, created_at, \
              updated_at, archived_at, created_by_principal_id) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, 1, $8, now(), now(), NULL, $9) \
             RETURNING {TUNNEL_COLUMNS}"
        ))
        .bind(id)
        .bind(workspace_id)
        .bind(domain)
        .bind(display_name)
        .bind(token_id)
        .bind(&nonce)
        .bind(&ciphertext)
        .bind(active.version)
        .bind(attribution.created_by_principal_id())
        .fetch_one(&mut *tx)
        .await
        .map_err(|error| map_unique_conflict(error, "tunnel domain is already allocated"))?;
        self.append_audit(
            &mut tx,
            workspace_id,
            &attribution.audit_actor,
            "tunnel.create",
            Some("tunnel"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Fetches one tunnel.
    pub async fn get_tunnel(&self, workspace_id: &str, id: &str) -> Result<TunnelRow, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, TunnelRow>(&format!(
            "SELECT {TUNNEL_COLUMNS} FROM tunnels WHERE workspace_id = $1 AND id = $2"
        ))
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(StoreError::NotFound)
    }

    /// Lists tunnels newest first with composite cursor pagination.
    pub async fn list_tunnels(
        &self,
        workspace_id: &str,
        filters: &TunnelListFilters,
        limit: i64,
    ) -> Result<Vec<TunnelRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let mut builder = QueryBuilder::<Postgres>::new(format!(
            "SELECT {TUNNEL_COLUMNS} FROM tunnels WHERE workspace_id = "
        ));
        builder.push_bind(workspace_id);
        if !filters.include_archived {
            builder.push(" AND archived_at IS NULL");
        }
        if let (Some(created_at), Some(id)) =
            (filters.after_created_at, filters.after_id.as_deref())
        {
            push_composite_cursor(&mut builder, created_at, id, false);
        }
        builder.push(" ORDER BY created_at DESC, id DESC LIMIT ");
        builder.push_bind(limit);
        builder
            .build_query_as::<TunnelRow>()
            .fetch_all(&mut *conn)
            .await
            .map_err(Into::into)
    }

    /// Reveals the current connector token. Archived tunnels reject reveals.
    pub async fn reveal_tunnel_token(
        &self,
        workspace_id: &str,
        id: &str,
        kms: &dyn Kms,
        actor: &str,
    ) -> Result<TunnelTokenSecret, StoreError> {
        let mut prefetched_dek: Option<(i32, Zeroizing<[u8; 32]>)> = None;
        loop {
            let mut tx = self.begin_scoped_tx(workspace_id).await?;
            let row = sqlx::query_as::<_, TunnelRow>(&format!(
                "SELECT {TUNNEL_COLUMNS} FROM tunnels \
                 WHERE workspace_id = $1 AND id = $2 FOR UPDATE"
            ))
            .bind(workspace_id)
            .bind(id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(StoreError::NotFound)?;
            if row.archived_at.is_some() {
                return Err(StoreError::Conflict(
                    "tunnel is archived; its token has been invalidated".to_owned(),
                ));
            }
            let dek = if let Some((ver, key)) = &prefetched_dek
                && *ver == row.token_dek_version
            {
                key.clone()
            } else if let Some(cached) =
                self.get_cached_dek_version(workspace_id, row.token_dek_version, kms)
            {
                cached
            } else {
                let needed = row.token_dek_version;
                drop(tx);
                let loaded = self.get_dek_version(workspace_id, needed, kms).await?;
                prefetched_dek = Some((needed, loaded));
                continue;
            };
            let token = Self::open_tunnel_token(
                &dek,
                workspace_id,
                id,
                &row.token_nonce,
                &row.token_ciphertext,
            )?;
            self.append_audit(
                &mut tx,
                workspace_id,
                actor,
                "tunnel.reveal_token",
                Some("tunnel"),
                Some(id),
                "success",
                None,
            )
            .await?;
            tx.commit().await?;
            return Ok(TunnelTokenSecret {
                id: row.token_id,
                token,
            });
        }
    }

    /// Rotates a tunnel connector token and records the optional reason.
    #[allow(clippy::too_many_arguments)]
    pub async fn rotate_tunnel_token(
        &self,
        workspace_id: &str,
        id: &str,
        token_id: &str,
        new_token_plaintext: &str,
        reason: Option<&str>,
        kms: &dyn Kms,
        actor: &str,
    ) -> Result<TunnelTokenSecret, StoreError> {
        let active = self.get_or_create_active_dek(workspace_id, kms).await?;
        let aad = Self::tunnel_token_aad(workspace_id, id);
        let (nonce, ciphertext) = seal(&active.key, &aad, new_token_plaintext.as_bytes())?;
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let row = sqlx::query_as::<_, TunnelRow>(&format!(
            "SELECT {TUNNEL_COLUMNS} FROM tunnels \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE"
        ))
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        if row.archived_at.is_some() {
            return Err(StoreError::Conflict(
                "tunnel is archived; its token cannot be rotated".to_owned(),
            ));
        }
        sqlx::query(
            "UPDATE tunnels SET token_id = $3, token_nonce = $4, token_ciphertext = $5, \
             token_encryption_version = 1, token_dek_version = $6, updated_at = now() \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(id)
        .bind(token_id)
        .bind(&nonce)
        .bind(&ciphertext)
        .bind(active.version)
        .execute(&mut *tx)
        .await?;
        let details = reason.map(|reason| json!({ "reason": reason }));
        self.append_audit_with_details(
            &mut tx,
            workspace_id,
            actor,
            "tunnel.rotate_token",
            Some("tunnel"),
            Some(id),
            "success",
            None,
            details.as_ref(),
        )
        .await?;
        tx.commit().await?;
        Ok(TunnelTokenSecret {
            id: token_id.to_owned(),
            token: new_token_plaintext.to_owned(),
        })
    }

    /// Archives a tunnel and all its non-archived certificates.
    ///
    /// Archiving an already-archived tunnel returns it unchanged.
    pub async fn archive_tunnel(
        &self,
        workspace_id: &str,
        id: &str,
        actor: &str,
    ) -> Result<TunnelRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let current = sqlx::query_as::<_, TunnelRow>(&format!(
            "SELECT {TUNNEL_COLUMNS} FROM tunnels \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE"
        ))
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        if current.archived_at.is_some() {
            tx.rollback().await?;
            return Ok(current);
        }
        let row = sqlx::query_as::<_, TunnelRow>(&format!(
            "UPDATE tunnels SET archived_at = now(), updated_at = now() \
             WHERE workspace_id = $1 AND id = $2 RETURNING {TUNNEL_COLUMNS}"
        ))
        .bind(workspace_id)
        .bind(id)
        .fetch_one(&mut *tx)
        .await?;
        sqlx::query(
            "UPDATE tunnel_certificates SET archived_at = now() \
             WHERE workspace_id = $1 AND tunnel_id = $2 AND archived_at IS NULL",
        )
        .bind(workspace_id)
        .bind(id)
        .execute(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "tunnel.archive",
            Some("tunnel"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Registers a CA certificate on a tunnel, enforcing the two-certificate cap.
    pub async fn create_tunnel_certificate(
        &self,
        id: &str,
        workspace_id: &str,
        tunnel_id: &str,
        certificate: &NewTunnelCertificate<'_>,
        actor: &str,
    ) -> Result<TunnelCertificateRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let tunnel = sqlx::query_as::<_, TunnelRow>(&format!(
            "SELECT {TUNNEL_COLUMNS} FROM tunnels \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE"
        ))
        .bind(workspace_id)
        .bind(tunnel_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        if tunnel.archived_at.is_some() {
            return Err(StoreError::Conflict(
                "tunnel is archived and read-only".to_owned(),
            ));
        }
        let active: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM tunnel_certificates \
             WHERE workspace_id = $1 AND tunnel_id = $2 AND archived_at IS NULL",
        )
        .bind(workspace_id)
        .bind(tunnel_id)
        .fetch_one(&mut *tx)
        .await?;
        if active >= MAX_NON_ARCHIVED_CERTIFICATES {
            return Err(StoreError::Conflict(format!(
                "tunnel already has the maximum of {MAX_NON_ARCHIVED_CERTIFICATES} \
                 non-archived certificates"
            )));
        }
        let row = sqlx::query_as::<_, TunnelCertificateRow>(&format!(
            "INSERT INTO tunnel_certificates \
             (id, workspace_id, tunnel_id, fingerprint, certificate_pem, expires_at) \
             VALUES ($1, $2, $3, $4, $5, $6) \
             RETURNING {CERTIFICATE_COLUMNS}"
        ))
        .bind(id)
        .bind(workspace_id)
        .bind(tunnel_id)
        .bind(certificate.fingerprint)
        .bind(certificate.ca_certificate_pem)
        .bind(certificate.expires_at)
        .fetch_one(&mut *tx)
        .await
        .map_err(|error| map_unique_conflict(error, "tunnel certificate already exists"))?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "tunnel_certificate.create",
            Some("tunnel_certificate"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Fetches one tunnel certificate belonging to a tunnel.
    pub async fn get_tunnel_certificate(
        &self,
        workspace_id: &str,
        tunnel_id: &str,
        id: &str,
    ) -> Result<TunnelCertificateRow, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, TunnelCertificateRow>(&format!(
            "SELECT {CERTIFICATE_COLUMNS} FROM tunnel_certificates \
             WHERE workspace_id = $1 AND tunnel_id = $2 AND id = $3"
        ))
        .bind(workspace_id)
        .bind(tunnel_id)
        .bind(id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(StoreError::NotFound)
    }

    /// Lists certificates for a tunnel newest first with composite pagination.
    pub async fn list_tunnel_certificates(
        &self,
        workspace_id: &str,
        tunnel_id: &str,
        filters: &TunnelCertificateListFilters,
        limit: i64,
    ) -> Result<Vec<TunnelCertificateRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let exists: Option<String> =
            sqlx::query_scalar("SELECT id FROM tunnels WHERE workspace_id = $1 AND id = $2")
                .bind(workspace_id)
                .bind(tunnel_id)
                .fetch_optional(&mut *conn)
                .await?;
        if exists.is_none() {
            return Err(StoreError::NotFound);
        }
        let mut builder = QueryBuilder::<Postgres>::new(format!(
            "SELECT {CERTIFICATE_COLUMNS} FROM tunnel_certificates \
             WHERE workspace_id = "
        ));
        builder.push_bind(workspace_id);
        builder.push(" AND tunnel_id = ");
        builder.push_bind(tunnel_id);
        if !filters.include_archived {
            builder.push(" AND archived_at IS NULL");
        }
        if let (Some(created_at), Some(id)) =
            (filters.after_created_at, filters.after_id.as_deref())
        {
            push_composite_cursor(&mut builder, created_at, id, false);
        }
        builder.push(" ORDER BY created_at DESC, id DESC LIMIT ");
        builder.push_bind(limit);
        builder
            .build_query_as::<TunnelCertificateRow>()
            .fetch_all(&mut *conn)
            .await
            .map_err(Into::into)
    }

    /// Archives a tunnel certificate; already-archived certificates are returned unchanged.
    pub async fn archive_tunnel_certificate(
        &self,
        workspace_id: &str,
        tunnel_id: &str,
        id: &str,
        actor: &str,
    ) -> Result<TunnelCertificateRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let current = sqlx::query_as::<_, TunnelCertificateRow>(&format!(
            "SELECT {CERTIFICATE_COLUMNS} FROM tunnel_certificates \
             WHERE workspace_id = $1 AND tunnel_id = $2 AND id = $3 FOR UPDATE"
        ))
        .bind(workspace_id)
        .bind(tunnel_id)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        if current.archived_at.is_some() {
            tx.rollback().await?;
            return Ok(current);
        }
        let row = sqlx::query_as::<_, TunnelCertificateRow>(&format!(
            "UPDATE tunnel_certificates SET archived_at = now() \
             WHERE workspace_id = $1 AND tunnel_id = $2 AND id = $3 \
             RETURNING {CERTIFICATE_COLUMNS}"
        ))
        .bind(workspace_id)
        .bind(tunnel_id)
        .bind(id)
        .fetch_one(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "tunnel_certificate.archive",
            Some("tunnel_certificate"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }
}
