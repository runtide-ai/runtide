// SPDX-License-Identifier: Apache-2.0

//! Tunnel CA certificate registration with its non-archived cap, reads, cursor
//! listing, and archival.

use sqlx::{Postgres, QueryBuilder};

use super::{
    CERTIFICATE_COLUMNS, NewTunnelCertificate, TUNNEL_COLUMNS, TunnelCertificateListFilters,
    TunnelCertificateRow, TunnelRow,
};
use crate::Store;
use crate::StoreError;
use crate::map_unique_conflict;
use crate::pagination::push_composite_cursor;

const MAX_NON_ARCHIVED_CERTIFICATES: i64 = 2;

impl Store {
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
