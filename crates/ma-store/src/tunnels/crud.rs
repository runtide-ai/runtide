// SPDX-License-Identifier: Apache-2.0

//! Tunnel row persistence: creation with a sealed connector token, reads,
//! cursor listing, and archival.

use sqlx::{Postgres, QueryBuilder};

use super::{TUNNEL_COLUMNS, TunnelListFilters, TunnelRow};
use crate::Store;
use crate::StoreError;
use crate::dek::{MAX_DEK_FENCE_RETRIES, dek_version_unusable};
use crate::kms::{Kms, seal};
use crate::map_unique_conflict;
use crate::pagination::push_composite_cursor;

impl Store {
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
        let aad = Self::tunnel_token_aad(workspace_id, id);
        let mut fence_attempts = 0usize;
        loop {
            let active = self.get_or_create_active_dek(workspace_id, kms).await?;
            let (nonce, ciphertext) = seal(&active.key, &aad, token_plaintext.as_bytes())?;
            let mut tx = self.begin_scoped_tx(workspace_id).await?;
            if !self
                .fence_dek_version_tx(&mut tx, workspace_id, active.version)
                .await?
            {
                tx.rollback().await?;
                fence_attempts += 1;
                if fence_attempts >= MAX_DEK_FENCE_RETRIES {
                    return Err(dek_version_unusable(active.version));
                }
                continue;
            }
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
            return Ok(row);
        }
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
}
