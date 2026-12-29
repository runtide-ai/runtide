// SPDX-License-Identifier: Apache-2.0

//! Connector token generation, sealing, decryption-backed reveal, and rotation.

use serde_json::json;
use zeroize::Zeroizing;

use super::{TUNNEL_COLUMNS, TunnelRow, TunnelTokenSecret};
use crate::Store;
use crate::StoreError;
use crate::dek::{MAX_DEK_FENCE_RETRIES, dek_version_unusable};
use crate::kms::{Kms, field_aad, open, random_bytes, seal};

/// Generates a fresh connector token value.
pub fn generate_tunnel_token() -> Result<String, StoreError> {
    let bytes = random_bytes(32)?;
    Ok(format!("tnt_{}", hex::encode(bytes)))
}

impl Store {
    pub(super) fn tunnel_token_aad(workspace_id: &str, tunnel_id: &str) -> Vec<u8> {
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
        let aad = Self::tunnel_token_aad(workspace_id, id);
        let mut fence_attempts = 0usize;
        loop {
            let active = self.get_or_create_active_dek(workspace_id, kms).await?;
            let (nonce, ciphertext) = seal(&active.key, &aad, new_token_plaintext.as_bytes())?;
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
            return Ok(TunnelTokenSecret {
                id: token_id.to_owned(),
                token: new_token_plaintext.to_owned(),
            });
        }
    }
}
