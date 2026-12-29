// SPDX-License-Identifier: Apache-2.0

//! OAuth refresh leases and rotated-token persistence for credentials.

use serde_json::{Map, Value};
use time::OffsetDateTime;
use zeroize::Zeroizing;

use super::{
    CREDENTIAL_COLUMNS, CREDENTIAL_COLUMNS_C, CommitRotatedOutcome, CredentialRow,
    RotatedOAuthToken, duration_millis, sync_oauth_public_projection,
};
use crate::dek::{MAX_DEK_FENCE_RETRIES, dek_version_unusable};
use crate::kms::{Kms, field_aad, open, seal};
use crate::{Store, StoreError};

fn apply_rotated_expiry(
    secret: &mut Map<String, Value>,
    public: &mut Map<String, Value>,
    expires_at: Option<OffsetDateTime>,
) -> Result<(), StoreError> {
    let Some(expires_at) = expires_at else {
        let existing = secret.get("expires_at").cloned();
        let retain = existing
            .as_ref()
            .and_then(Value::as_str)
            .and_then(|text| {
                OffsetDateTime::parse(text, &time::format_description::well_known::Rfc3339).ok()
            })
            .is_some_and(|expiry| expiry > OffsetDateTime::now_utc());
        if retain && let Some(value) = existing {
            public.insert("expires_at".to_owned(), value);
        } else {
            secret.remove("expires_at");
            public.remove("expires_at");
        }
        return Ok(());
    };
    let text = expires_at
        .format(&time::format_description::well_known::Rfc3339)
        .map_err(|error| StoreError::Invalid(error.to_string()))?;
    secret.insert("expires_at".to_owned(), Value::String(text.clone()));
    public.insert("expires_at".to_owned(), Value::String(text));
    Ok(())
}

impl Store {
    /// Claims the single-flight OAuth refresh lease for an active credential.
    ///
    /// The claim only succeeds when the stored secret still matches the bytes
    /// the caller read and no live lease is held.
    #[allow(clippy::too_many_arguments)]
    pub async fn claim_credential_refresh_lease(
        &self,
        workspace_id: &str,
        vault_id: &str,
        credential_id: &str,
        expected_nonce: &[u8],
        expected_ciphertext: &[u8],
        owner: &str,
        ttl: std::time::Duration,
    ) -> Result<Option<CredentialRow>, StoreError> {
        let ttl_ms = duration_millis(ttl);
        let mut conn = self.scoped_conn(workspace_id).await?;
        let row = sqlx::query_as::<_, CredentialRow>(&format!(
            "UPDATE credentials c \
             SET oauth_refresh_lease_owner = $6, \
                 oauth_refresh_lease_expires_at = \
                     now() + ($7::bigint * interval '1 millisecond') \
             WHERE c.workspace_id = $1 AND c.vault_id = $2 AND c.id = $3 \
               AND c.archived_at IS NULL AND c.auth_type = 'mcp_oauth' \
               AND c.secret_nonce = $4 AND c.secret_ciphertext = $5 \
               AND EXISTS (SELECT 1 FROM vaults v WHERE v.id = c.vault_id \
                           AND v.workspace_id = c.workspace_id AND v.archived_at IS NULL) \
               AND (c.oauth_refresh_lease_owner IS NULL \
                    OR c.oauth_refresh_lease_expires_at IS NULL \
                    OR c.oauth_refresh_lease_expires_at <= now()) \
             RETURNING {CREDENTIAL_COLUMNS}"
        ))
        .bind(workspace_id)
        .bind(vault_id)
        .bind(credential_id)
        .bind(expected_nonce)
        .bind(expected_ciphertext)
        .bind(owner)
        .bind(ttl_ms)
        .fetch_optional(&mut *conn)
        .await?;
        conn.finish().await?;
        Ok(row)
    }

    /// Extends a live refresh lease owned by `owner`.
    pub async fn renew_credential_refresh_lease(
        &self,
        workspace_id: &str,
        vault_id: &str,
        credential_id: &str,
        owner: &str,
        ttl: std::time::Duration,
    ) -> Result<bool, StoreError> {
        let ttl_ms = duration_millis(ttl);
        let mut conn = self.scoped_conn(workspace_id).await?;
        let renewed: Option<String> = sqlx::query_scalar(
            "UPDATE credentials c \
             SET oauth_refresh_lease_expires_at = \
                     now() + ($5::bigint * interval '1 millisecond') \
             WHERE c.workspace_id = $1 AND c.vault_id = $2 AND c.id = $3 \
               AND c.archived_at IS NULL AND c.oauth_refresh_lease_owner = $4 \
               AND EXISTS (SELECT 1 FROM vaults v WHERE v.id = c.vault_id \
                           AND v.workspace_id = c.workspace_id AND v.archived_at IS NULL) \
             RETURNING id",
        )
        .bind(workspace_id)
        .bind(vault_id)
        .bind(credential_id)
        .bind(owner)
        .bind(ttl_ms)
        .fetch_optional(&mut *conn)
        .await?;
        conn.finish().await?;
        Ok(renewed.is_some())
    }

    /// Releases a refresh lease owned by `owner`.
    pub async fn release_credential_refresh_lease(
        &self,
        workspace_id: &str,
        vault_id: &str,
        credential_id: &str,
        owner: &str,
    ) -> Result<(), StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query(
            "UPDATE credentials \
             SET oauth_refresh_lease_owner = NULL, \
                 oauth_refresh_lease_expires_at = NULL \
             WHERE workspace_id = $1 AND vault_id = $2 AND id = $3 \
               AND oauth_refresh_lease_owner = $4",
        )
        .bind(workspace_id)
        .bind(vault_id)
        .bind(credential_id)
        .bind(owner)
        .execute(&mut *conn)
        .await?;
        conn.finish().await?;
        Ok(())
    }

    /// Persists one rotated OAuth token with a lease-owner and secret-bytes
    /// compare-and-swap, clearing the lease and recording a sanitized audit row.
    #[allow(clippy::too_many_arguments)]
    pub async fn commit_rotated_oauth_token(
        &self,
        workspace_id: &str,
        vault_id: &str,
        credential_id: &str,
        expected_nonce: &[u8],
        expected_ciphertext: &[u8],
        lease_owner: &str,
        rotated: &RotatedOAuthToken,
        kms: &dyn Kms,
        actor: &str,
    ) -> Result<CommitRotatedOutcome, StoreError> {
        let mut active = self.get_or_create_active_dek(workspace_id, kms).await?;
        let mut prefetched_old_dek: Option<(i32, Zeroizing<[u8; 32]>)> = None;
        let mut fence_attempts = 0usize;
        loop {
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
                active = self.get_or_create_active_dek(workspace_id, kms).await?;
                continue;
            }
            let current = sqlx::query_as::<_, CredentialRow>(&format!(
                "SELECT {CREDENTIAL_COLUMNS_C} \
                 FROM credentials c \
                 JOIN vaults v ON v.id = c.vault_id AND v.workspace_id = c.workspace_id \
                 WHERE c.workspace_id = $1 AND c.vault_id = $2 AND c.id = $3 \
                   AND c.archived_at IS NULL AND v.archived_at IS NULL \
                 FOR UPDATE OF c"
            ))
            .bind(workspace_id)
            .bind(vault_id)
            .bind(credential_id)
            .fetch_optional(&mut *tx)
            .await?;
            let Some(current) = current else {
                return Ok(CommitRotatedOutcome::NotFound);
            };
            if current.auth_type != "mcp_oauth"
                || current.oauth_refresh_lease_owner.as_deref() != Some(lease_owner)
                || current.secret_nonce != expected_nonce
                || current.secret_ciphertext != expected_ciphertext
            {
                return Ok(CommitRotatedOutcome::Conflict);
            }
            let read_key = if current.secret_dek_version == active.version {
                active.key.clone()
            } else if let Some((ver, key)) = &prefetched_old_dek
                && *ver == current.secret_dek_version
            {
                key.clone()
            } else if let Some(cached) =
                self.get_cached_dek_version(workspace_id, current.secret_dek_version, kms)
            {
                cached
            } else {
                let needed_version = current.secret_dek_version;
                drop(tx);
                let loaded = self
                    .get_dek_version(workspace_id, needed_version, kms)
                    .await?;
                prefetched_old_dek = Some((needed_version, loaded));
                continue;
            };
            let aad = field_aad(workspace_id, credential_id, "auth");
            let plain = Zeroizing::new(
                open(
                    &read_key,
                    &aad,
                    &current.secret_nonce,
                    &current.secret_ciphertext,
                )
                .map_err(|error| StoreError::Crypto(error.to_string()))?,
            );
            let secret_value: Value = serde_json::from_slice(&plain)
                .map_err(|error| StoreError::Crypto(error.to_string()))?;
            let mut secret = secret_value.as_object().cloned().ok_or_else(|| {
                StoreError::Crypto("stored credential is not an object".to_owned())
            })?;
            secret.insert(
                "access_token".to_owned(),
                Value::String(rotated.access_token.clone()),
            );
            if let Some(refresh_token) = &rotated.refresh_token {
                let refresh = secret
                    .get_mut("refresh")
                    .and_then(Value::as_object_mut)
                    .ok_or_else(|| {
                        StoreError::Invalid("credential has no refresh configuration".to_owned())
                    })?;
                refresh.insert(
                    "refresh_token".to_owned(),
                    Value::String(refresh_token.clone()),
                );
            }
            let mut public = current.auth_public.as_object().cloned().unwrap_or_default();
            apply_rotated_expiry(&mut secret, &mut public, rotated.expires_at)?;
            sync_oauth_public_projection(&mut public, &secret);
            let bytes = Zeroizing::new(
                serde_json::to_vec(&Value::Object(secret))
                    .map_err(|error| StoreError::Invalid(error.to_string()))?,
            );
            let (nonce, ciphertext) = seal(&active.key, &aad, &bytes)?;
            let row = sqlx::query_as::<_, CredentialRow>(&format!(
                "UPDATE credentials \
                 SET auth_public = $4, secret_nonce = $5, secret_ciphertext = $6, \
                     secret_dek_version = $7, \
                     oauth_refresh_lease_owner = NULL, \
                     oauth_refresh_lease_expires_at = NULL, updated_at = now() \
                 WHERE workspace_id = $1 AND vault_id = $2 AND id = $3 \
                 RETURNING {CREDENTIAL_COLUMNS}"
            ))
            .bind(workspace_id)
            .bind(vault_id)
            .bind(credential_id)
            .bind(Value::Object(public))
            .bind(&nonce)
            .bind(&ciphertext)
            .bind(active.version)
            .fetch_one(&mut *tx)
            .await?;
            self.append_audit(
                &mut tx,
                workspace_id,
                actor,
                "credential.refresh",
                Some("credential"),
                Some(credential_id),
                "success",
                None,
            )
            .await?;
            tx.commit().await?;
            return Ok(CommitRotatedOutcome::Committed(Box::new(row)));
        }
    }
}

pub(super) fn lease_is_live(row: &CredentialRow) -> bool {
    row.oauth_refresh_lease_owner.is_some()
        && row
            .oauth_refresh_lease_expires_at
            .is_none_or(|expires_at| expires_at > OffsetDateTime::now_utc())
}

pub(crate) fn update_supersedes_refresh_lease(update: &Value) -> bool {
    let Some(object) = update.as_object() else {
        return false;
    };
    match object.get("refresh") {
        Some(Value::Null) => true,
        Some(Value::Object(refresh)) => refresh.contains_key("refresh_token"),
        _ => false,
    }
}

#[rustfmt::skip] pub(crate) fn validate_merged_oauth_secret(secret: &Map<String, Value>) -> Result<(), StoreError> {
    match secret.get("expires_at") {
        None | Some(Value::Null) => {}
        Some(Value::String(text))
            if OffsetDateTime::parse(text, &time::format_description::well_known::Rfc3339)
                .is_ok() => {}
        Some(_) => {
            return Err(StoreError::Invalid(
                "auth.expires_at must be an RFC 3339 timestamp string or null".to_owned(),
            ));
        }
    }
    match secret.get("refresh") {
        None | Some(Value::Null) => {}
        Some(Value::Object(refresh)) => {
            for field in ["refresh_token", "token_endpoint", "client_id"] {
                if !refresh
                    .get(field)
                    .and_then(Value::as_str)
                    .is_some_and(|value| !value.is_empty())
                {
                    return Err(StoreError::Invalid(format!(
                        "auth.refresh.{field} is required"
                    )));
                }
            }
            let auth = refresh
                .get("token_endpoint_auth")
                .and_then(Value::as_object)
                .ok_or_else(|| {
                    StoreError::Invalid("auth.refresh.token_endpoint_auth is required".to_owned())
                })?;
            let kind = auth.get("type").and_then(Value::as_str).ok_or_else(|| {
                StoreError::Invalid("auth.refresh.token_endpoint_auth.type is required".to_owned())
            })?;
            if !matches!(kind, "none" | "client_secret_basic" | "client_secret_post") {
                return Err(StoreError::Invalid(format!(
                    "auth.refresh.token_endpoint_auth.type {kind:?} is not supported"
                )));
            }
            if matches!(kind, "client_secret_basic" | "client_secret_post")
                && !auth
                    .get("client_secret")
                    .and_then(Value::as_str)
                    .is_some_and(|value| !value.is_empty())
            {
                return Err(StoreError::Invalid(
                    "auth.refresh.token_endpoint_auth.client_secret is required".to_owned(),
                ));
            }
        }
        Some(_) => {
            return Err(StoreError::Invalid(
                "auth.refresh must be an object".to_owned(),
            ));
        }
    }
    Ok(())
}
