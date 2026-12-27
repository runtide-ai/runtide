// SPDX-License-Identifier: Apache-2.0

//! Auth payload merging, OAuth public projections, and session MCP credential
//! resolution.

use serde_json::{Map, Value};
use time::OffsetDateTime;
use zeroize::Zeroizing;

use super::validate_merged_oauth_secret;
use super::{CREDENTIAL_COLUMNS_C, CredentialRow, ResolvedMcpCredential};
use crate::kms::{Kms, field_aad, open};
use crate::{Store, StoreError};

impl Store {
    /// Resolves active bearer credentials for the session's attached vaults.
    ///
    /// Only active vaults and credentials are considered. The returned tokens
    /// stay in process memory for the outbound MCP request and must never be
    /// logged, emitted, or persisted. Expired OAuth credentials are returned
    /// with their expiry and refreshability so the runtime can refresh them.
    pub async fn resolve_session_mcp_credentials(
        &self,
        workspace_id: &str,
        vault_ids: &[String],
        kms: &dyn Kms,
    ) -> Result<Vec<ResolvedMcpCredential>, StoreError> {
        if vault_ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut conn = self.scoped_conn(workspace_id).await?;
        let rows: Vec<CredentialRow> = sqlx::query_as::<_, CredentialRow>(&format!(
            "SELECT {CREDENTIAL_COLUMNS_C} \
             FROM credentials c \
             JOIN vaults v ON v.id = c.vault_id AND v.workspace_id = c.workspace_id \
             WHERE c.workspace_id = $1 AND c.vault_id = ANY($2) \
               AND v.archived_at IS NULL AND c.archived_at IS NULL \
               AND c.auth_type IN ('static_bearer', 'mcp_oauth') \
             ORDER BY c.vault_id ASC, c.id ASC"
        ))
        .bind(workspace_id)
        .bind(vault_ids)
        .fetch_all(&mut *conn)
        .await?;
        drop(conn);
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let mut resolved = Vec::new();
        for credential in rows {
            let Some(mcp_server_url) = credential
                .auth_public
                .get("mcp_server_url")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
                .map(str::to_owned)
            else {
                continue;
            };
            let dek = self
                .get_dek_version(workspace_id, credential.secret_dek_version, kms)
                .await?;
            let aad = field_aad(workspace_id, &credential.id, "auth");
            let plain = Zeroizing::new(
                open(
                    &dek,
                    &aad,
                    &credential.secret_nonce,
                    &credential.secret_ciphertext,
                )
                .map_err(|error| StoreError::Crypto(error.to_string()))?,
            );
            let secret: Value = serde_json::from_slice(&plain)
                .map_err(|error| StoreError::Crypto(error.to_string()))?;
            let (token, expires_at, refreshable) = match credential.auth_type.as_str() {
                "static_bearer" => (secret.get("token").and_then(Value::as_str), None, false),
                "mcp_oauth" => {
                    let expires_at = credential
                        .auth_public
                        .get("expires_at")
                        .and_then(Value::as_str)
                        .or_else(|| secret.get("expires_at").and_then(Value::as_str))
                        .and_then(|text| {
                            OffsetDateTime::parse(
                                text,
                                &time::format_description::well_known::Rfc3339,
                            )
                            .ok()
                        });
                    let refreshable = secret.get("refresh").is_some_and(Value::is_object);
                    (
                        secret.get("access_token").and_then(Value::as_str),
                        expires_at,
                        refreshable,
                    )
                }
                _ => (None, None, false),
            };
            let Some(token) = token.filter(|value| !value.is_empty()) else {
                continue;
            };
            resolved.push(ResolvedMcpCredential {
                credential_id: credential.id,
                vault_id: credential.vault_id,
                auth_type: credential.auth_type,
                mcp_server_url,
                bearer_token: token.to_owned(),
                expires_at,
                refreshable,
            });
        }
        Ok(resolved)
    }
}

#[allow(clippy::too_many_lines)]
pub(super) fn merge_auth_update(
    auth_type: &str,
    public: &mut Map<String, Value>,
    secret: &mut Map<String, Value>,
    update: &Value,
) -> Result<(), StoreError> {
    let object = update
        .as_object()
        .ok_or_else(|| StoreError::Invalid("auth update must be an object".to_owned()))?;
    let update_type = object
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| StoreError::Invalid("auth.type is required".to_owned()))?;
    if update_type != auth_type {
        return Err(StoreError::Invalid(
            "auth.type cannot be changed after creation".to_owned(),
        ));
    }
    match auth_type {
        "static_bearer" => {
            if let Some(url) = object.get("mcp_server_url").and_then(Value::as_str)
                && public.get("mcp_server_url").and_then(Value::as_str) != Some(url)
            {
                return Err(StoreError::Invalid(
                    "auth.mcp_server_url is immutable".to_owned(),
                ));
            }
            if let Some(token) = object.get("token")
                && !token.is_null()
            {
                secret.insert("token".to_owned(), token.clone());
            }
            Ok(())
        }
        "mcp_oauth" => {
            if let Some(url) = object.get("mcp_server_url").and_then(Value::as_str)
                && public.get("mcp_server_url").and_then(Value::as_str) != Some(url)
            {
                return Err(StoreError::Invalid(
                    "auth.mcp_server_url is immutable".to_owned(),
                ));
            }
            if let Some(token) = object.get("access_token")
                && !token.is_null()
            {
                secret.insert("access_token".to_owned(), token.clone());
            }
            if let Some(expires_at) = object.get("expires_at") {
                if expires_at.is_null() {
                    public.remove("expires_at");
                    secret.remove("expires_at");
                } else {
                    public.insert("expires_at".to_owned(), expires_at.clone());
                    secret.insert("expires_at".to_owned(), expires_at.clone());
                }
            }
            if let Some(refresh) = object.get("refresh") {
                if refresh.is_null() {
                    secret.remove("refresh");
                } else {
                    let update_refresh = refresh.as_object().ok_or_else(|| {
                        StoreError::Invalid("auth.refresh must be an object".to_owned())
                    })?;
                    let mut merged = secret
                        .get("refresh")
                        .and_then(Value::as_object)
                        .cloned()
                        .unwrap_or_default();
                    for (key, value) in update_refresh {
                        match key.as_str() {
                            "refresh_token" | "token_endpoint" | "client_id" | "scope"
                            | "resource" => {
                                if value.is_null() {
                                    merged.remove(key);
                                } else {
                                    merged.insert(key.clone(), value.clone());
                                }
                            }
                            "token_endpoint_auth" => {
                                if value.is_null() {
                                    merged.remove(key);
                                } else {
                                    let update_auth = value.as_object().ok_or_else(|| {
                                        StoreError::Invalid(
                                            "auth.refresh.token_endpoint_auth must be an object"
                                                .to_owned(),
                                        )
                                    })?;
                                    let mut current_auth = merged
                                        .get(key)
                                        .and_then(Value::as_object)
                                        .cloned()
                                        .unwrap_or_default();
                                    for (subkey, subvalue) in update_auth {
                                        if !matches!(subkey.as_str(), "type" | "client_secret") {
                                            return Err(StoreError::Invalid(format!(
                                                "auth.refresh.token_endpoint_auth.{subkey} is not supported"
                                            )));
                                        }
                                        if subvalue.is_null() {
                                            current_auth.remove(subkey);
                                        } else {
                                            current_auth.insert(subkey.clone(), subvalue.clone());
                                        }
                                    }
                                    merged.insert(key.clone(), Value::Object(current_auth));
                                }
                            }
                            other => {
                                return Err(StoreError::Invalid(format!(
                                    "auth.refresh.{other} is not supported"
                                )));
                            }
                        }
                    }
                    secret.insert("refresh".to_owned(), Value::Object(merged));
                }
            }
            validate_merged_oauth_secret(secret)?;
            sync_oauth_public_projection(public, secret);
            Ok(())
        }
        "environment_variable" => {
            if let Some(name) = object.get("secret_name").and_then(Value::as_str)
                && public.get("secret_name").and_then(Value::as_str) != Some(name)
            {
                return Err(StoreError::Invalid(
                    "auth.secret_name is immutable".to_owned(),
                ));
            }
            if let Some(secret_value) = object.get("secret_value")
                && !secret_value.is_null()
            {
                secret.insert("secret_value".to_owned(), secret_value.clone());
            }
            if let Some(networking) = object.get("networking")
                && !networking.is_null()
            {
                public.insert("networking".to_owned(), networking.clone());
                secret.insert("networking".to_owned(), networking.clone());
            }
            if let Some(injection) = object.get("injection_location").and_then(Value::as_object) {
                let current = public
                    .entry("injection_location".to_owned())
                    .or_insert_with(|| serde_json::json!({"header": true, "body": true}));
                if let Some(current_obj) = current.as_object_mut() {
                    for key in ["header", "body"] {
                        if let Some(value) = injection.get(key) {
                            current_obj.insert(key.to_owned(), value.clone());
                        }
                    }
                    secret.insert(
                        "injection_location".to_owned(),
                        Value::Object(current_obj.clone()),
                    );
                }
            }
            Ok(())
        }
        other => Err(StoreError::Invalid(format!(
            "auth.type {other:?} is not supported"
        ))),
    }
}

/// Builds the non-secret public projection of an OAuth refresh configuration.
pub fn public_oauth_refresh(refresh: &Value) -> Option<Value> {
    let object = refresh.as_object()?;
    let token_endpoint = object.get("token_endpoint")?.clone();
    let client_id = object.get("client_id")?.clone();
    let auth_type = object
        .get("token_endpoint_auth")
        .and_then(Value::as_object)?
        .get("type")?
        .clone();
    let mut projection = Map::new();
    projection.insert("token_endpoint".to_owned(), token_endpoint);
    projection.insert("client_id".to_owned(), client_id);
    if let Some(resource) = object.get("resource")
        && !resource.is_null()
    {
        projection.insert("resource".to_owned(), resource.clone());
    }
    if let Some(scope) = object.get("scope")
        && !scope.is_null()
    {
        projection.insert("scope".to_owned(), scope.clone());
    }
    projection.insert(
        "token_endpoint_auth".to_owned(),
        serde_json::json!({ "type": auth_type }),
    );
    Some(Value::Object(projection))
}

#[rustfmt::skip] pub(crate) fn sync_oauth_public_projection(public: &mut Map<String, Value>, secret: &Map<String, Value>) {
    match secret.get("refresh").and_then(public_oauth_refresh) {
        Some(projection) => {
            public.insert("refresh".to_owned(), projection);
        }
        None => {
            public.remove("refresh");
        }
    }
}
