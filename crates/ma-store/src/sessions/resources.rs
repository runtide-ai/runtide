// SPDX-License-Identifier: Apache-2.0

//! Session resource resolution, mount validation, token lifecycle, and CRUD.

use serde_json::Value;
use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;
use zeroize::Zeroizing;

use super::{
    RESOURCE_COLUMNS, SessionResourceInput, SessionResourceRow, StoreError, mount_paths_overlap,
    normalize_mount_path, repo_name, slugify, validate_mount_path,
};
use crate::dek::ActiveDek;
use crate::kms::{Kms, field_aad, open, seal};
use crate::{Store, map_session_write_error};

pub(super) struct ResolvedResource {
    kind: String,
    file_id: Option<String>,
    memory_store_id: Option<String>,
    mount_path: String,
    access: Option<String>,
    name: Option<String>,
    description: Option<String>,
    instructions: Option<String>,
    url: Option<String>,
    checkout: Option<Value>,
    token_nonce: Option<Vec<u8>>,
    token_ciphertext: Option<Vec<u8>>,
    token_dek_version: i32,
}

impl Store {
    pub(super) async fn resolve_resource(
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        session_id: &str,
        resource_id: &str,
        input: &SessionResourceInput,
        dek: Option<&ActiveDek>,
    ) -> Result<ResolvedResource, StoreError> {
        match input.kind.as_str() {
            "file" => {
                let file_id = input
                    .file_id
                    .clone()
                    .ok_or_else(|| StoreError::Invalid("file_id is required".to_owned()))?;
                let exists: Option<String> = sqlx::query_scalar(
                    "SELECT id FROM files WHERE workspace_id = $1 AND id = $2 FOR SHARE",
                )
                .bind(workspace_id)
                .bind(&file_id)
                .fetch_optional(&mut **tx)
                .await?;
                if exists.is_none() {
                    return Err(StoreError::NotFound);
                }
                let mount_path = input
                    .mount_path
                    .clone()
                    .unwrap_or_else(|| format!("/mnt/session/uploads/{file_id}"));
                validate_mount_path(&mount_path)?;
                Ok(ResolvedResource {
                    kind: "file".to_owned(),
                    file_id: Some(file_id),
                    memory_store_id: None,
                    mount_path,
                    access: None,
                    name: None,
                    description: None,
                    instructions: None,
                    url: None,
                    checkout: None,
                    token_nonce: None,
                    token_ciphertext: None,
                    token_dek_version: 1,
                })
            }
            "memory_store" => {
                let store_id = input
                    .memory_store_id
                    .clone()
                    .ok_or_else(|| StoreError::Invalid("memory_store_id is required".to_owned()))?;
                let store: Option<(String, String, Option<OffsetDateTime>)> = sqlx::query_as(
                    "SELECT name, description, archived_at FROM memory_stores \
                     WHERE workspace_id = $1 AND id = $2 FOR SHARE",
                )
                .bind(workspace_id)
                .bind(&store_id)
                .fetch_optional(&mut **tx)
                .await?;
                let (name, description, archived_at) = store.ok_or(StoreError::NotFound)?;
                if archived_at.is_some() {
                    return Err(StoreError::Invalid("memory store is archived".to_owned()));
                }
                let base_mount_path = format!("/mnt/memory/{}", slugify(&name));
                let mount_path =
                    Self::unique_memory_mount_path(tx, session_id, &base_mount_path).await?;
                validate_mount_path(&mount_path)?;
                Ok(ResolvedResource {
                    kind: "memory_store".to_owned(),
                    file_id: None,
                    memory_store_id: Some(store_id),
                    mount_path,
                    access: Some(
                        input
                            .access
                            .clone()
                            .unwrap_or_else(|| "read_write".to_owned()),
                    ),
                    name: Some(name),
                    description: Some(description),
                    instructions: input.instructions.clone(),
                    url: None,
                    checkout: None,
                    token_nonce: None,
                    token_ciphertext: None,
                    token_dek_version: 1,
                })
            }
            "github_repository" => {
                let url = input
                    .url
                    .clone()
                    .ok_or_else(|| StoreError::Invalid("url is required".to_owned()))?;
                let token = input.authorization_token.clone().ok_or_else(|| {
                    StoreError::Invalid("authorization_token is required".to_owned())
                })?;
                let active = dek.ok_or_else(|| {
                    StoreError::Crypto("workspace data key unavailable".to_owned())
                })?;
                let aad = field_aad(workspace_id, resource_id, "github_token");
                let (nonce, ciphertext) = seal(&active.key, &aad, token.as_bytes())?;
                let mount_path = input
                    .mount_path
                    .clone()
                    .unwrap_or_else(|| format!("/workspace/{}", repo_name(&url)));
                validate_mount_path(&mount_path)?;
                Ok(ResolvedResource {
                    kind: "github_repository".to_owned(),
                    file_id: None,
                    memory_store_id: None,
                    mount_path,
                    access: None,
                    name: None,
                    description: None,
                    instructions: None,
                    url: Some(url),
                    checkout: input.checkout.clone(),
                    token_nonce: Some(nonce),
                    token_ciphertext: Some(ciphertext),
                    token_dek_version: active.version,
                })
            }
            other => Err(StoreError::Invalid(format!(
                "resource type {other:?} is not supported"
            ))),
        }
    }

    pub(super) async fn unique_memory_mount_path(
        tx: &mut Transaction<'_, Postgres>,
        session_id: &str,
        base: &str,
    ) -> Result<String, StoreError> {
        let existing: Vec<String> =
            sqlx::query_scalar("SELECT mount_path FROM session_resources WHERE session_id = $1")
                .bind(session_id)
                .fetch_all(&mut **tx)
                .await?;
        let normalized_base = normalize_mount_path(base);
        let base_parent_overlaps = existing.iter().any(|path| {
            let normalized = normalize_mount_path(path);
            normalized == "/"
                || normalized_base
                    .strip_prefix(&normalized)
                    .is_some_and(|rest| rest.starts_with('/'))
        });
        if base_parent_overlaps {
            return Err(StoreError::Conflict(
                "memory store mount path overlaps an existing session resource".to_owned(),
            ));
        }
        let mut candidate = normalized_base.clone();
        for attempt in 2usize..=1000 {
            if !existing
                .iter()
                .any(|path| mount_paths_overlap(path, &candidate))
            {
                return Ok(candidate);
            }
            candidate = format!("{normalized_base}-{attempt}");
        }
        Err(StoreError::Conflict(
            "memory store mount path conflicts with an existing session resource".to_owned(),
        ))
    }

    pub(super) async fn ensure_resource_not_duplicated(
        tx: &mut Transaction<'_, Postgres>,
        session_id: &str,
        resolved: &ResolvedResource,
    ) -> Result<(), StoreError> {
        if let Some(store_id) = &resolved.memory_store_id {
            let existing: Option<String> = sqlx::query_scalar(
                "SELECT id FROM session_resources \
                 WHERE session_id = $1 AND memory_store_id = $2 LIMIT 1",
            )
            .bind(session_id)
            .bind(store_id)
            .fetch_optional(&mut **tx)
            .await?;
            if existing.is_some() {
                return Err(StoreError::Conflict(
                    "memory store resource is already attached to this session".to_owned(),
                ));
            }
        }
        let normalized = normalize_mount_path(&resolved.mount_path);
        let prefix = if normalized == "/" {
            "/".to_owned()
        } else {
            format!("{normalized}/")
        };
        let overlapping: Option<String> = sqlx::query_scalar(
            "WITH existing AS ( \
                 SELECT id, \
                        CASE WHEN rtrim(mount_path, '/') = '' THEN '/' \
                             ELSE rtrim(mount_path, '/') END AS normalized_mount \
                 FROM session_resources \
                 WHERE session_id = $1 \
             ) \
             SELECT id FROM existing \
             WHERE normalized_mount = $2 \
                OR $2 = '/' \
                OR normalized_mount = '/' \
                OR starts_with(normalized_mount, $3) \
                OR starts_with($2, CASE WHEN normalized_mount = '/' THEN '/' \
                                        ELSE normalized_mount || '/' END) \
             LIMIT 1",
        )
        .bind(session_id)
        .bind(&normalized)
        .bind(&prefix)
        .fetch_optional(&mut **tx)
        .await?;
        if overlapping.is_some() {
            return Err(StoreError::Conflict(
                "resource mount path overlaps an existing session resource".to_owned(),
            ));
        }
        Ok(())
    }

    pub(super) async fn insert_resource(
        tx: &mut Transaction<'_, Postgres>,
        resource_id: &str,
        workspace_id: &str,
        session_id: &str,
        resolved: &ResolvedResource,
    ) -> Result<SessionResourceRow, StoreError> {
        let sql = format!(
            "INSERT INTO session_resources \
             (id, workspace_id, session_id, type, file_id, memory_store_id, mount_path, \
              access, name, description, instructions, url, checkout, token_nonce, \
              token_ciphertext, token_dek_version) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16) \
             RETURNING {RESOURCE_COLUMNS}"
        );
        sqlx::query_as::<_, SessionResourceRow>(&sql)
            .bind(resource_id)
            .bind(workspace_id)
            .bind(session_id)
            .bind(&resolved.kind)
            .bind(&resolved.file_id)
            .bind(&resolved.memory_store_id)
            .bind(&resolved.mount_path)
            .bind(&resolved.access)
            .bind(&resolved.name)
            .bind(&resolved.description)
            .bind(&resolved.instructions)
            .bind(&resolved.url)
            .bind(&resolved.checkout)
            .bind(&resolved.token_nonce)
            .bind(&resolved.token_ciphertext)
            .bind(resolved.token_dek_version)
            .fetch_one(&mut **tx)
            .await
            .map_err(|error| map_session_write_error(error, "session resource already exists"))
    }

    /// Lists all resources attached to a session.
    pub async fn list_all_session_resources(
        &self,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<Vec<SessionResourceRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let exists: Option<String> =
            sqlx::query_scalar("SELECT id FROM sessions WHERE workspace_id = $1 AND id = $2")
                .bind(workspace_id)
                .bind(session_id)
                .fetch_optional(&mut *conn)
                .await?;
        if exists.is_none() {
            return Err(StoreError::NotFound);
        }
        sqlx::query_as::<_, SessionResourceRow>(&format!(
            "SELECT {RESOURCE_COLUMNS} FROM session_resources \
             WHERE workspace_id = $1 AND session_id = $2 \
             ORDER BY created_at ASC, id ASC"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Resolves the decrypted token for an active `github_repository` resource.
    ///
    /// Returns `None` when the resource does not exist in this workspace/session,
    /// is not a GitHub repository resource, has no stored token, or its session is
    /// archived or gone. The plaintext is returned only to authorized runtime
    /// callers and must not be logged or emitted in events.
    pub async fn get_active_github_resource_token(
        &self,
        workspace_id: &str,
        session_id: &str,
        resource_id: &str,
        kms: &dyn Kms,
    ) -> Result<Option<String>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let row: Option<(Vec<u8>, Vec<u8>, i32)> = sqlx::query_as(
            "SELECT sr.token_nonce, sr.token_ciphertext, sr.token_dek_version \
             FROM session_resources sr \
             JOIN sessions s ON s.id = sr.session_id AND s.workspace_id = sr.workspace_id \
             WHERE sr.workspace_id = $1 AND sr.session_id = $2 AND sr.id = $3 \
               AND sr.type = 'github_repository' AND s.archived_at IS NULL \
               AND sr.token_nonce IS NOT NULL AND sr.token_ciphertext IS NOT NULL",
        )
        .bind(workspace_id)
        .bind(session_id)
        .bind(resource_id)
        .fetch_optional(&mut *conn)
        .await?;
        drop(conn);
        let Some((nonce, ciphertext, dek_version)) = row else {
            return Ok(None);
        };
        let dek = self.get_dek_version(workspace_id, dek_version, kms).await?;
        let aad = field_aad(workspace_id, resource_id, "github_token");
        let plain = Zeroizing::new(
            open(&dek, &aad, &nonce, &ciphertext)
                .map_err(|error| StoreError::Crypto(error.to_string()))?,
        );
        String::from_utf8(plain.to_vec())
            .map(Some)
            .map_err(|error| StoreError::Crypto(error.to_string()))
    }
}
