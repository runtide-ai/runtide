// SPDX-License-Identifier: Apache-2.0

//! Transactional memory-store and memory write helpers shared by API writes and dream completion.

use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;

use crate::StoreError;
use crate::attribution::{ResourceAttribution, resolve_privacy_attribution};
use crate::memory::{MemoryRow, MemoryStoreRow};

pub(crate) fn content_sha256(content: &str) -> String {
    hex::encode(Sha256::digest(content.as_bytes()))
}

pub(crate) fn content_size(content: &str) -> Result<i32, StoreError> {
    i32::try_from(content.len()).map_err(|_| StoreError::Invalid("content is too large".to_owned()))
}

pub(crate) fn map_path_conflict(error: sqlx::Error) -> StoreError {
    if let sqlx::Error::Database(database_error) = &error
        && database_error.code().as_deref() == Some("23505")
    {
        return StoreError::MemoryPathConflict;
    }
    StoreError::Database(error)
}

pub(crate) async fn ensure_store_active(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    store_id: &str,
) -> Result<(), StoreError> {
    let archived_at: Option<Option<OffsetDateTime>> = sqlx::query_scalar(
        "SELECT archived_at FROM memory_stores \
         WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
    )
    .bind(workspace_id)
    .bind(store_id)
    .fetch_optional(&mut **tx)
    .await?;
    match archived_at {
        None => Err(StoreError::NotFound),
        Some(Some(_)) => Err(StoreError::Conflict("memory store is archived".to_owned())),
        Some(None) => Ok(()),
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn insert_memory_store(
    store: &crate::Store,
    tx: &mut Transaction<'_, Postgres>,
    id: &str,
    workspace_id: &str,
    name: &str,
    description: &str,
    metadata: &Value,
    attribution: &ResourceAttribution,
) -> Result<MemoryStoreRow, StoreError> {
    if metadata.as_object().is_some_and(|object| object.len() > 16) {
        return Err(StoreError::Invalid(
            "metadata must contain at most 16 pairs".to_owned(),
        ));
    }
    let resolved = resolve_privacy_attribution(tx, workspace_id, attribution).await?;
    let row = sqlx::query_as::<_, MemoryStoreRow>(
        "INSERT INTO memory_stores \
         (id, workspace_id, name, description, metadata, owner_subject_type, owner_subject_id, \
          created_by_principal_id) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8) \
         RETURNING id, workspace_id, name, description, metadata, archived_at, \
                   created_at, updated_at",
    )
    .bind(id)
    .bind(workspace_id)
    .bind(name)
    .bind(description)
    .bind(metadata)
    .bind(resolved.owner_subject_type)
    .bind(resolved.owner_subject_id)
    .bind(resolved.created_by_principal_id)
    .fetch_one(&mut **tx)
    .await?;
    store
        .append_audit(
            tx,
            workspace_id,
            &attribution.audit_actor,
            "memory_store.create",
            Some("memory_store"),
            Some(id),
            "success",
            None,
        )
        .await?;
    Ok(row)
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn insert_memory(
    store: &crate::Store,
    tx: &mut Transaction<'_, Postgres>,
    id: &str,
    version_id: &str,
    workspace_id: &str,
    store_id: &str,
    path: &str,
    content: &str,
    actor: &str,
) -> Result<MemoryRow, StoreError> {
    ensure_store_active(tx, workspace_id, store_id).await?;
    let existing: Option<String> = sqlx::query_scalar(
        "SELECT id FROM memories \
         WHERE memory_store_id = $1 \
           AND (lower(path) = lower($2) \
                OR left(lower(path), length(lower($2)) + 1) = lower($2) || '/' \
                OR left(lower($2), length(lower(path)) + 1) = lower(path) || '/') \
         LIMIT 1",
    )
    .bind(store_id)
    .bind(path)
    .fetch_optional(&mut **tx)
    .await?;
    if existing.is_some() {
        return Err(StoreError::MemoryPathConflict);
    }
    let sha = content_sha256(content);
    let size = content_size(content)?;
    let row = sqlx::query_as::<_, MemoryRow>(
        "INSERT INTO memories \
         (id, workspace_id, memory_store_id, path, content, content_sha256, \
          content_size_bytes, version, memory_version_id) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, 1, $8) \
         RETURNING id, workspace_id, memory_store_id, path, content, content_sha256, \
                   content_size_bytes, version, memory_version_id, created_at, updated_at",
    )
    .bind(id)
    .bind(workspace_id)
    .bind(store_id)
    .bind(path)
    .bind(content)
    .bind(&sha)
    .bind(size)
    .bind(version_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(map_path_conflict)?;
    sqlx::query(
        "INSERT INTO memory_versions \
         (id, workspace_id, memory_store_id, memory_id, version, path, operation, \
          content, content_size_bytes, content_sha256) \
         VALUES ($1, $2, $3, $4, 1, $5, 'created', $6, $7, $8)",
    )
    .bind(version_id)
    .bind(workspace_id)
    .bind(store_id)
    .bind(id)
    .bind(path)
    .bind(content)
    .bind(size)
    .bind(&sha)
    .execute(&mut **tx)
    .await?;
    store
        .append_audit(
            tx,
            workspace_id,
            actor,
            "memory.create",
            Some("memory"),
            Some(id),
            "success",
            None,
        )
        .await?;
    Ok(row)
}
