// SPDX-License-Identifier: Apache-2.0

//! File metadata records; blob contents live in the configured `BlobStore`.

use ma_domain::authorization::{AccessScope, Action, ResourceType};
use serde_json::Value;
use sqlx::{FromRow, PgConnection, Postgres, QueryBuilder};
use time::OffsetDateTime;

use crate::attribution::{ResourceAttribution, resolve_privacy_attribution};
use crate::authorization::{ResourceTarget, push_access_scope, push_resource_id_filter};
use crate::resource_access::{ResourceAccess, revoke_resource_grants_tx};
use crate::{Store, StoreError};

/// Stored file metadata.
#[derive(Debug, Clone, FromRow)]
pub struct FileRow {
    /// File identifier.
    pub id: String,
    /// Owning workspace.
    pub workspace_id: String,
    /// Uploaded filename.
    pub filename: String,
    /// MIME type.
    pub mime_type: String,
    /// Size in bytes.
    pub size_bytes: i64,
    /// SHA-256 of the content.
    pub sha256: String,
    /// Blob key in the blob store.
    pub blob_key: String,
    /// Whether content can be downloaded.
    pub downloadable: bool,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
}

impl Store {
    /// Inserts file metadata.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_file(
        &self,
        id: &str,
        workspace_id: &str,
        filename: &str,
        mime_type: &str,
        size_bytes: i64,
        sha256: &str,
        blob_key: &str,
        actor: impl Into<ResourceAttribution>,
    ) -> Result<FileRow, StoreError> {
        let attribution = actor.into();
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let resolved = resolve_privacy_attribution(&mut tx, workspace_id, &attribution).await?;
        let row = sqlx::query_as::<_, FileRow>(
            "INSERT INTO files \
             (id, workspace_id, filename, mime_type, size_bytes, sha256, blob_key, \
              owner_subject_type, owner_subject_id, created_by_principal_id) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) \
             RETURNING id, workspace_id, filename, mime_type, size_bytes, sha256, blob_key, \
                       downloadable, created_at",
        )
        .bind(id)
        .bind(workspace_id)
        .bind(filename)
        .bind(mime_type)
        .bind(size_bytes)
        .bind(sha256)
        .bind(blob_key)
        .bind(resolved.owner_subject_type)
        .bind(resolved.owner_subject_id)
        .bind(resolved.created_by_principal_id)
        .fetch_one(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            &attribution.audit_actor,
            "file.create",
            Some("file"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Fetches one file record for internal capability callers.
    pub async fn get_file(&self, workspace_id: &str, id: &str) -> Result<FileRow, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, FileRow>(
            "SELECT id, workspace_id, filename, mime_type, size_bytes, sha256, blob_key, \
                    downloadable, created_at \
             FROM files WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(StoreError::NotFound)
    }

    /// Fetches one file record under the caller's compiled `file` `view` scope.
    pub async fn authorized_get_file(
        &self,
        access: &ResourceAccess<'_>,
        id: &str,
    ) -> Result<FileRow, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point(access, ResourceType::File, id, Action::View, false)
            .await?;
        let scope = gate.scope().clone();
        let row = fetch_file_scoped(&mut gate.tx, &scope, workspace_id, id)
            .await?
            .ok_or(StoreError::NotFound)?;
        gate.commit_allowed(self, access).await?;
        Ok(row)
    }

    /// Lists files for internal capability/test callers with no privacy filter.
    ///
    /// User-facing handlers must use `authorized_list_files` so the compiled
    /// `AccessScope` predicate is applied.
    pub async fn list_files(
        &self,
        workspace_id: &str,
        scope_id: Option<&str>,
        after_id: Option<&str>,
        before_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<FileRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        list_files_scoped(
            &mut conn,
            workspace_id,
            &AccessScope::All,
            scope_id,
            after_id,
            before_id,
            limit,
        )
        .await
    }

    /// Lists files under the caller's compiled `file` `view` scope.
    pub async fn authorized_list_files(
        &self,
        access: &ResourceAccess<'_>,
        scope_id: Option<&str>,
        after_id: Option<&str>,
        before_id: Option<&str>,
        limit: i64,
        audit_details: Option<&Value>,
    ) -> Result<Vec<FileRow>, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_list(access, ResourceType::File)
            .await?;
        let scope = gate.scope().clone();
        let rows = list_files_scoped(
            &mut gate.tx,
            workspace_id,
            &scope,
            scope_id,
            after_id,
            before_id,
            limit,
        )
        .await?;
        let ids: Vec<String> = rows.iter().map(|row| row.id.clone()).collect();
        gate.commit_listed(self, access, &ids, audit_details)
            .await?;
        Ok(rows)
    }

    /// Deletes a file record for internal capability callers.
    pub async fn delete_file(
        &self,
        workspace_id: &str,
        id: &str,
        actor: &str,
    ) -> Result<FileRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let row = delete_file_tx(self, &mut tx, workspace_id, id, actor, None).await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Deletes a file under the caller's compiled `file` `delete` scope.
    pub async fn authorized_delete_file(
        &self,
        access: &ResourceAccess<'_>,
        id: &str,
    ) -> Result<FileRow, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point(access, ResourceType::File, id, Action::Delete, true)
            .await?;
        let row = delete_file_tx(
            self,
            &mut gate.tx,
            workspace_id,
            id,
            access.actor,
            Some(access.subject.primary.subject_id.as_str()),
        )
        .await?;
        gate.commit_allowed(self, access).await?;
        Ok(row)
    }
}

async fn fetch_file_scoped(
    conn: &mut PgConnection,
    scope: &AccessScope,
    workspace_id: &str,
    id: &str,
) -> Result<Option<FileRow>, StoreError> {
    let target = ResourceTarget::for_table("f", ResourceType::File)?;
    let mut builder = QueryBuilder::<Postgres>::new(
        "SELECT f.id, f.workspace_id, f.filename, \
        f.mime_type, f.size_bytes, f.sha256, f.blob_key, f.downloadable, f.created_at \
        FROM files f WHERE f.workspace_id = ",
    );
    builder.push_bind(workspace_id);
    builder.push(" AND ");
    push_access_scope(&mut builder, scope, &target)?;
    builder.push(" AND ");
    push_resource_id_filter(&mut builder, &target, id);
    builder
        .build_query_as::<FileRow>()
        .fetch_optional(conn)
        .await
        .map_err(Into::into)
}

async fn list_files_scoped(
    conn: &mut PgConnection,
    workspace_id: &str,
    scope: &AccessScope,
    scope_id: Option<&str>,
    after_id: Option<&str>,
    before_id: Option<&str>,
    limit: i64,
) -> Result<Vec<FileRow>, StoreError> {
    let target = ResourceTarget::for_table("f", ResourceType::File)?;
    let mut builder = QueryBuilder::<Postgres>::new(
        "SELECT f.id, f.workspace_id, f.filename, \
        f.mime_type, f.size_bytes, f.sha256, f.blob_key, f.downloadable, f.created_at \
        FROM files f WHERE f.workspace_id = ",
    );
    builder.push_bind(workspace_id);
    if let Some(before) = before_id {
        builder.push(" AND f.id < ");
        builder.push_bind(before);
    } else if let Some(after) = after_id {
        builder.push(" AND f.id > ");
        builder.push_bind(after);
    }
    builder.push(" AND (");
    builder.push_bind(scope_id).push(
        "::text IS NULL OR EXISTS ( \
        SELECT 1 FROM session_resources sr \
        WHERE sr.workspace_id = f.workspace_id \
          AND sr.session_id = ",
    );
    builder.push_bind(scope_id);
    builder.push(" AND sr.file_id = f.id)) AND ");
    push_access_scope(&mut builder, scope, &target)?;
    if before_id.is_some() {
        builder.push(" ORDER BY f.id DESC");
    } else {
        builder.push(" ORDER BY f.id ASC");
    }
    builder.push(" LIMIT ").push_bind(limit);
    builder
        .build_query_as::<FileRow>()
        .fetch_all(conn)
        .await
        .map_err(Into::into)
}

async fn delete_file_tx(
    store: &Store,
    tx: &mut sqlx::Transaction<'_, Postgres>,
    workspace_id: &str,
    id: &str,
    actor: &str,
    revoked_by_principal_id: Option<&str>,
) -> Result<FileRow, StoreError> {
    let row = sqlx::query_as::<_, FileRow>(
        "DELETE FROM files WHERE workspace_id = $1 AND id = $2 \
         RETURNING id, workspace_id, filename, mime_type, size_bytes, sha256, blob_key, \
                   downloadable, created_at",
    )
    .bind(workspace_id)
    .bind(id)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(StoreError::NotFound)?;
    revoke_resource_grants_tx(
        tx,
        workspace_id,
        ResourceType::File,
        id,
        revoked_by_principal_id,
    )
    .await?;
    store
        .append_audit(
            tx,
            workspace_id,
            actor,
            "file.delete",
            Some("file"),
            Some(id),
            "success",
            None,
        )
        .await?;
    Ok(row)
}
