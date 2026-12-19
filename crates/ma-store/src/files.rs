// SPDX-License-Identifier: Apache-2.0

//! File metadata records; blob contents live in the configured `BlobStore`.

use sqlx::FromRow;
use time::OffsetDateTime;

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
        actor: &str,
    ) -> Result<FileRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let row = sqlx::query_as::<_, FileRow>(
            "INSERT INTO files \
             (id, workspace_id, filename, mime_type, size_bytes, sha256, blob_key) \
             VALUES ($1, $2, $3, $4, $5, $6, $7) \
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
        .fetch_one(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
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

    /// Fetches one file record.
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

    /// Lists files ordered by identifier with id-based bounds and optional session scope.
    pub async fn list_files(
        &self,
        workspace_id: &str,
        scope_id: Option<&str>,
        after_id: Option<&str>,
        before_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<FileRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        if let Some(before) = before_id {
            return sqlx::query_as::<_, FileRow>(
                "SELECT id, workspace_id, filename, mime_type, size_bytes, sha256, blob_key, \
                        downloadable, created_at \
                 FROM files \
                 WHERE workspace_id = $1 AND id < $2 \
                   AND ($3::text IS NULL OR EXISTS ( \
                     SELECT 1 FROM session_resources sr \
                     WHERE sr.workspace_id = files.workspace_id \
                       AND sr.session_id = $3 AND sr.file_id = files.id)) \
                 ORDER BY id DESC LIMIT $4",
            )
            .bind(workspace_id)
            .bind(before)
            .bind(scope_id)
            .bind(limit)
            .fetch_all(&mut *conn)
            .await
            .map_err(Into::into);
        }
        sqlx::query_as::<_, FileRow>(
            "SELECT id, workspace_id, filename, mime_type, size_bytes, sha256, blob_key, \
                    downloadable, created_at \
             FROM files \
             WHERE workspace_id = $1 \
               AND ($2::text IS NULL OR id > $2) \
               AND ($3::text IS NULL OR EXISTS ( \
                 SELECT 1 FROM session_resources sr \
                 WHERE sr.workspace_id = files.workspace_id \
                   AND sr.session_id = $3 AND sr.file_id = files.id)) \
             ORDER BY id ASC LIMIT $4",
        )
        .bind(workspace_id)
        .bind(after_id)
        .bind(scope_id)
        .bind(limit)
        .fetch_all(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Deletes a file record and returns it so the caller can remove the blob.
    pub async fn delete_file(
        &self,
        workspace_id: &str,
        id: &str,
        actor: &str,
    ) -> Result<FileRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let row = sqlx::query_as::<_, FileRow>(
            "DELETE FROM files WHERE workspace_id = $1 AND id = $2 \
             RETURNING id, workspace_id, filename, mime_type, size_bytes, sha256, blob_key, \
                       downloadable, created_at",
        )
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "file.delete",
            Some("file"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }
}
