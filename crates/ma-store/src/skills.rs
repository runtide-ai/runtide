// SPDX-License-Identifier: Apache-2.0

//! Skills and immutable skill versions.

use sqlx::{FromRow, PgConnection};
use time::OffsetDateTime;

use crate::attribution::ResourceAttribution;
use crate::{Store, StoreError};

async fn fetch_skill_version(
    conn: &mut PgConnection,
    workspace_id: &str,
    skill_id: &str,
    version: &str,
) -> Result<Option<SkillVersionRow>, StoreError> {
    let resolved = if version == "latest" {
        let latest: Option<Option<String>> = sqlx::query_scalar(
            "SELECT latest_version FROM skills WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(skill_id)
        .fetch_optional(&mut *conn)
        .await?;
        match latest {
            None => return Ok(None),
            Some(Some(latest)) => latest,
            Some(None) => match sqlx::query_scalar(
                "SELECT version FROM skill_versions \
                 WHERE workspace_id = $1 AND skill_id = $2 \
                 ORDER BY version::integer DESC LIMIT 1",
            )
            .bind(workspace_id)
            .bind(skill_id)
            .fetch_optional(&mut *conn)
            .await?
            {
                Some(version) => version,
                None => return Ok(None),
            },
        }
    } else {
        version.to_owned()
    };
    sqlx::query_as::<_, SkillVersionRow>(
        "SELECT id, workspace_id, skill_id, version, name, description, directory, \
                bundle_key, size_bytes, content_sha256, created_at \
         FROM skill_versions \
         WHERE workspace_id = $1 AND skill_id = $2 AND (version = $3 OR id = $3)",
    )
    .bind(workspace_id)
    .bind(skill_id)
    .bind(&resolved)
    .fetch_optional(&mut *conn)
    .await
    .map_err(Into::into)
}

/// Stored skill.
#[derive(Debug, Clone, FromRow)]
pub struct SkillRow {
    /// Skill identifier.
    pub id: String,
    /// Owning workspace.
    pub workspace_id: String,
    /// Display title.
    pub display_title: Option<String>,
    /// Source label (`custom`).
    pub source: String,
    /// Latest version label.
    pub latest_version: Option<String>,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
    /// Update timestamp.
    pub updated_at: OffsetDateTime,
}

/// Stored skill version.
#[derive(Debug, Clone, FromRow)]
pub struct SkillVersionRow {
    /// Version record identifier.
    pub id: String,
    /// Owning workspace.
    pub workspace_id: String,
    /// Parent skill identifier.
    pub skill_id: String,
    /// Version label.
    pub version: String,
    /// Skill name (top-level directory).
    pub name: String,
    /// Description.
    pub description: String,
    /// Directory label.
    pub directory: String,
    /// Blob key of the zip bundle.
    pub bundle_key: String,
    /// Bundle size in bytes.
    pub size_bytes: i64,
    /// Bundle SHA-256.
    pub content_sha256: String,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
}

impl Store {
    /// Creates a skill with its first version.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_skill(
        &self,
        id: &str,
        version_id: &str,
        workspace_id: &str,
        display_title: Option<&str>,
        name: &str,
        description: &str,
        directory: &str,
        bundle_key: &str,
        size_bytes: i64,
        content_sha256: &str,
        actor: impl Into<ResourceAttribution>,
    ) -> Result<(SkillRow, SkillVersionRow), StoreError> {
        let attribution = actor.into();
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let skill = sqlx::query_as::<_, SkillRow>(
            "INSERT INTO skills \
             (id, workspace_id, display_title, source, latest_version, next_version, \
              created_by_principal_id) \
             VALUES ($1, $2, $3, 'custom', '1', 1, $4) \
             RETURNING id, workspace_id, display_title, source, latest_version, \
                       created_at, updated_at",
        )
        .bind(id)
        .bind(workspace_id)
        .bind(display_title)
        .bind(attribution.created_by_principal_id())
        .fetch_one(&mut *tx)
        .await?;
        let version = sqlx::query_as::<_, SkillVersionRow>(
            "INSERT INTO skill_versions \
             (id, workspace_id, skill_id, version, name, description, directory, \
              bundle_key, size_bytes, content_sha256) \
             VALUES ($1, $2, $3, '1', $4, $5, $6, $7, $8, $9) \
             RETURNING id, workspace_id, skill_id, version, name, description, directory, \
                       bundle_key, size_bytes, content_sha256, created_at",
        )
        .bind(version_id)
        .bind(workspace_id)
        .bind(id)
        .bind(name)
        .bind(description)
        .bind(directory)
        .bind(bundle_key)
        .bind(size_bytes)
        .bind(content_sha256)
        .fetch_one(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            &attribution.audit_actor,
            "skill.create",
            Some("skill"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok((skill, version))
    }

    /// Fetches a skill.
    pub async fn get_skill(&self, workspace_id: &str, id: &str) -> Result<SkillRow, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, SkillRow>(
            "SELECT id, workspace_id, display_title, source, latest_version, \
                    created_at, updated_at \
             FROM skills WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(StoreError::NotFound)
    }

    /// Lists skills ordered by identifier.
    pub async fn list_skills(
        &self,
        workspace_id: &str,
        after_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<SkillRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, SkillRow>(
            "SELECT id, workspace_id, display_title, source, latest_version, \
                    created_at, updated_at \
             FROM skills \
             WHERE workspace_id = $1 AND ($2::text IS NULL OR id > $2) \
             ORDER BY id ASC LIMIT $3",
        )
        .bind(workspace_id)
        .bind(after_id)
        .bind(limit)
        .fetch_all(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Deletes a skill and returns the blob keys of its versions.
    pub async fn delete_skill(
        &self,
        workspace_id: &str,
        id: &str,
        actor: &str,
    ) -> Result<Vec<String>, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let exists: Option<String> = sqlx::query_scalar(
            "SELECT id FROM skills WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        if exists.is_none() {
            return Err(StoreError::NotFound);
        }
        let keys: Vec<String> = sqlx::query_scalar(
            "SELECT bundle_key FROM skill_versions WHERE workspace_id = $1 AND skill_id = $2",
        )
        .bind(workspace_id)
        .bind(id)
        .fetch_all(&mut *tx)
        .await?;
        sqlx::query("DELETE FROM skills WHERE workspace_id = $1 AND id = $2")
            .bind(workspace_id)
            .bind(id)
            .execute(&mut *tx)
            .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "skill.delete",
            Some("skill"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(keys)
    }

    /// Creates a new version of an existing skill.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_skill_version(
        &self,
        version_id: &str,
        workspace_id: &str,
        skill_id: &str,
        name: &str,
        description: &str,
        directory: &str,
        bundle_key: &str,
        size_bytes: i64,
        content_sha256: &str,
        actor: &str,
    ) -> Result<SkillVersionRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let current_next: Option<i32> = sqlx::query_scalar(
            "SELECT next_version FROM skills WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(skill_id)
        .fetch_optional(&mut *tx)
        .await?;
        let next = current_next.ok_or(StoreError::NotFound)? + 1;
        let version = next.to_string();
        let row = sqlx::query_as::<_, SkillVersionRow>(
            "INSERT INTO skill_versions \
             (id, workspace_id, skill_id, version, name, description, directory, \
              bundle_key, size_bytes, content_sha256) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) \
             RETURNING id, workspace_id, skill_id, version, name, description, directory, \
                       bundle_key, size_bytes, content_sha256, created_at",
        )
        .bind(version_id)
        .bind(workspace_id)
        .bind(skill_id)
        .bind(&version)
        .bind(name)
        .bind(description)
        .bind(directory)
        .bind(bundle_key)
        .bind(size_bytes)
        .bind(content_sha256)
        .fetch_one(&mut *tx)
        .await?;
        sqlx::query(
            "UPDATE skills SET latest_version = $3, next_version = $4, updated_at = now() \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(skill_id)
        .bind(&version)
        .bind(next)
        .execute(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "skill_version.create",
            Some("skill_version"),
            Some(version_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Lists versions of a skill ordered by identifier.
    pub async fn list_skill_versions(
        &self,
        workspace_id: &str,
        skill_id: &str,
        after_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<SkillVersionRow>, StoreError> {
        let _ = self.get_skill(workspace_id, skill_id).await?;
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, SkillVersionRow>(
            "SELECT id, workspace_id, skill_id, version, name, description, directory, \
                    bundle_key, size_bytes, content_sha256, created_at \
             FROM skill_versions \
             WHERE workspace_id = $1 AND skill_id = $2 \
               AND ($3::text IS NULL OR id > $3) \
             ORDER BY id ASC LIMIT $4",
        )
        .bind(workspace_id)
        .bind(skill_id)
        .bind(after_id)
        .bind(limit)
        .fetch_all(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Fetches a skill version by label, version record id, or the `latest` alias.
    pub async fn get_skill_version(
        &self,
        workspace_id: &str,
        skill_id: &str,
        version: &str,
    ) -> Result<SkillVersionRow, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        fetch_skill_version(&mut conn, workspace_id, skill_id, version)
            .await?
            .ok_or(StoreError::NotFound)
    }

    /// Resolves declared `(skill_id, version)` references in request order.
    ///
    /// `version` accepts a version label, a skill version record id, or `"latest"`.
    /// References that do not resolve in the workspace are omitted.
    pub async fn resolve_skill_versions(
        &self,
        workspace_id: &str,
        requested: &[(String, String)],
    ) -> Result<Vec<SkillVersionRow>, StoreError> {
        if requested.is_empty() {
            return Ok(Vec::new());
        }
        let mut conn = self.scoped_conn(workspace_id).await?;
        let mut resolved = Vec::with_capacity(requested.len());
        for (skill_id, version) in requested {
            if let Some(row) =
                fetch_skill_version(&mut conn, workspace_id, skill_id, version).await?
            {
                resolved.push(row);
            }
        }
        Ok(resolved)
    }

    /// Deletes a skill version and returns its version id and bundle blob key.
    pub async fn delete_skill_version(
        &self,
        workspace_id: &str,
        skill_id: &str,
        version: &str,
        actor: &str,
    ) -> Result<(String, String), StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let skill: Option<String> = sqlx::query_scalar(
            "SELECT id FROM skills WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(skill_id)
        .fetch_optional(&mut *tx)
        .await?;
        if skill.is_none() {
            return Err(StoreError::NotFound);
        }
        let deleted: Option<(String, String)> = sqlx::query_as(
            "DELETE FROM skill_versions \
             WHERE workspace_id = $1 AND skill_id = $2 AND version = $3 \
             RETURNING id, bundle_key",
        )
        .bind(workspace_id)
        .bind(skill_id)
        .bind(version)
        .fetch_optional(&mut *tx)
        .await?;
        let (version_id, bundle_key) = deleted.ok_or(StoreError::NotFound)?;
        let latest: Option<String> = sqlx::query_scalar(
            "SELECT version FROM skill_versions WHERE skill_id = $1 \
             ORDER BY version::integer DESC LIMIT 1",
        )
        .bind(skill_id)
        .fetch_optional(&mut *tx)
        .await?;
        sqlx::query(
            "UPDATE skills SET latest_version = $3, updated_at = now() \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(skill_id)
        .bind(&latest)
        .execute(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "skill_version.delete",
            Some("skill_version"),
            Some(skill_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok((version_id, bundle_key))
    }
}
