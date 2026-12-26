// SPDX-License-Identifier: Apache-2.0

//! Environment CRUD.

use serde_json::{Map, Value};
use sqlx::FromRow;
use time::OffsetDateTime;

use crate::attribution::ResourceAttribution;
use crate::{Store, StoreError, map_foreign_key_conflict, map_unique_conflict, merge_metadata};

/// Stored environment row.
#[derive(Debug, Clone, FromRow)]
pub struct EnvironmentRow {
    /// Environment identifier.
    pub id: String,
    /// Owning workspace.
    pub workspace_id: String,
    /// Environment name.
    pub name: String,
    /// Description.
    pub description: String,
    /// Environment config JSON (`self_hosted` only).
    pub config: Value,
    /// Free-form metadata.
    pub metadata: Value,
    /// Visible scope label.
    pub scope: String,
    /// Archive timestamp.
    pub archived_at: Option<OffsetDateTime>,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
    /// Update timestamp.
    pub updated_at: OffsetDateTime,
}

/// Mutable fields accepted by an environment update.
#[derive(Debug, Clone, Default)]
pub struct EnvironmentUpdate {
    /// New name.
    pub name: Option<String>,
    /// New description.
    pub description: Option<String>,
    /// New config JSON.
    pub config: Option<Value>,
    /// New metadata patch or clear.
    pub metadata: Option<Option<Map<String, Value>>>,
    /// New scope label.
    pub scope: Option<String>,
}

impl Store {
    /// Inserts an environment.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_environment(
        &self,
        id: &str,
        workspace_id: &str,
        name: &str,
        description: &str,
        config: &Value,
        metadata: &Value,
        scope: &str,
        actor: impl Into<ResourceAttribution>,
    ) -> Result<EnvironmentRow, StoreError> {
        if metadata.as_object().is_some_and(|object| object.len() > 16) {
            return Err(StoreError::Invalid(
                "metadata must contain at most 16 pairs".to_owned(),
            ));
        }
        let attribution = actor.into();
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let row = sqlx::query_as::<_, EnvironmentRow>(
            "INSERT INTO environments \
             (id, workspace_id, name, description, config, metadata, scope, \
              created_by_principal_id) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8) \
             RETURNING id, workspace_id, name, description, config, metadata, scope, \
                       archived_at, created_at, updated_at",
        )
        .bind(id)
        .bind(workspace_id)
        .bind(name)
        .bind(description)
        .bind(config)
        .bind(metadata)
        .bind(scope)
        .bind(attribution.created_by_principal_id())
        .fetch_one(&mut *tx)
        .await
        .map_err(|error| map_unique_conflict(error, "environment already exists"))?;
        self.append_audit(
            &mut tx,
            workspace_id,
            &attribution.audit_actor,
            "environment.create",
            Some("environment"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Fetches one environment.
    pub async fn get_environment(
        &self,
        workspace_id: &str,
        id: &str,
    ) -> Result<EnvironmentRow, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, EnvironmentRow>(
            "SELECT id, workspace_id, name, description, config, metadata, scope, \
                    archived_at, created_at, updated_at \
             FROM environments WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(StoreError::NotFound)
    }

    /// Lists environments ordered by identifier.
    pub async fn list_environments(
        &self,
        workspace_id: &str,
        include_archived: bool,
        after_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<EnvironmentRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, EnvironmentRow>(
            "SELECT id, workspace_id, name, description, config, metadata, scope, \
                    archived_at, created_at, updated_at \
             FROM environments \
             WHERE workspace_id = $1 \
               AND ($2 OR archived_at IS NULL) \
               AND ($3::text IS NULL OR id > $3) \
             ORDER BY id ASC LIMIT $4",
        )
        .bind(workspace_id)
        .bind(include_archived)
        .bind(after_id)
        .bind(limit)
        .fetch_all(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Updates provided environment fields.
    pub async fn update_environment(
        &self,
        workspace_id: &str,
        id: &str,
        update: EnvironmentUpdate,
        actor: &str,
    ) -> Result<EnvironmentRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let current = sqlx::query_as::<_, EnvironmentRow>(
            "SELECT id, workspace_id, name, description, config, metadata, scope, \
                    archived_at, created_at, updated_at \
             FROM environments WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        if current.archived_at.is_some() {
            return Err(StoreError::Conflict("environment is archived".to_owned()));
        }
        let name = update.name.as_deref().unwrap_or(&current.name);
        let description = update
            .description
            .as_deref()
            .unwrap_or(&current.description);
        let config = update.config.unwrap_or(current.config);
        let metadata = match update.metadata {
            Some(None) => serde_json::json!({}),
            Some(Some(patch)) => merge_metadata(&current.metadata, &patch),
            None => current.metadata,
        };
        if metadata.as_object().is_some_and(|object| object.len() > 16) {
            return Err(StoreError::Invalid(
                "metadata must contain at most 16 pairs".to_owned(),
            ));
        }
        let scope = update.scope.as_deref().unwrap_or(&current.scope);
        let row = sqlx::query_as::<_, EnvironmentRow>(
            "UPDATE environments \
             SET name = $3, description = $4, config = $5, metadata = $6, scope = $7, \
                 updated_at = now() \
             WHERE workspace_id = $1 AND id = $2 \
             RETURNING id, workspace_id, name, description, config, metadata, scope, \
                       archived_at, created_at, updated_at",
        )
        .bind(workspace_id)
        .bind(id)
        .bind(name)
        .bind(description)
        .bind(&config)
        .bind(&metadata)
        .bind(scope)
        .fetch_one(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "environment.update",
            Some("environment"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Archives an environment.
    pub async fn archive_environment(
        &self,
        workspace_id: &str,
        id: &str,
        actor: &str,
    ) -> Result<EnvironmentRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let locked: Option<String> = sqlx::query_scalar(
            "SELECT id FROM environments WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        if locked.is_none() {
            return Err(StoreError::NotFound);
        }
        crate::worker_launch::archive_environment_worker_state_tx(
            self,
            &mut tx,
            workspace_id,
            id,
            actor,
            OffsetDateTime::now_utc(),
        )
        .await?;
        let row = sqlx::query_as::<_, EnvironmentRow>(
            "UPDATE environments \
             SET archived_at = COALESCE(archived_at, now()), updated_at = now() \
             WHERE workspace_id = $1 AND id = $2 \
             RETURNING id, workspace_id, name, description, config, metadata, scope, \
                       archived_at, created_at, updated_at",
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
            "environment.archive",
            Some("environment"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Deletes an environment permanently and returns its identifier.
    pub async fn delete_environment(
        &self,
        workspace_id: &str,
        id: &str,
        actor: &str,
    ) -> Result<String, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let locked: Option<String> = sqlx::query_scalar(
            "SELECT id FROM environments WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        if locked.is_none() {
            return Err(StoreError::NotFound);
        }
        let has_sessions: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sessions WHERE workspace_id = $1 AND environment_id = $2)",
        )
        .bind(workspace_id)
        .bind(id)
        .fetch_one(&mut *tx)
        .await?;
        if has_sessions {
            return Err(StoreError::Conflict(
                "environment is referenced by existing sessions".to_owned(),
            ));
        }
        let deleted: Option<String> = sqlx::query_scalar(
            "DELETE FROM environments WHERE workspace_id = $1 AND id = $2 RETURNING id",
        )
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|error| {
            map_foreign_key_conflict(error, "environment is referenced by existing sessions")
        })?;
        if deleted.is_none() {
            return Err(StoreError::NotFound);
        }
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "environment.delete",
            Some("environment"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(id.to_owned())
    }
}
