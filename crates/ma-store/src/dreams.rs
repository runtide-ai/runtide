// SPDX-License-Identifier: Apache-2.0

//! Dreams persistence: input validation state, lifecycle transitions, and pagination.

use serde_json::{Value, json};
use sqlx::{FromRow, Postgres, QueryBuilder};
use time::OffsetDateTime;

use crate::pagination::push_composite_cursor;
use crate::{Store, StoreError};

const DREAM_COLUMNS: &str = "id, workspace_id, inputs, outputs, status, created_at, ended_at, \
    archived_at, error, model, instructions, session_id, usage";

/// Stored dream row.
#[derive(Debug, Clone, FromRow)]
pub struct DreamRow {
    /// Dream identifier.
    pub id: String,
    /// Owning workspace.
    pub workspace_id: String,
    /// Normalized input array.
    pub inputs: Value,
    /// Output memory store references.
    pub outputs: Value,
    /// Lifecycle status.
    pub status: String,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
    /// Terminal timestamp.
    pub ended_at: Option<OffsetDateTime>,
    /// Archive timestamp.
    pub archived_at: Option<OffsetDateTime>,
    /// Failure detail.
    pub error: Option<Value>,
    /// Model configuration object.
    pub model: Value,
    /// Optional steering instructions.
    pub instructions: Option<String>,
    /// Session running the dream, if started.
    pub session_id: Option<String>,
    /// Cumulative usage object.
    pub usage: Value,
}

/// Inputs for creating a dream.
#[derive(Debug, Clone)]
pub struct NewDream {
    /// Normalized input array.
    pub inputs: Value,
    /// Model configuration object.
    pub model: Value,
    /// Optional instructions.
    pub instructions: Option<String>,
}

/// Dream list filters.
#[derive(Debug, Clone, Default)]
pub struct DreamListFilters {
    /// Whether archived dreams are included.
    pub include_archived: bool,
    /// Lifecycle status filter set.
    pub statuses: Vec<String>,
    /// Strictly-after creation bound.
    pub created_gt: Option<OffsetDateTime>,
    /// Strictly-before creation bound.
    pub created_lt: Option<OffsetDateTime>,
    /// Composite cursor timestamp.
    pub after_created_at: Option<OffsetDateTime>,
    /// Composite cursor dream ID.
    pub after_id: Option<String>,
}

fn initial_usage() -> Value {
    json!({
        "input_tokens": 0,
        "output_tokens": 0,
        "cache_read_input_tokens": 0,
        "cache_creation_input_tokens": 0,
    })
}

impl Store {
    /// Creates a pending dream.
    pub async fn create_dream(
        &self,
        id: &str,
        workspace_id: &str,
        input: &NewDream,
        actor: &str,
    ) -> Result<DreamRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let row = sqlx::query_as::<_, DreamRow>(&format!(
            "INSERT INTO dreams \
             (id, workspace_id, inputs, outputs, status, error, model, instructions, \
              session_id, usage, created_at) \
             VALUES ($1, $2, $3, '[]'::jsonb, 'pending', NULL, $4, $5, NULL, $6, now()) \
             RETURNING {DREAM_COLUMNS}"
        ))
        .bind(id)
        .bind(workspace_id)
        .bind(&input.inputs)
        .bind(&input.model)
        .bind(&input.instructions)
        .bind(initial_usage())
        .fetch_one(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "dream.create",
            Some("dream"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Fetches one dream, including archived dreams.
    pub async fn get_dream(&self, workspace_id: &str, id: &str) -> Result<DreamRow, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, DreamRow>(&format!(
            "SELECT {DREAM_COLUMNS} FROM dreams WHERE workspace_id = $1 AND id = $2"
        ))
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(StoreError::NotFound)
    }

    /// Lists dreams newest first with filters and composite cursor pagination.
    pub async fn list_dreams(
        &self,
        workspace_id: &str,
        filters: &DreamListFilters,
        limit: i64,
    ) -> Result<Vec<DreamRow>, StoreError> {
        let mut builder = QueryBuilder::<Postgres>::new(format!(
            "SELECT {DREAM_COLUMNS} FROM dreams WHERE workspace_id = "
        ));
        builder.push_bind(workspace_id);
        if !filters.include_archived {
            builder.push(" AND archived_at IS NULL");
        }
        if !filters.statuses.is_empty() {
            builder.push(" AND status = ANY(");
            builder.push_bind(filters.statuses.clone());
            builder.push(")");
        }
        if let Some(created_gt) = filters.created_gt {
            builder.push(" AND created_at > ");
            builder.push_bind(created_gt);
        }
        if let Some(created_lt) = filters.created_lt {
            builder.push(" AND created_at < ");
            builder.push_bind(created_lt);
        }
        if let (Some(created_at), Some(id)) =
            (filters.after_created_at, filters.after_id.as_deref())
        {
            push_composite_cursor(&mut builder, created_at, id, false);
        }
        builder.push(" ORDER BY created_at DESC, id DESC LIMIT ");
        builder.push_bind(limit);
        let mut conn = self.scoped_conn(workspace_id).await?;
        builder
            .build_query_as::<DreamRow>()
            .fetch_all(&mut *conn)
            .await
            .map_err(Into::into)
    }

    /// Cancels a pending or running dream.
    ///
    /// Canceling an already-canceled dream returns it unchanged. Canceling a
    /// completed or failed dream is invalid.
    pub async fn cancel_dream(
        &self,
        workspace_id: &str,
        id: &str,
        actor: &str,
    ) -> Result<DreamRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let current = sqlx::query_as::<_, DreamRow>(&format!(
            "SELECT {DREAM_COLUMNS} FROM dreams \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE"
        ))
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        match current.status.as_str() {
            "canceled" => {
                tx.rollback().await?;
                return Ok(current);
            }
            "completed" | "failed" => {
                return Err(StoreError::Invalid(
                    "dream cannot be canceled after it has finished".to_owned(),
                ));
            }
            "pending" | "running" => {}
            other => {
                return Err(StoreError::Invalid(format!(
                    "dream has unknown status {other:?}"
                )));
            }
        }
        let row = sqlx::query_as::<_, DreamRow>(&format!(
            "UPDATE dreams SET status = 'canceled', ended_at = COALESCE(ended_at, now()), \
                    lease_owner = NULL, lease_expires_at = NULL \
             WHERE workspace_id = $1 AND id = $2 RETURNING {DREAM_COLUMNS}"
        ))
        .bind(workspace_id)
        .bind(id)
        .fetch_one(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "dream.cancel",
            Some("dream"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Archives a terminal dream; already-archived dreams are returned unchanged.
    pub async fn archive_dream(
        &self,
        workspace_id: &str,
        id: &str,
        actor: &str,
    ) -> Result<DreamRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let current = sqlx::query_as::<_, DreamRow>(&format!(
            "SELECT {DREAM_COLUMNS} FROM dreams \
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
        if matches!(current.status.as_str(), "pending" | "running") {
            return Err(StoreError::Invalid(
                "dream must finish or be canceled before it can be archived".to_owned(),
            ));
        }
        let row = sqlx::query_as::<_, DreamRow>(&format!(
            "UPDATE dreams SET archived_at = now() \
             WHERE workspace_id = $1 AND id = $2 RETURNING {DREAM_COLUMNS}"
        ))
        .bind(workspace_id)
        .bind(id)
        .fetch_one(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "dream.archive",
            Some("dream"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }
}
