// SPDX-License-Identifier: Apache-2.0

//! Dreams persistence: input validation state, lifecycle transitions, and pagination.

use serde_json::{Value, json};
use sqlx::{FromRow, Postgres, Transaction};
use time::OffsetDateTime;

use crate::attribution::{ResourceAttribution, resolve_privacy_attribution};
use crate::{Store, StoreError};

mod authorized;
mod queries;
mod tx_ops;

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

/// Zero-valued dream usage object.
pub(crate) fn initial_usage() -> Value {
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
        actor: impl Into<ResourceAttribution>,
    ) -> Result<DreamRow, StoreError> {
        let attribution = actor.into();
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let row = self
            .create_dream_tx(&mut tx, id, workspace_id, input, &attribution)
            .await?;
        tx.commit().await?;
        Ok(row)
    }

    pub(super) async fn create_dream_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        id: &str,
        workspace_id: &str,
        input: &NewDream,
        attribution: &ResourceAttribution,
    ) -> Result<DreamRow, StoreError> {
        let resolved = resolve_privacy_attribution(&mut *tx, workspace_id, attribution).await?;
        let row = sqlx::query_as::<_, DreamRow>(&format!(
            "INSERT INTO dreams \
             (id, workspace_id, inputs, outputs, status, error, model, instructions, \
              session_id, usage, created_at, owner_subject_type, owner_subject_id, \
              created_by_principal_id) \
             VALUES ($1, $2, $3, '[]'::jsonb, 'pending', NULL, $4, $5, NULL, $6, now(), \
                     $7, $8, $9) \
             RETURNING {DREAM_COLUMNS}"
        ))
        .bind(id)
        .bind(workspace_id)
        .bind(&input.inputs)
        .bind(&input.model)
        .bind(&input.instructions)
        .bind(initial_usage())
        .bind(resolved.owner_subject_type)
        .bind(resolved.owner_subject_id)
        .bind(resolved.created_by_principal_id)
        .fetch_one(&mut **tx)
        .await?;
        self.append_audit(
            tx,
            workspace_id,
            &attribution.audit_actor,
            "dream.create",
            Some("dream"),
            Some(id),
            "success",
            None,
        )
        .await?;
        Ok(row)
    }

    /// Fetches one dream, including archived dreams.
    pub async fn get_dream(&self, workspace_id: &str, id: &str) -> Result<DreamRow, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        queries::fetch_dream(&mut conn, workspace_id, id, None)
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
        let mut conn = self.scoped_conn(workspace_id).await?;
        queries::list_dreams_scoped(
            &mut conn,
            workspace_id,
            filters,
            limit,
            &ma_domain::authorization::AccessScope::All,
        )
        .await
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
        let row = self
            .cancel_dream_tx(&mut tx, workspace_id, id, actor)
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
        let row = self
            .archive_dream_tx(&mut tx, workspace_id, id, actor, None)
            .await?;
        tx.commit().await?;
        Ok(row)
    }
}
