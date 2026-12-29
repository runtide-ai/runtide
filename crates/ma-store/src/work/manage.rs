// SPDX-License-Identifier: Apache-2.0

//! Work queries, metadata updates, and queue statistics.

use ma_domain::WorkState;
use time::OffsetDateTime;

use super::WORK_COLUMNS;
use super::types::{EnvironmentWorkRow, WorkQueueStats};
use crate::{Store, StoreError};

fn merge_metadata(
    existing: &serde_json::Value,
    patch: &serde_json::Map<String, serde_json::Value>,
) -> Result<serde_json::Value, StoreError> {
    let mut merged = existing.as_object().cloned().unwrap_or_default();
    for (key, value) in patch {
        if key.is_empty() || key.chars().count() > 64 {
            return Err(StoreError::Invalid(
                "metadata keys must be 1-64 characters".to_owned(),
            ));
        }
        match value {
            serde_json::Value::Null => {
                merged.remove(key);
            }
            serde_json::Value::String(text) => {
                if text.chars().count() > 512 {
                    return Err(StoreError::Invalid(
                        "metadata values must be at most 512 characters".to_owned(),
                    ));
                }
                merged.insert(key.clone(), value.clone());
            }
            _ => {
                return Err(StoreError::Invalid(
                    "metadata values must be strings or null".to_owned(),
                ));
            }
        }
    }
    if merged.len() > 16 {
        return Err(StoreError::Invalid(
            "metadata may contain at most 16 keys".to_owned(),
        ));
    }
    Ok(serde_json::Value::Object(merged))
}

impl Store {
    /// Fetches one work item in an environment.
    pub async fn get_environment_work(
        &self,
        workspace_id: &str,
        environment_id: &str,
        work_id: &str,
    ) -> Result<EnvironmentWorkRow, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, EnvironmentWorkRow>(&format!(
            "SELECT {WORK_COLUMNS} FROM environment_work \
             WHERE workspace_id = $1 AND environment_id = $2 AND id = $3 \
               AND EXISTS ( \
                   SELECT 1 FROM environments e \
                   WHERE e.workspace_id = $1 AND e.id = $2 AND e.archived_at IS NULL \
               )"
        ))
        .bind(workspace_id)
        .bind(environment_id)
        .bind(work_id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(StoreError::NotFound)
    }

    /// Lists work items for an environment ordered by id.
    pub async fn list_environment_work(
        &self,
        workspace_id: &str,
        environment_id: &str,
        after_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<EnvironmentWorkRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let rows = sqlx::query_as::<_, EnvironmentWorkRow>(&format!(
            "SELECT {WORK_COLUMNS} FROM environment_work \
             WHERE workspace_id = $1 AND environment_id = $2 AND ($3::text IS NULL OR id > $3) \
               AND EXISTS ( \
                   SELECT 1 FROM environments e \
                   WHERE e.workspace_id = $1 AND e.id = $2 AND e.archived_at IS NULL \
               ) \
             ORDER BY id ASC LIMIT $4"
        ))
        .bind(workspace_id)
        .bind(environment_id)
        .bind(after_id)
        .bind(limit)
        .fetch_all(&mut *conn)
        .await?;
        if rows.is_empty() {
            let environment_active: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM environments \
                 WHERE workspace_id = $1 AND id = $2 AND archived_at IS NULL)",
            )
            .bind(workspace_id)
            .bind(environment_id)
            .fetch_one(&mut *conn)
            .await?;
            if !environment_active {
                return Err(StoreError::NotFound);
            }
        }
        Ok(rows)
    }

    /// Updates work metadata via merge patch.
    pub async fn update_environment_work(
        &self,
        workspace_id: &str,
        environment_id: &str,
        work_id: &str,
        patch: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<EnvironmentWorkRow, StoreError> {
        let now = OffsetDateTime::now_utc();
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let row = sqlx::query_as::<_, EnvironmentWorkRow>(&format!(
            "SELECT {WORK_COLUMNS} FROM environment_work \
             WHERE workspace_id = $1 AND environment_id = $2 AND id = $3 \
               AND EXISTS ( \
                   SELECT 1 FROM environments e \
                   WHERE e.workspace_id = $1 AND e.id = $2 AND e.archived_at IS NULL \
               ) \
             FOR UPDATE"
        ))
        .bind(workspace_id)
        .bind(environment_id)
        .bind(work_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        let merged = merge_metadata(&row.metadata, patch)?;
        let updated = sqlx::query_as::<_, EnvironmentWorkRow>(&format!(
            "UPDATE environment_work \
             SET metadata = $4, revision = revision + 1, updated_at = $5 \
             WHERE workspace_id = $1 AND environment_id = $2 AND id = $3 \
             RETURNING {WORK_COLUMNS}"
        ))
        .bind(workspace_id)
        .bind(environment_id)
        .bind(work_id)
        .bind(merged)
        .bind(now)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(updated)
    }

    /// Computes queue statistics for an environment.
    pub async fn environment_work_stats(
        &self,
        workspace_id: &str,
        environment_id: &str,
    ) -> Result<WorkQueueStats, StoreError> {
        let now = OffsetDateTime::now_utc();
        let five_minutes_ago = now - time::Duration::seconds(300);
        let thirty_seconds_ago = now - time::Duration::seconds(30);
        let mut conn = self.scoped_conn(workspace_id).await?;
        let queued = WorkState::Queued.as_str();
        let stats: Option<(i64, i64, Option<OffsetDateTime>, i64, i64)> = sqlx::query_as(&format!(
            "SELECT \
                     (SELECT COUNT(*) FROM environment_work \
                      WHERE workspace_id = $1 AND environment_id = $2 \
                        AND state = '{queued}' AND claimed_at IS NULL), \
                     (SELECT COUNT(*) FROM environment_work \
                      WHERE workspace_id = $1 AND environment_id = $2 \
                        AND state = '{queued}' AND claimed_at IS NOT NULL), \
                     (SELECT MIN(created_at) FROM environment_work \
                      WHERE workspace_id = $1 AND environment_id = $2 AND state = '{queued}'), \
                     (SELECT COUNT(*) FROM environment_work_workers \
                      WHERE workspace_id = $1 AND environment_id = $2 \
                        AND last_polled_at >= $3), \
                     (SELECT COUNT(*) FROM environment_work_workers \
                      WHERE workspace_id = $1 AND environment_id = $2 \
                        AND last_polled_at >= $4) \
                 FROM environments e \
                 WHERE e.workspace_id = $1 AND e.id = $2 AND e.archived_at IS NULL",
        ))
        .bind(workspace_id)
        .bind(environment_id)
        .bind(five_minutes_ago)
        .bind(thirty_seconds_ago)
        .fetch_optional(&mut *conn)
        .await?;
        let (depth, pending, oldest_queued_at, workers_total, workers_active) =
            stats.ok_or(StoreError::NotFound)?;
        Ok(WorkQueueStats {
            depth,
            pending,
            oldest_queued_at,
            workers_total,
            workers_active,
        })
    }
}
