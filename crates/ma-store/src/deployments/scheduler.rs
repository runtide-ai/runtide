// SPDX-License-Identifier: Apache-2.0

//! Workspace and scheduled-deployment listing for background scheduler
//! iteration.

use sqlx::QueryBuilder;
use time::OffsetDateTime;

use super::{DEPLOYMENT_COLUMNS, DeploymentRow};
use crate::pagination::push_composite_cursor;
use crate::{Store, StoreError};

impl Store {
    /// Lists one page of active, non-archived scheduled deployments for a
    /// workspace in deterministic `(created_at, id)` order.
    ///
    /// `after` resumes strictly after that composite key, matching the ascending
    /// sort order; pass `None` to start from the head. Callers reset the cursor
    /// to `None` once a page is shorter than `limit`.
    pub async fn list_active_scheduled_deployments(
        &self,
        workspace_id: &str,
        after: Option<(OffsetDateTime, &str)>,
        limit: i64,
    ) -> Result<Vec<DeploymentRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let mut builder = QueryBuilder::new("SELECT ");
        builder.push(DEPLOYMENT_COLUMNS);
        builder.push(" FROM deployments WHERE workspace_id = ");
        builder.push_bind(workspace_id);
        builder.push(
            " AND status = 'active' AND archived_at IS NULL \
               AND schedule_expression IS NOT NULL AND schedule_timezone IS NOT NULL",
        );
        if let Some((created_at, id)) = after {
            push_composite_cursor(&mut builder, created_at, id, true);
        }
        builder.push(" ORDER BY created_at ASC, id ASC LIMIT ");
        builder.push_bind(limit);
        builder
            .build_query_as::<DeploymentRow>()
            .fetch_all(&mut *conn)
            .await
            .map_err(Into::into)
    }

    /// Lists workspace IDs for background scheduler iteration.
    pub async fn list_workspace_ids(&self) -> Result<Vec<String>, StoreError> {
        sqlx::query_scalar("SELECT id FROM workspaces ORDER BY id")
            .fetch_all(&mut *self.acquire_primary_conn().await?)
            .await
            .map_err(Into::into)
    }
}
