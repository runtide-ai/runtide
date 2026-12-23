// SPDX-License-Identifier: Apache-2.0

//! Workspace-scoped runtime setting overrides persistence and audit.

use serde_json::Value;

use crate::{Store, StoreError};

impl Store {
    /// Loads the workspace's explicit runtime-setting overrides, or `None` when
    /// the workspace follows deployment defaults.
    pub async fn get_workspace_runtime_settings(
        &self,
        workspace_id: &str,
    ) -> Result<Option<Value>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_scalar(
            "SELECT settings FROM workspace_runtime_settings WHERE workspace_id = $1",
        )
        .bind(workspace_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Creates or replaces the workspace's runtime-setting overrides and
    /// records an audit entry in the same transaction.
    pub async fn set_workspace_runtime_settings(
        &self,
        workspace_id: &str,
        settings: &Value,
        actor: &str,
    ) -> Result<(), StoreError> {
        if settings.as_object().is_none() {
            return Err(StoreError::Invalid(
                "runtime settings must be a JSON object".to_owned(),
            ));
        }
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        sqlx::query(
            "INSERT INTO workspace_runtime_settings (workspace_id, settings, updated_at) \
             VALUES ($1, $2, now()) \
             ON CONFLICT (workspace_id) DO UPDATE SET \
                settings = EXCLUDED.settings, updated_at = now()",
        )
        .bind(workspace_id)
        .bind(settings)
        .execute(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "workspace.runtime_settings.update",
            Some("workspace"),
            Some(workspace_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }
}
