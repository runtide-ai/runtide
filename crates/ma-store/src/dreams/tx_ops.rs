// SPDX-License-Identifier: Apache-2.0

//! Transactional dream lifecycle mutations shared by raw and authorized paths.

use ma_domain::authorization::ResourceType;
use sqlx::{Postgres, Transaction};

use super::{DREAM_COLUMNS, DreamRow};
use crate::Store;
use crate::StoreError;
use crate::resource_access::revoke_resource_grants_tx;

impl Store {
    pub(super) async fn cancel_dream_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        id: &str,
        actor: &str,
    ) -> Result<DreamRow, StoreError> {
        let current = sqlx::query_as::<_, DreamRow>(&format!(
            "SELECT {DREAM_COLUMNS} FROM dreams \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE"
        ))
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        match current.status.as_str() {
            "canceled" => return Ok(current),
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
        .fetch_one(&mut **tx)
        .await?;
        self.append_audit(
            tx,
            workspace_id,
            actor,
            "dream.cancel",
            Some("dream"),
            Some(id),
            "success",
            None,
        )
        .await?;
        Ok(row)
    }

    pub(super) async fn archive_dream_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        id: &str,
        actor: &str,
        revoked_by_principal_id: Option<&str>,
    ) -> Result<DreamRow, StoreError> {
        let current = sqlx::query_as::<_, DreamRow>(&format!(
            "SELECT {DREAM_COLUMNS} FROM dreams \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE"
        ))
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        if current.archived_at.is_some() {
            revoke_resource_grants_tx(
                tx,
                workspace_id,
                ResourceType::Dream,
                id,
                revoked_by_principal_id,
            )
            .await?;
            return Ok(current);
        }
        if matches!(current.status.as_str(), "pending" | "running") {
            return Err(StoreError::Invalid(
                "dream must finish or be canceled before it can be archived".to_owned(),
            ));
        }
        revoke_resource_grants_tx(
            tx,
            workspace_id,
            ResourceType::Dream,
            id,
            revoked_by_principal_id,
        )
        .await?;
        let row = sqlx::query_as::<_, DreamRow>(&format!(
            "UPDATE dreams SET archived_at = now() \
             WHERE workspace_id = $1 AND id = $2 RETURNING {DREAM_COLUMNS}"
        ))
        .bind(workspace_id)
        .bind(id)
        .fetch_one(&mut **tx)
        .await?;
        self.append_audit(
            tx,
            workspace_id,
            actor,
            "dream.archive",
            Some("dream"),
            Some(id),
            "success",
            None,
        )
        .await?;
        Ok(row)
    }
}
