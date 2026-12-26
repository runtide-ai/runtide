// SPDX-License-Identifier: Apache-2.0

//! Session resource attach, token update, and delete mutations with
//! session `use` authorization.

use ma_domain::authorization::{Action, ResourceType};
use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;

use super::{
    RESOURCE_COLUMNS, SessionResourceInput, SessionResourceRow, StoreError,
    ensure_session_work_idle, resource_id_for, resource_targets::ResourceTargetAuth,
};
use crate::Store;
use crate::dek::ActiveDek;
use crate::kms::Kms;
use crate::resource_access::ResourceAccess;

impl Store {
    /// Adds a session resource under the caller's compiled session `use` scope.
    pub async fn authorized_add_session_resource(
        &self,
        access: &ResourceAccess<'_>,
        session_id: &str,
        input: &SessionResourceInput,
        kms: &dyn Kms,
    ) -> Result<SessionResourceRow, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let dek = if input.kind == "github_repository" {
            Some(self.get_or_create_active_dek(workspace_id, kms).await?)
        } else {
            None
        };
        let mut gate = self
            .begin_authorized_point(access, ResourceType::Session, session_id, Action::Use, true)
            .await?;
        match self
            .authorize_session_resource_targets_tx(
                &mut gate.tx,
                access,
                std::slice::from_ref(input),
            )
            .await?
        {
            ResourceTargetAuth::Allow => {}
            ResourceTargetAuth::NotFound => return Err(StoreError::NotFound),
            ResourceTargetAuth::Denied(error) => {
                return Err(gate.commit_denied(error).await);
            }
        }
        let row = self
            .add_session_resource_tx(
                &mut gate.tx,
                workspace_id,
                session_id,
                input,
                dek.as_ref(),
                access.actor,
            )
            .await?;
        gate.commit_allowed(self, access).await?;
        Ok(row)
    }

    #[allow(clippy::too_many_arguments)]
    async fn add_session_resource_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        session_id: &str,
        input: &SessionResourceInput,
        dek: Option<&ActiveDek>,
        actor: &str,
    ) -> Result<SessionResourceRow, StoreError> {
        let resource_id = resource_id_for(input);
        let session: Option<(String, Option<OffsetDateTime>, String)> = sqlx::query_as(
            "SELECT id, archived_at, status FROM sessions \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut **tx)
        .await?;
        let (_, archived_at, status) = session.ok_or(StoreError::NotFound)?;
        if archived_at.is_some() {
            return Err(StoreError::Conflict("session is archived".to_owned()));
        }
        ensure_session_work_idle(
            tx,
            workspace_id,
            session_id,
            &status,
            "session resources cannot change while session is running or work is active",
        )
        .await?;
        let resolved =
            Self::resolve_resource(tx, workspace_id, session_id, &resource_id, input, dek).await?;
        Self::ensure_resource_not_duplicated(tx, session_id, &resolved).await?;
        let row =
            Self::insert_resource(tx, &resource_id, workspace_id, session_id, &resolved).await?;
        sqlx::query(
            "UPDATE sessions SET revision = revision + 1, updated_at = now() \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(session_id)
        .execute(&mut **tx)
        .await?;
        self.append_audit(
            tx,
            workspace_id,
            actor,
            "session_resource.add",
            Some("session_resource"),
            Some(&resource_id),
            "success",
            None,
        )
        .await?;
        Ok(row)
    }

    /// Rotates a resource token under the caller's compiled session `use` scope.
    pub async fn authorized_update_session_resource_token(
        &self,
        access: &ResourceAccess<'_>,
        session_id: &str,
        resource_id: &str,
        authorization_token: &str,
        kms: &dyn Kms,
    ) -> Result<SessionResourceRow, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let active = self.get_or_create_active_dek(workspace_id, kms).await?;
        let mut gate = self
            .begin_authorized_point(access, ResourceType::Session, session_id, Action::Use, true)
            .await?;
        let row = self
            .update_session_resource_token_tx(
                &mut gate.tx,
                workspace_id,
                session_id,
                resource_id,
                authorization_token,
                &active,
                access.actor,
            )
            .await?;
        gate.commit_allowed(self, access).await?;
        Ok(row)
    }

    #[allow(clippy::too_many_arguments)]
    async fn update_session_resource_token_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        session_id: &str,
        resource_id: &str,
        authorization_token: &str,
        active: &ActiveDek,
        actor: &str,
    ) -> Result<SessionResourceRow, StoreError> {
        let session: Option<(String, Option<OffsetDateTime>, String)> = sqlx::query_as(
            "SELECT id, archived_at, status FROM sessions \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut **tx)
        .await?;
        let (_, archived_at, status) = session.ok_or(StoreError::NotFound)?;
        if archived_at.is_some() {
            return Err(StoreError::Conflict("session is archived".to_owned()));
        }
        ensure_session_work_idle(
            tx,
            workspace_id,
            session_id,
            &status,
            "session resources cannot change while session is running or work is active",
        )
        .await?;
        let current = sqlx::query_as::<_, SessionResourceRow>(&format!(
            "SELECT {RESOURCE_COLUMNS} FROM session_resources \
             WHERE workspace_id = $1 AND session_id = $2 AND id = $3 FOR UPDATE"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .bind(resource_id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        if current.kind != "github_repository" {
            return Err(StoreError::Invalid(
                "only github_repository resources support token updates".to_owned(),
            ));
        }
        let stored_id = current.id.clone();
        let aad = crate::kms::field_aad(workspace_id, &stored_id, "github_token");
        let (nonce, ciphertext) =
            crate::kms::seal(&active.key, &aad, authorization_token.as_bytes())?;
        let row = sqlx::query_as::<_, SessionResourceRow>(&format!(
            "UPDATE session_resources SET token_nonce = $3, token_ciphertext = $4, \
             token_dek_version = $6, updated_at = now() \
             WHERE workspace_id = $1 AND session_id = $2 AND id = $5 \
             RETURNING {RESOURCE_COLUMNS}"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .bind(&nonce)
        .bind(&ciphertext)
        .bind(&stored_id)
        .bind(active.version)
        .fetch_one(&mut **tx)
        .await?;
        sqlx::query(
            "UPDATE sessions SET revision = revision + 1, updated_at = now() \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(session_id)
        .execute(&mut **tx)
        .await?;
        self.append_audit(
            tx,
            workspace_id,
            actor,
            "session_resource.update",
            Some("session_resource"),
            Some(resource_id),
            "success",
            None,
        )
        .await?;
        Ok(row)
    }

    /// Deletes a session resource under the caller's compiled session `use` scope.
    pub async fn authorized_delete_session_resource(
        &self,
        access: &ResourceAccess<'_>,
        session_id: &str,
        resource_id: &str,
    ) -> Result<String, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point(access, ResourceType::Session, session_id, Action::Use, true)
            .await?;
        let id = self
            .delete_session_resource_tx(
                &mut gate.tx,
                workspace_id,
                session_id,
                resource_id,
                access.actor,
            )
            .await?;
        gate.commit_allowed(self, access).await?;
        Ok(id)
    }

    async fn delete_session_resource_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        session_id: &str,
        resource_id: &str,
        actor: &str,
    ) -> Result<String, StoreError> {
        let session: Option<(String, Option<OffsetDateTime>, String)> = sqlx::query_as(
            "SELECT id, archived_at, status FROM sessions \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut **tx)
        .await?;
        let (_, archived_at, status) = session.ok_or(StoreError::NotFound)?;
        if archived_at.is_some() {
            return Err(StoreError::Conflict("session is archived".to_owned()));
        }
        ensure_session_work_idle(
            tx,
            workspace_id,
            session_id,
            &status,
            "session resources cannot change while session is running or work is active",
        )
        .await?;
        let deleted: Option<String> = sqlx::query_scalar(
            "DELETE FROM session_resources \
             WHERE workspace_id = $1 AND session_id = $2 \
               AND (id = $3 OR (type = 'memory_store' AND memory_store_id = $3)) \
             RETURNING id",
        )
        .bind(workspace_id)
        .bind(session_id)
        .bind(resource_id)
        .fetch_optional(&mut **tx)
        .await?;
        let id = deleted.ok_or(StoreError::NotFound)?;
        sqlx::query(
            "UPDATE sessions SET revision = revision + 1, updated_at = now() \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(session_id)
        .execute(&mut **tx)
        .await?;
        self.append_audit(
            tx,
            workspace_id,
            actor,
            "session_resource.delete",
            Some("session_resource"),
            Some(&id),
            "success",
            None,
        )
        .await?;
        Ok(id)
    }
}
