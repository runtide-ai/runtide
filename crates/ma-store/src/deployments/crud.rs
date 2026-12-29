// SPDX-License-Identifier: Apache-2.0

//! Deployment creation, fetch, and update transaction operations, including
//! encrypted GitHub resource token sealing.

use serde_json::json;
use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;

use super::queries;
use super::{
    DEPLOYMENT_COLUMNS, DeploymentResourceSecretInput, DeploymentRow, DeploymentUpdate,
    NewDeployment,
};
use crate::attribution::{ResourceAttribution, resolve_privacy_attribution};
use crate::dek::{ActiveDek, dek_version_unusable};
use crate::kms::{Kms, field_aad, seal};
use crate::{Store, StoreError, map_unique_conflict, merge_metadata};

struct SealedSecret {
    resource_index: i32,
    nonce: Vec<u8>,
    ciphertext: Vec<u8>,
    dek_version: i32,
}

/// Writes sealed secret rows for one deployment inside the caller's transaction.
async fn insert_sealed_secrets_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    deployment_id: &str,
    sealed: &[SealedSecret],
    now: OffsetDateTime,
) -> Result<(), StoreError> {
    for secret in sealed {
        sqlx::query(
            "INSERT INTO deployment_resource_secrets \
             (workspace_id, deployment_id, resource_index, token_nonce, \
              token_ciphertext, token_encryption_version, token_dek_version, created_at) \
             VALUES ($1, $2, $3, $4, $5, 1, $6, $7)",
        )
        .bind(workspace_id)
        .bind(deployment_id)
        .bind(secret.resource_index)
        .bind(&secret.nonce)
        .bind(&secret.ciphertext)
        .bind(secret.dek_version)
        .bind(now)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

impl Store {
    fn seal_deployment_secrets(
        workspace_id: &str,
        deployment_id: &str,
        secrets: &[DeploymentResourceSecretInput],
        dek: Option<&ActiveDek>,
    ) -> Result<Vec<SealedSecret>, StoreError> {
        if secrets.is_empty() {
            return Ok(Vec::new());
        }
        let active =
            dek.ok_or_else(|| StoreError::Crypto("workspace data key unavailable".to_owned()))?;
        let mut sealed = Vec::with_capacity(secrets.len());
        for secret in secrets {
            let aad = field_aad(
                workspace_id,
                deployment_id,
                &format!("deployment_github_token:{}", secret.resource_index),
            );
            let (nonce, ciphertext) = seal(&active.key, &aad, secret.token.as_bytes())?;
            sealed.push(SealedSecret {
                resource_index: secret.resource_index,
                nonce,
                ciphertext,
                dek_version: active.version,
            });
        }
        Ok(sealed)
    }

    /// Creates a deployment and its encrypted resource credentials.
    pub async fn create_deployment(
        &self,
        id: &str,
        workspace_id: &str,
        input: &NewDeployment,
        kms: &dyn Kms,
        actor: impl Into<ResourceAttribution>,
    ) -> Result<DeploymentRow, StoreError> {
        let attribution = actor.into();
        let dek = self.deployment_create_dek(workspace_id, input, kms).await?;
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let row = self
            .create_deployment_tx(&mut tx, id, workspace_id, input, dek.as_ref(), &attribution)
            .await?;
        tx.commit().await?;
        Ok(row)
    }

    pub(super) async fn deployment_create_dek(
        &self,
        workspace_id: &str,
        input: &NewDeployment,
        kms: &dyn Kms,
    ) -> Result<Option<ActiveDek>, StoreError> {
        if input.resource_secrets.is_empty() {
            Ok(None)
        } else {
            self.get_or_create_active_dek(workspace_id, kms)
                .await
                .map(Some)
        }
    }

    pub(super) async fn create_deployment_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        id: &str,
        workspace_id: &str,
        input: &NewDeployment,
        dek: Option<&ActiveDek>,
        attribution: &ResourceAttribution,
    ) -> Result<DeploymentRow, StoreError> {
        if let Some(active) = dek
            && !self
                .fence_dek_version_tx(tx, workspace_id, active.version)
                .await?
        {
            return Err(dek_version_unusable(active.version));
        }
        let sealed = Self::seal_deployment_secrets(workspace_id, id, &input.resource_secrets, dek)?;
        let now = OffsetDateTime::now_utc();
        let schedule_anchor = input.schedule.as_ref().map(|_| now);
        let (schedule_expression, schedule_timezone) = match &input.schedule {
            Some((expression, timezone)) => (Some(expression.as_str()), Some(timezone.as_str())),
            None => (None, None),
        };
        let resolved = resolve_privacy_attribution(&mut *tx, workspace_id, attribution).await?;
        let row = sqlx::query_as::<_, DeploymentRow>(&format!(
            "INSERT INTO deployments \
             (id, workspace_id, name, description, agent_id, agent_version, environment_id, \
              vault_ids, initial_events, resources, metadata, schedule_expression, \
              schedule_timezone, schedule_anchor_at, status, paused_reason, revision, \
              archived_at, created_at, updated_at, owner_subject_type, owner_subject_id, \
              created_by_principal_id) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, \
                     'active', NULL, 1, NULL, $15, $15, $16, $17, $18) \
             RETURNING {DEPLOYMENT_COLUMNS}"
        ))
        .bind(id)
        .bind(workspace_id)
        .bind(&input.name)
        .bind(&input.description)
        .bind(&input.agent_id)
        .bind(input.agent_version)
        .bind(&input.environment_id)
        .bind(&input.vault_ids)
        .bind(&input.initial_events)
        .bind(&input.resources)
        .bind(&input.metadata)
        .bind(schedule_expression)
        .bind(schedule_timezone)
        .bind(schedule_anchor)
        .bind(now)
        .bind(resolved.owner_subject_type)
        .bind(resolved.owner_subject_id)
        .bind(resolved.created_by_principal_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| map_unique_conflict(error, "deployment already exists"))?;
        insert_sealed_secrets_tx(tx, workspace_id, id, &sealed, now).await?;
        self.append_audit(
            tx,
            workspace_id,
            &attribution.audit_actor,
            "deployment.create",
            Some("deployment"),
            Some(id),
            "success",
            None,
        )
        .await?;
        Ok(row)
    }

    /// Fetches one deployment.
    pub async fn get_deployment(
        &self,
        workspace_id: &str,
        id: &str,
    ) -> Result<DeploymentRow, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        queries::fetch_deployment(&mut conn, workspace_id, id, None)
            .await?
            .ok_or(StoreError::NotFound)
    }

    pub(crate) async fn deployment_update_dek(
        &self,
        workspace_id: &str,
        update: &DeploymentUpdate,
        kms: &dyn Kms,
    ) -> Result<Option<ActiveDek>, StoreError> {
        let needs_dek = update
            .resources
            .as_ref()
            .is_some_and(|(_, secrets)| !secrets.is_empty());
        if needs_dek {
            self.get_or_create_active_dek(workspace_id, kms)
                .await
                .map(Some)
        } else {
            Ok(None)
        }
    }

    #[allow(clippy::too_many_lines)]
    pub(crate) async fn update_deployment_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        id: &str,
        update: &DeploymentUpdate,
        dek: Option<&ActiveDek>,
        actor: &str,
    ) -> Result<DeploymentRow, StoreError> {
        let now = OffsetDateTime::now_utc();
        let current = sqlx::query_as::<_, DeploymentRow>(&format!(
            "SELECT {DEPLOYMENT_COLUMNS} FROM deployments \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE"
        ))
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        if current.archived_at.is_some() {
            return Err(StoreError::Conflict(
                "deployment is archived and read-only".to_owned(),
            ));
        }
        if let Some(active) = dek
            && !self
                .fence_dek_version_tx(tx, workspace_id, active.version)
                .await?
        {
            return Err(dek_version_unusable(active.version));
        }
        let name = update.name.as_deref().unwrap_or(&current.name);
        let description = match &update.description {
            None => current.description.clone(),
            Some(None) => None,
            Some(Some(text)) if text.is_empty() => None,
            Some(Some(text)) => Some(text.clone()),
        };
        let (agent_id, agent_version) = match &update.agent {
            Some((agent_id, agent_version)) => (agent_id.as_str(), *agent_version),
            None => (current.agent_id.as_str(), current.agent_version),
        };
        let environment_id = update
            .environment_id
            .as_deref()
            .unwrap_or(&current.environment_id);
        let vault_ids = update
            .vault_ids
            .as_ref()
            .unwrap_or(&current.vault_ids)
            .clone();
        let initial_events = update
            .initial_events
            .as_ref()
            .unwrap_or(&current.initial_events)
            .clone();
        let resources = update
            .resources
            .as_ref()
            .map(|(resources, _)| resources.clone())
            .unwrap_or_else(|| current.resources.clone());
        let metadata = match &update.metadata {
            None => current.metadata.clone(),
            Some(None) => json!({}),
            Some(Some(patch)) => merge_metadata(&current.metadata, patch),
        };
        if metadata.as_object().is_some_and(|object| object.len() > 16) {
            return Err(StoreError::Invalid(
                "metadata must contain at most 16 pairs".to_owned(),
            ));
        }
        let (schedule_expression, schedule_timezone, schedule_last_run_at, schedule_anchor_at) =
            match &update.schedule {
                None => (
                    current.schedule_expression.clone(),
                    current.schedule_timezone.clone(),
                    current.schedule_last_run_at,
                    current.schedule_anchor_at,
                ),
                Some(None) => (None, None, None, None),
                Some(Some((expression, timezone))) => (
                    Some(expression.clone()),
                    Some(timezone.clone()),
                    None,
                    Some(now),
                ),
            };
        let row = sqlx::query_as::<_, DeploymentRow>(&format!(
            "UPDATE deployments SET name = $3, description = $4, agent_id = $5, \
             agent_version = $6, environment_id = $7, vault_ids = $8, initial_events = $9, \
             resources = $10, metadata = $11, schedule_expression = $12, \
             schedule_timezone = $13, schedule_last_run_at = $14, schedule_anchor_at = $15, \
             revision = revision + 1, updated_at = $16 \
             WHERE workspace_id = $1 AND id = $2 \
             RETURNING {DEPLOYMENT_COLUMNS}"
        ))
        .bind(workspace_id)
        .bind(id)
        .bind(name)
        .bind(&description)
        .bind(agent_id)
        .bind(agent_version)
        .bind(environment_id)
        .bind(&vault_ids)
        .bind(&initial_events)
        .bind(&resources)
        .bind(&metadata)
        .bind(&schedule_expression)
        .bind(&schedule_timezone)
        .bind(schedule_last_run_at)
        .bind(schedule_anchor_at)
        .bind(now)
        .fetch_one(&mut **tx)
        .await?;
        if let Some((_, secrets)) = &update.resources {
            sqlx::query(
                "DELETE FROM deployment_resource_secrets \
                 WHERE workspace_id = $1 AND deployment_id = $2",
            )
            .bind(workspace_id)
            .bind(id)
            .execute(&mut **tx)
            .await?;
            let sealed = Self::seal_deployment_secrets(workspace_id, id, secrets, dek)?;
            insert_sealed_secrets_tx(tx, workspace_id, id, &sealed, now).await?;
        }
        self.append_audit(
            tx,
            workspace_id,
            actor,
            "deployment.update",
            Some("deployment"),
            Some(id),
            "success",
            None,
        )
        .await?;
        Ok(row)
    }
}
