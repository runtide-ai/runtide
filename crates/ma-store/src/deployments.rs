// SPDX-License-Identifier: Apache-2.0

//! Deployment definitions, resource secrets, runs, readiness, and scheduler support.

use std::collections::HashMap;
use std::fmt;

use serde_json::{Map, Value, json};
use sqlx::{FromRow, Postgres, QueryBuilder, Transaction};
use time::OffsetDateTime;
use zeroize::Zeroizing;

use crate::dek::ActiveDek;
use crate::kms::{Kms, field_aad, open, seal};
use crate::pagination::push_composite_cursor;
use crate::{Store, StoreError, map_unique_conflict, merge_metadata};

const DEPLOYMENT_COLUMNS: &str = "id, workspace_id, name, description, agent_id, agent_version, \
    environment_id, vault_ids, initial_events, resources, metadata, schedule_expression, \
    schedule_timezone, schedule_last_run_at, schedule_anchor_at, status, paused_reason, revision, \
    archived_at, created_at, updated_at";
const DEPLOYMENT_RUN_COLUMNS: &str = "id, workspace_id, deployment_id, agent_id, agent_version, \
    trigger_type, scheduled_at, session_id, error, revision, created_at, updated_at";

/// Stored deployment.
#[derive(Debug, Clone, FromRow)]
pub struct DeploymentRow {
    /// Deployment identifier.
    pub id: String,
    /// Owning workspace.
    pub workspace_id: String,
    /// Display name.
    pub name: String,
    /// Optional description.
    pub description: Option<String>,
    /// Pinned agent ID.
    pub agent_id: String,
    /// Pinned agent version.
    pub agent_version: i32,
    /// Environment ID.
    pub environment_id: String,
    /// Vault IDs.
    pub vault_ids: Vec<String>,
    /// Configured initial events (wire params).
    pub initial_events: Value,
    /// Public resource configurations (write-only tokens removed).
    pub resources: Value,
    /// Metadata map.
    pub metadata: Value,
    /// Cron expression, if scheduled.
    pub schedule_expression: Option<String>,
    /// IANA timezone, if scheduled.
    pub schedule_timezone: Option<String>,
    /// Most recent scheduled run start time.
    pub schedule_last_run_at: Option<OffsetDateTime>,
    /// Anchor after which the current schedule began.
    pub schedule_anchor_at: Option<OffsetDateTime>,
    /// Stored lifecycle status (`active` or `paused`).
    pub status: String,
    /// Pause reason JSON when paused.
    pub paused_reason: Option<Value>,
    /// Optimistic revision.
    pub revision: i64,
    /// Archive timestamp.
    pub archived_at: Option<OffsetDateTime>,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
    /// Update timestamp.
    pub updated_at: OffsetDateTime,
}

/// Stored deployment run.
#[derive(Debug, Clone, FromRow)]
pub struct DeploymentRunRow {
    /// Run identifier.
    pub id: String,
    /// Owning workspace.
    pub workspace_id: String,
    /// Deployment identifier.
    pub deployment_id: String,
    /// Agent ID snapshot.
    pub agent_id: String,
    /// Agent version snapshot.
    pub agent_version: i32,
    /// Trigger type: `manual` or `schedule`.
    pub trigger_type: String,
    /// Scheduled occurrence instant for scheduled runs.
    pub scheduled_at: Option<OffsetDateTime>,
    /// Created session ID on success.
    pub session_id: Option<String>,
    /// Run error JSON on failure.
    pub error: Option<Value>,
    /// Optimistic revision (1 pending, 2 committed).
    pub revision: i64,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
    /// Update timestamp.
    pub updated_at: OffsetDateTime,
}

/// Failure classification for deployment readiness and session creation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeploymentErrorType {
    /// Environment archived.
    EnvironmentArchived,
    /// Agent missing or archived.
    AgentArchived,
    /// Environment missing.
    EnvironmentNotFound,
    /// Vault missing.
    VaultNotFound,
    /// Vault archived.
    VaultArchived,
    /// File missing.
    FileNotFound,
    /// Memory store missing or archived.
    MemoryStoreArchived,
    /// Skill missing.
    SkillNotFound,
    /// Resource or credential missing.
    SessionResourceNotFound,
    /// Workspace archived.
    WorkspaceArchived,
    /// Organization disabled.
    OrganizationDisabled,
    /// Session rate limited.
    SessionRateLimited,
    /// Session creation rejected.
    SessionCreationRejected,
    /// Unknown failure.
    Unknown,
    /// Self-hosted resources unsupported.
    SelfHostedResourcesUnsupported,
    /// MCP egress blocked.
    McpEgressBlocked,
}

impl DeploymentErrorType {
    /// Wire error type string.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::EnvironmentArchived => "environment_archived_error",
            Self::AgentArchived => "agent_archived_error",
            Self::EnvironmentNotFound => "environment_not_found_error",
            Self::VaultNotFound => "vault_not_found_error",
            Self::VaultArchived => "vault_archived_error",
            Self::FileNotFound => "file_not_found_error",
            Self::MemoryStoreArchived => "memory_store_archived_error",
            Self::SkillNotFound => "skill_not_found_error",
            Self::SessionResourceNotFound => "session_resource_not_found_error",
            Self::WorkspaceArchived => "workspace_archived_error",
            Self::OrganizationDisabled => "organization_disabled_error",
            Self::SessionRateLimited => "session_rate_limited_error",
            Self::SessionCreationRejected => "session_creation_rejected_error",
            Self::Unknown => "unknown_error",
            Self::SelfHostedResourcesUnsupported => "self_hosted_resources_unsupported_error",
            Self::McpEgressBlocked => "mcp_egress_blocked_error",
        }
    }
}

/// Write-only deployment resource secret input.
#[derive(Clone)]
pub struct DeploymentResourceSecretInput {
    /// Resource index in the deployment resource array.
    pub resource_index: i32,
    /// GitHub authorization token.
    pub token: String,
}

impl fmt::Debug for DeploymentResourceSecretInput {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DeploymentResourceSecretInput")
            .field("resource_index", &self.resource_index)
            .field("token", &"<redacted>")
            .finish()
    }
}

/// Inputs for creating a deployment.
#[derive(Debug, Clone)]
pub struct NewDeployment {
    /// Display name.
    pub name: String,
    /// Optional description.
    pub description: Option<String>,
    /// Resolved agent ID.
    pub agent_id: String,
    /// Resolved agent version.
    pub agent_version: i32,
    /// Environment ID.
    pub environment_id: String,
    /// Vault IDs.
    pub vault_ids: Vec<String>,
    /// Initial events array.
    pub initial_events: Value,
    /// Public resource configurations.
    pub resources: Value,
    /// Metadata map.
    pub metadata: Value,
    /// Optional cron schedule `(expression, timezone)`.
    pub schedule: Option<(String, String)>,
    /// Write-only GitHub tokens keyed by resource index.
    pub resource_secrets: Vec<DeploymentResourceSecretInput>,
}

/// Deployment update patch. Omitted fields preserve stored values; nested
/// `Option` distinguishes explicit clears/null replacements.
#[derive(Debug, Clone, Default)]
pub struct DeploymentUpdate {
    /// New name.
    pub name: Option<String>,
    /// Description replacement (`Some(None)` clears).
    pub description: Option<Option<String>>,
    /// Resolved agent `(id, version)`.
    pub agent: Option<(String, i32)>,
    /// Environment ID.
    pub environment_id: Option<String>,
    /// Full vault ID replacement.
    pub vault_ids: Option<Vec<String>>,
    /// Full initial events replacement.
    pub initial_events: Option<Value>,
    /// Full resources replacement with secrets.
    pub resources: Option<(Value, Vec<DeploymentResourceSecretInput>)>,
    /// Metadata patch (`Some(None)` clears all).
    pub metadata: Option<Option<Map<String, Value>>>,
    /// Full schedule replacement (`Some(None)` clears).
    pub schedule: Option<Option<(String, String)>>,
}

/// Deployment list filters.
#[derive(Debug, Clone, Default)]
pub struct DeploymentListFilters {
    /// Include archived deployments.
    pub include_archived: bool,
    /// Filter by pinned agent ID.
    pub agent_id: Option<String>,
    /// Filter by stored lifecycle status.
    pub status: Option<String>,
    /// Created at or after.
    pub created_gte: Option<OffsetDateTime>,
    /// Created at or before.
    pub created_lte: Option<OffsetDateTime>,
    /// Composite cursor timestamp.
    pub after_created_at: Option<OffsetDateTime>,
    /// Composite cursor deployment ID.
    pub after_id: Option<String>,
}

/// Deployment run list filters.
#[derive(Debug, Clone, Default)]
pub struct DeploymentRunListFilters {
    /// Filter by deployment ID.
    pub deployment_id: Option<String>,
    /// Filter by trigger type.
    pub trigger_type: Option<String>,
    /// Filter by presence of an error.
    pub has_error: Option<bool>,
    /// Created at or after.
    pub created_gte: Option<OffsetDateTime>,
    /// Created strictly after.
    pub created_gt: Option<OffsetDateTime>,
    /// Created at or before.
    pub created_lte: Option<OffsetDateTime>,
    /// Created strictly before.
    pub created_lt: Option<OffsetDateTime>,
    /// Composite cursor timestamp.
    pub after_created_at: Option<OffsetDateTime>,
    /// Composite cursor run ID.
    pub after_id: Option<String>,
}

struct SealedSecret {
    resource_index: i32,
    nonce: Vec<u8>,
    ciphertext: Vec<u8>,
    dek_version: i32,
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
        actor: &str,
    ) -> Result<DeploymentRow, StoreError> {
        let dek = if input.resource_secrets.is_empty() {
            None
        } else {
            Some(self.get_or_create_active_dek(workspace_id, kms).await?)
        };
        let sealed =
            Self::seal_deployment_secrets(workspace_id, id, &input.resource_secrets, dek.as_ref())?;
        let now = OffsetDateTime::now_utc();
        let schedule_anchor = input.schedule.as_ref().map(|_| now);
        let (schedule_expression, schedule_timezone) = match &input.schedule {
            Some((expression, timezone)) => (Some(expression.as_str()), Some(timezone.as_str())),
            None => (None, None),
        };
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let row = sqlx::query_as::<_, DeploymentRow>(&format!(
            "INSERT INTO deployments \
             (id, workspace_id, name, description, agent_id, agent_version, environment_id, \
              vault_ids, initial_events, resources, metadata, schedule_expression, \
              schedule_timezone, schedule_anchor_at, status, paused_reason, revision, \
              archived_at, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, \
                     'active', NULL, 1, NULL, $15, $15) \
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
        .fetch_one(&mut *tx)
        .await
        .map_err(|error| map_unique_conflict(error, "deployment already exists"))?;
        for secret in &sealed {
            sqlx::query(
                "INSERT INTO deployment_resource_secrets \
                 (workspace_id, deployment_id, resource_index, token_nonce, \
                  token_ciphertext, token_encryption_version, token_dek_version, created_at) \
                 VALUES ($1, $2, $3, $4, $5, 1, $6, $7)",
            )
            .bind(workspace_id)
            .bind(id)
            .bind(secret.resource_index)
            .bind(&secret.nonce)
            .bind(&secret.ciphertext)
            .bind(secret.dek_version)
            .bind(now)
            .execute(&mut *tx)
            .await?;
        }
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "deployment.create",
            Some("deployment"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Fetches one deployment.
    pub async fn get_deployment(
        &self,
        workspace_id: &str,
        id: &str,
    ) -> Result<DeploymentRow, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, DeploymentRow>(&format!(
            "SELECT {DEPLOYMENT_COLUMNS} FROM deployments \
             WHERE workspace_id = $1 AND id = $2"
        ))
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(StoreError::NotFound)
    }

    /// Lists deployments newest-first with filters and composite cursor pagination.
    pub async fn list_deployments(
        &self,
        workspace_id: &str,
        filters: &DeploymentListFilters,
        limit: i64,
    ) -> Result<Vec<DeploymentRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let mut builder = QueryBuilder::<Postgres>::new(format!(
            "SELECT {DEPLOYMENT_COLUMNS} FROM deployments WHERE workspace_id = "
        ));
        builder.push_bind(workspace_id);
        if !filters.include_archived {
            builder.push(" AND archived_at IS NULL");
        }
        if let Some(agent_id) = &filters.agent_id {
            builder.push(" AND agent_id = ");
            builder.push_bind(agent_id);
        }
        if let Some(status) = &filters.status {
            builder.push(" AND status = ");
            builder.push_bind(status);
        }
        if let Some(created_gte) = filters.created_gte {
            builder.push(" AND created_at >= ");
            builder.push_bind(created_gte);
        }
        if let Some(created_lte) = filters.created_lte {
            builder.push(" AND created_at <= ");
            builder.push_bind(created_lte);
        }
        if let (Some(created_at), Some(id)) =
            (filters.after_created_at, filters.after_id.as_deref())
        {
            push_composite_cursor(&mut builder, created_at, id, false);
        }
        builder.push(" ORDER BY created_at DESC, id DESC LIMIT ");
        builder.push_bind(limit);
        builder
            .build_query_as::<DeploymentRow>()
            .fetch_all(&mut *conn)
            .await
            .map_err(Into::into)
    }

    /// Applies an update patch to a non-archived deployment.
    #[allow(clippy::too_many_lines)]
    pub async fn update_deployment(
        &self,
        workspace_id: &str,
        id: &str,
        update: &DeploymentUpdate,
        kms: &dyn Kms,
        actor: &str,
    ) -> Result<DeploymentRow, StoreError> {
        let needs_dek = update
            .resources
            .as_ref()
            .is_some_and(|(_, secrets)| !secrets.is_empty());
        let dek = if needs_dek {
            Some(self.get_or_create_active_dek(workspace_id, kms).await?)
        } else {
            None
        };
        let now = OffsetDateTime::now_utc();
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let current = sqlx::query_as::<_, DeploymentRow>(&format!(
            "SELECT {DEPLOYMENT_COLUMNS} FROM deployments \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE"
        ))
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        if current.archived_at.is_some() {
            return Err(StoreError::Conflict(
                "deployment is archived and read-only".to_owned(),
            ));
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
        .fetch_one(&mut *tx)
        .await?;
        if let Some((_, secrets)) = &update.resources {
            sqlx::query(
                "DELETE FROM deployment_resource_secrets \
                 WHERE workspace_id = $1 AND deployment_id = $2",
            )
            .bind(workspace_id)
            .bind(id)
            .execute(&mut *tx)
            .await?;
            let sealed = Self::seal_deployment_secrets(workspace_id, id, secrets, dek.as_ref())?;
            for secret in &sealed {
                sqlx::query(
                    "INSERT INTO deployment_resource_secrets \
                     (workspace_id, deployment_id, resource_index, token_nonce, \
                      token_ciphertext, token_encryption_version, token_dek_version, created_at) \
                     VALUES ($1, $2, $3, $4, $5, 1, $6, $7)",
                )
                .bind(workspace_id)
                .bind(id)
                .bind(secret.resource_index)
                .bind(&secret.nonce)
                .bind(&secret.ciphertext)
                .bind(secret.dek_version)
                .bind(now)
                .execute(&mut *tx)
                .await?;
            }
        }
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "deployment.update",
            Some("deployment"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Archives a deployment; already archived deployments conflict.
    pub async fn archive_deployment(
        &self,
        workspace_id: &str,
        id: &str,
        actor: &str,
    ) -> Result<DeploymentRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let current = sqlx::query_as::<_, DeploymentRow>(&format!(
            "SELECT {DEPLOYMENT_COLUMNS} FROM deployments \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE"
        ))
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        if current.archived_at.is_some() {
            return Err(StoreError::Conflict(format!(
                "Deployment {id} is already archived"
            )));
        }
        let row = sqlx::query_as::<_, DeploymentRow>(&format!(
            "UPDATE deployments SET archived_at = now(), status = 'active', paused_reason = NULL, \
             revision = revision + 1, updated_at = now() \
             WHERE workspace_id = $1 AND id = $2 RETURNING {DEPLOYMENT_COLUMNS}"
        ))
        .bind(workspace_id)
        .bind(id)
        .fetch_one(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "deployment.archive",
            Some("deployment"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Pauses an active deployment with a manual pause reason.
    pub async fn pause_deployment(
        &self,
        workspace_id: &str,
        id: &str,
        actor: &str,
    ) -> Result<DeploymentRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let current = sqlx::query_as::<_, DeploymentRow>(&format!(
            "SELECT {DEPLOYMENT_COLUMNS} FROM deployments \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE"
        ))
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        if current.archived_at.is_some() {
            return Err(StoreError::Conflict(format!("Deployment {id} is archived")));
        }
        if current.status == "paused" {
            return Err(StoreError::Conflict(format!(
                "Deployment {id} is already paused"
            )));
        }
        let row = sqlx::query_as::<_, DeploymentRow>(&format!(
            "UPDATE deployments SET status = 'paused', paused_reason = '{{\"type\":\"manual\"}}'::jsonb, \
             revision = revision + 1, updated_at = now() \
             WHERE workspace_id = $1 AND id = $2 RETURNING {DEPLOYMENT_COLUMNS}"
        ))
        .bind(workspace_id)
        .bind(id)
        .fetch_one(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "deployment.pause",
            Some("deployment"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Unpauses a paused deployment after confirming readiness.
    pub async fn unpause_deployment(
        &self,
        workspace_id: &str,
        id: &str,
        actor: &str,
    ) -> Result<DeploymentRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let current = sqlx::query_as::<_, DeploymentRow>(&format!(
            "SELECT {DEPLOYMENT_COLUMNS} FROM deployments \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE"
        ))
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        if current.archived_at.is_some() {
            return Err(StoreError::Conflict(format!("Deployment {id} is archived")));
        }
        if current.status == "active" {
            return Err(StoreError::Conflict(format!(
                "Deployment {id} is already active"
            )));
        }
        if let Some(error) = Self::readiness_error_tx(&mut tx, workspace_id, &current).await? {
            return Err(StoreError::Conflict(format!(
                "Deployment {id} is not ready: {}",
                error.as_str()
            )));
        }
        let row = sqlx::query_as::<_, DeploymentRow>(&format!(
            "UPDATE deployments SET status = 'active', paused_reason = NULL, \
             schedule_anchor_at = CASE WHEN schedule_expression IS NOT NULL THEN now() \
                                       ELSE schedule_anchor_at END, \
             revision = revision + 1, updated_at = now() \
             WHERE workspace_id = $1 AND id = $2 RETURNING {DEPLOYMENT_COLUMNS}"
        ))
        .bind(workspace_id)
        .bind(id)
        .fetch_one(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "deployment.unpause",
            Some("deployment"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Checks whether a deployment can create sessions right now.
    pub async fn deployment_readiness_error(
        &self,
        workspace_id: &str,
        deployment: &DeploymentRow,
    ) -> Result<Option<DeploymentErrorType>, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let error = Self::readiness_error_tx(&mut tx, workspace_id, deployment).await?;
        tx.rollback().await?;
        Ok(error)
    }

    async fn readiness_error_tx(
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        deployment: &DeploymentRow,
    ) -> Result<Option<DeploymentErrorType>, StoreError> {
        let agent: Option<Option<OffsetDateTime>> = sqlx::query_scalar(
            "SELECT a.archived_at FROM agents a \
             JOIN agent_versions v ON v.agent_id = a.id AND v.version = $3 \
             WHERE a.workspace_id = $1 AND a.id = $2",
        )
        .bind(workspace_id)
        .bind(&deployment.agent_id)
        .bind(deployment.agent_version)
        .fetch_optional(&mut **tx)
        .await?;
        if !matches!(agent, Some(None)) {
            return Ok(Some(DeploymentErrorType::AgentArchived));
        }
        let skill_config: Option<Value> = sqlx::query_scalar(
            "SELECT config FROM agent_versions \
             WHERE workspace_id = $1 AND agent_id = $2 AND version = $3",
        )
        .bind(workspace_id)
        .bind(&deployment.agent_id)
        .bind(deployment.agent_version)
        .fetch_optional(&mut **tx)
        .await?;
        if let Some(skills) = skill_config
            .as_ref()
            .and_then(|config| config.get("skills"))
            .and_then(Value::as_array)
        {
            for skill in skills {
                if skill.get("type").and_then(Value::as_str) != Some("custom") {
                    continue;
                }
                let Some(skill_id) = skill.get("skill_id").and_then(Value::as_str) else {
                    return Ok(Some(DeploymentErrorType::SkillNotFound));
                };
                let version = skill.get("version").and_then(Value::as_str);
                let exists: Option<i32> = sqlx::query_scalar(
                    "SELECT 1 FROM skill_versions v \
                     JOIN skills s ON s.id = v.skill_id AND s.workspace_id = v.workspace_id \
                     WHERE v.workspace_id = $1 AND v.skill_id = $2 \
                       AND ($3::text IS NULL OR v.version = $3) LIMIT 1",
                )
                .bind(workspace_id)
                .bind(skill_id)
                .bind(version)
                .fetch_optional(&mut **tx)
                .await?;
                if exists.is_none() {
                    return Ok(Some(DeploymentErrorType::SkillNotFound));
                }
            }
        }
        let environment: Option<Option<OffsetDateTime>> = sqlx::query_scalar(
            "SELECT archived_at FROM environments WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(&deployment.environment_id)
        .fetch_optional(&mut **tx)
        .await?;
        match environment {
            None => return Ok(Some(DeploymentErrorType::EnvironmentNotFound)),
            Some(Some(_)) => return Ok(Some(DeploymentErrorType::EnvironmentArchived)),
            Some(None) => {}
        }
        if let Some(resources) = deployment.resources.as_array() {
            for (index, resource) in resources.iter().enumerate() {
                let kind = resource.get("type").and_then(Value::as_str).unwrap_or("");
                match kind {
                    "file" => {
                        let Some(file_id) = resource.get("file_id").and_then(Value::as_str) else {
                            return Ok(Some(DeploymentErrorType::FileNotFound));
                        };
                        let exists: Option<i32> = sqlx::query_scalar(
                            "SELECT 1 FROM files WHERE workspace_id = $1 AND id = $2",
                        )
                        .bind(workspace_id)
                        .bind(file_id)
                        .fetch_optional(&mut **tx)
                        .await?;
                        if exists.is_none() {
                            return Ok(Some(DeploymentErrorType::FileNotFound));
                        }
                    }
                    "memory_store" => {
                        let Some(store_id) =
                            resource.get("memory_store_id").and_then(Value::as_str)
                        else {
                            return Ok(Some(DeploymentErrorType::MemoryStoreArchived));
                        };
                        let archived: Option<Option<OffsetDateTime>> = sqlx::query_scalar(
                            "SELECT archived_at FROM memory_stores \
                             WHERE workspace_id = $1 AND id = $2",
                        )
                        .bind(workspace_id)
                        .bind(store_id)
                        .fetch_optional(&mut **tx)
                        .await?;
                        if !matches!(archived, Some(None)) {
                            return Ok(Some(DeploymentErrorType::MemoryStoreArchived));
                        }
                    }
                    "github_repository" => {
                        let index = i32::try_from(index).unwrap_or(i32::MAX);
                        let exists: Option<i32> = sqlx::query_scalar(
                            "SELECT 1 FROM deployment_resource_secrets \
                             WHERE workspace_id = $1 AND deployment_id = $2 \
                               AND resource_index = $3",
                        )
                        .bind(workspace_id)
                        .bind(&deployment.id)
                        .bind(index)
                        .fetch_optional(&mut **tx)
                        .await?;
                        if exists.is_none() {
                            return Ok(Some(DeploymentErrorType::SessionResourceNotFound));
                        }
                    }
                    _ => return Ok(Some(DeploymentErrorType::SessionResourceNotFound)),
                }
            }
        }
        for vault_id in &deployment.vault_ids {
            let vault: Option<Option<OffsetDateTime>> = sqlx::query_scalar(
                "SELECT archived_at FROM vaults WHERE workspace_id = $1 AND id = $2",
            )
            .bind(workspace_id)
            .bind(vault_id)
            .fetch_optional(&mut **tx)
            .await?;
            match vault {
                None => return Ok(Some(DeploymentErrorType::VaultNotFound)),
                Some(Some(_)) => return Ok(Some(DeploymentErrorType::VaultArchived)),
                Some(None) => {}
            }
        }
        Ok(None)
    }

    /// Loads and decrypts deployment GitHub resource tokens by resource index.
    pub async fn load_deployment_resource_secrets(
        &self,
        workspace_id: &str,
        deployment_id: &str,
        kms: &dyn Kms,
    ) -> Result<HashMap<i32, String>, StoreError> {
        #[derive(FromRow)]
        struct StoredDeploymentSecret {
            resource_index: i32,
            token_nonce: Vec<u8>,
            token_ciphertext: Vec<u8>,
            token_encryption_version: i16,
            token_dek_version: i32,
        }
        let mut conn = self.scoped_conn(workspace_id).await?;
        let rows: Vec<StoredDeploymentSecret> = sqlx::query_as(
            "SELECT resource_index, token_nonce, token_ciphertext, token_encryption_version, \
                    token_dek_version \
             FROM deployment_resource_secrets \
             WHERE workspace_id = $1 AND deployment_id = $2 ORDER BY resource_index",
        )
        .bind(workspace_id)
        .bind(deployment_id)
        .fetch_all(&mut *conn)
        .await?;
        drop(conn);
        if rows.is_empty() {
            return Ok(HashMap::new());
        }
        let mut secrets = HashMap::with_capacity(rows.len());
        for row in rows {
            if row.token_encryption_version != 1 {
                return Err(StoreError::Crypto(format!(
                    "unsupported encryption version {}",
                    row.token_encryption_version
                )));
            }
            let dek = self
                .get_dek_version(workspace_id, row.token_dek_version, kms)
                .await?;
            let aad = field_aad(
                workspace_id,
                deployment_id,
                &format!("deployment_github_token:{}", row.resource_index),
            );
            let plaintext =
                Zeroizing::new(open(&dek, &aad, &row.token_nonce, &row.token_ciphertext)?);
            let token = String::from_utf8(plaintext.to_vec())
                .map_err(|_| StoreError::Crypto("deployment token is not UTF-8".to_owned()))?;
            secrets.insert(row.resource_index, token);
        }
        Ok(secrets)
    }

    /// Atomically admits a manual deployment run against the expected revision.
    pub async fn begin_manual_deployment_run(
        &self,
        workspace_id: &str,
        deployment_id: &str,
        run_id: &str,
        expected_revision: i64,
    ) -> Result<DeploymentRunRow, StoreError> {
        let now = OffsetDateTime::now_utc();
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let inserted = sqlx::query_as::<_, DeploymentRunRow>(&format!(
            "INSERT INTO deployment_runs \
             (id, workspace_id, deployment_id, agent_id, agent_version, trigger_type, \
              scheduled_at, session_id, error, revision, created_at, updated_at) \
             SELECT $1, d.workspace_id, d.id, d.agent_id, d.agent_version, 'manual', \
                    NULL, NULL, NULL, 1, $2, $2 \
             FROM deployments d \
             WHERE d.workspace_id = $3 AND d.id = $4 AND d.revision = $5 \
               AND d.status = 'active' AND d.archived_at IS NULL \
             ON CONFLICT (id) DO NOTHING \
             RETURNING {DEPLOYMENT_RUN_COLUMNS}"
        ))
        .bind(run_id)
        .bind(now)
        .bind(workspace_id)
        .bind(deployment_id)
        .bind(expected_revision)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(row) = inserted {
            tx.commit().await?;
            return Ok(row);
        }
        let guard: Option<(i64, String, Option<OffsetDateTime>)> = sqlx::query_as(
            "SELECT revision, status, archived_at FROM deployments \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(deployment_id)
        .fetch_optional(&mut *tx)
        .await?;
        match guard {
            None => Err(StoreError::NotFound),
            Some((revision, _, _)) if revision != expected_revision => Err(StoreError::Conflict(
                format!("Deployment changed concurrently at revision {revision}"),
            )),
            Some(_) => Err(StoreError::Conflict(format!(
                "Deployment {deployment_id} is not active"
            ))),
        }
    }

    /// Atomically claims a scheduled occurrence; returns `None` when deduped or stale.
    #[allow(clippy::too_many_arguments)]
    pub async fn claim_scheduled_deployment_run(
        &self,
        workspace_id: &str,
        deployment_id: &str,
        run_id: &str,
        expected_revision: i64,
        scheduled_at: OffsetDateTime,
        now: OffsetDateTime,
    ) -> Result<Option<DeploymentRunRow>, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let inserted = sqlx::query_as::<_, DeploymentRunRow>(&format!(
            "INSERT INTO deployment_runs \
             (id, workspace_id, deployment_id, agent_id, agent_version, trigger_type, \
              scheduled_at, session_id, error, revision, created_at, updated_at) \
             SELECT $1, d.workspace_id, d.id, d.agent_id, d.agent_version, 'schedule', \
                    $2, NULL, NULL, 1, $3, $3 \
             FROM deployments d \
             WHERE d.workspace_id = $4 AND d.id = $5 AND d.revision = $6 \
               AND d.status = 'active' AND d.archived_at IS NULL \
               AND d.schedule_expression IS NOT NULL \
             ON CONFLICT DO NOTHING \
             RETURNING {DEPLOYMENT_RUN_COLUMNS}"
        ))
        .bind(run_id)
        .bind(scheduled_at)
        .bind(now)
        .bind(workspace_id)
        .bind(deployment_id)
        .bind(expected_revision)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = inserted else {
            return Ok(None);
        };
        sqlx::query(
            "UPDATE deployments SET schedule_last_run_at = $3 \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(deployment_id)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(Some(row))
    }

    /// Finalizes a pending run with exactly one of `session_id` or `error`.
    #[allow(clippy::too_many_arguments)]
    pub async fn finalize_deployment_run(
        &self,
        workspace_id: &str,
        run_id: &str,
        expected_revision: i64,
        session_id: Option<String>,
        error: Option<Value>,
        actor: &str,
    ) -> Result<DeploymentRunRow, StoreError> {
        if session_id.is_some() == error.is_some() {
            return Err(StoreError::Invalid(
                "deployment run requires exactly one of session_id or error".to_owned(),
            ));
        }
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let updated = sqlx::query_as::<_, DeploymentRunRow>(&format!(
            "UPDATE deployment_runs SET session_id = $4, error = $5, \
             revision = revision + 1, updated_at = now() \
             WHERE workspace_id = $1 AND id = $2 AND revision = $3 \
               AND session_id IS NULL AND error IS NULL \
             RETURNING {DEPLOYMENT_RUN_COLUMNS}"
        ))
        .bind(workspace_id)
        .bind(run_id)
        .bind(expected_revision)
        .bind(&session_id)
        .bind(&error)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = updated else {
            let exists: Option<String> = sqlx::query_scalar(
                "SELECT id FROM deployment_runs WHERE workspace_id = $1 AND id = $2",
            )
            .bind(workspace_id)
            .bind(run_id)
            .fetch_optional(&mut *tx)
            .await?;
            return if exists.is_some() {
                Err(StoreError::Conflict(
                    "deployment run changed concurrently".to_owned(),
                ))
            } else {
                Err(StoreError::NotFound)
            };
        };
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "deployment.run",
            Some("deployment"),
            Some(&row.deployment_id),
            if row.session_id.is_some() {
                "success"
            } else {
                "failure"
            },
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Fetches one deployment run.
    pub async fn get_deployment_run(
        &self,
        workspace_id: &str,
        run_id: &str,
    ) -> Result<DeploymentRunRow, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, DeploymentRunRow>(&format!(
            "SELECT {DEPLOYMENT_RUN_COLUMNS} FROM deployment_runs \
             WHERE workspace_id = $1 AND id = $2"
        ))
        .bind(workspace_id)
        .bind(run_id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(StoreError::NotFound)
    }

    /// Lists deployment runs newest-first with filters and composite cursor pagination.
    pub async fn list_deployment_runs(
        &self,
        workspace_id: &str,
        filters: &DeploymentRunListFilters,
        limit: i64,
    ) -> Result<Vec<DeploymentRunRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let mut builder = QueryBuilder::<Postgres>::new(format!(
            "SELECT {DEPLOYMENT_RUN_COLUMNS} FROM deployment_runs WHERE workspace_id = "
        ));
        builder.push_bind(workspace_id);
        if let Some(deployment_id) = &filters.deployment_id {
            builder.push(" AND deployment_id = ");
            builder.push_bind(deployment_id);
        }
        if let Some(trigger_type) = &filters.trigger_type {
            builder.push(" AND trigger_type = ");
            builder.push_bind(trigger_type);
        }
        match filters.has_error {
            Some(true) => {
                builder.push(" AND error IS NOT NULL");
            }
            Some(false) => {
                builder.push(" AND session_id IS NOT NULL");
            }
            None => {}
        }
        if let Some(value) = filters.created_gte {
            builder.push(" AND created_at >= ");
            builder.push_bind(value);
        }
        if let Some(value) = filters.created_gt {
            builder.push(" AND created_at > ");
            builder.push_bind(value);
        }
        if let Some(value) = filters.created_lte {
            builder.push(" AND created_at <= ");
            builder.push_bind(value);
        }
        if let Some(value) = filters.created_lt {
            builder.push(" AND created_at < ");
            builder.push_bind(value);
        }
        if let (Some(created_at), Some(id)) =
            (filters.after_created_at, filters.after_id.as_deref())
        {
            push_composite_cursor(&mut builder, created_at, id, false);
        }
        builder.push(" ORDER BY created_at DESC, id DESC LIMIT ");
        builder.push_bind(limit);
        builder
            .build_query_as::<DeploymentRunRow>()
            .fetch_all(&mut *conn)
            .await
            .map_err(Into::into)
    }

    /// Auto-pauses an active deployment after a fatal scheduled run failure.
    pub async fn auto_pause_deployment(
        &self,
        workspace_id: &str,
        deployment_id: &str,
        expected_revision: i64,
        error_type: &str,
        actor: &str,
    ) -> Result<bool, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let paused_reason = json!({
            "type": "error",
            "error": { "type": error_type },
        });
        let updated: Option<String> = sqlx::query_scalar(
            "UPDATE deployments SET status = 'paused', paused_reason = $4, \
             revision = revision + 1, updated_at = now() \
             WHERE workspace_id = $1 AND id = $2 AND revision = $3 \
               AND archived_at IS NULL AND status = 'active' \
             RETURNING id",
        )
        .bind(workspace_id)
        .bind(deployment_id)
        .bind(expected_revision)
        .bind(&paused_reason)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(_) = updated else {
            return Ok(false);
        };
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "deployment.pause",
            Some("deployment"),
            Some(deployment_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(true)
    }

    /// Resolves abandoned pending runs older than `older_than` to `unknown_error`.
    pub async fn sweep_stale_deployment_runs(
        &self,
        workspace_id: &str,
        older_than: OffsetDateTime,
    ) -> Result<u64, StoreError> {
        let error = json!({
            "type": "unknown_error",
            "message": "deployment run did not complete",
        });
        let mut conn = self.scoped_conn(workspace_id).await?;
        let result = sqlx::query(
            "UPDATE deployment_runs SET error = $3, revision = revision + 1, updated_at = now() \
             WHERE workspace_id = $1 AND session_id IS NULL AND error IS NULL \
               AND created_at < $2",
        )
        .bind(workspace_id)
        .bind(older_than)
        .bind(&error)
        .execute(&mut *conn)
        .await?;
        conn.finish().await?;
        Ok(result.rows_affected())
    }

    /// Lists active, non-archived scheduled deployments for a workspace.
    pub async fn list_active_scheduled_deployments(
        &self,
        workspace_id: &str,
        limit: i64,
    ) -> Result<Vec<DeploymentRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, DeploymentRow>(&format!(
            "SELECT {DEPLOYMENT_COLUMNS} FROM deployments \
             WHERE workspace_id = $1 AND status = 'active' AND archived_at IS NULL \
               AND schedule_expression IS NOT NULL AND schedule_timezone IS NOT NULL \
             ORDER BY created_at ASC, id ASC LIMIT $2"
        ))
        .bind(workspace_id)
        .bind(limit)
        .fetch_all(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Lists workspace IDs for background scheduler iteration.
    pub async fn list_workspace_ids(&self) -> Result<Vec<String>, StoreError> {
        sqlx::query_scalar("SELECT id FROM workspaces ORDER BY id")
            .fetch_all(self.pool())
            .await
            .map_err(Into::into)
    }
}
