// SPDX-License-Identifier: Apache-2.0

//! Workspace default and agent-pinned harness bindings (ADR 0036).

use serde_json::Value;
use sqlx::FromRow;

use super::{
    AgentJoinedRow, AgentRecord, AgentUpdate, parse_roster_input, referenced_ids,
    resolve_roster_tx, validate_mcp_references,
};
use crate::attribution::ResourceAttribution;
use crate::{Store, StoreError};

/// Pinned `(harness_id, harness_version)` pair.
#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct HarnessBinding {
    /// Registered harness identifier (for example `"native"`).
    pub harness_id: String,
    /// Protocol version number.
    pub harness_version: i32,
}

/// Agent version metadata paired with its pinned harness and config snapshot.
#[derive(Debug, Clone, FromRow)]
pub struct AgentHarnessBinding {
    /// Agent identifier.
    pub agent_id: String,
    /// Latest immutable agent version number.
    pub agent_version: i32,
    /// Pinned harness identifier.
    pub harness_id: String,
    /// Pinned harness version number.
    pub harness_version: i32,
    /// Latest agent configuration snapshot JSON.
    pub config: Value,
}

fn validate_harness_pair(harness_id: &str, harness_version: i32) -> Result<&str, StoreError> {
    let trimmed = harness_id.trim();
    if trimmed.is_empty() || trimmed.len() > 64 {
        return Err(StoreError::Invalid(
            "harness_id must be 1-64 characters".to_owned(),
        ));
    }
    if harness_version <= 0 {
        return Err(StoreError::Invalid(
            "harness_version must be positive".to_owned(),
        ));
    }
    Ok(trimmed)
}

impl Store {
    /// Creates an agent and its first immutable version, running `validate_harness` against the
    /// workspace's locked default `(harness_id, harness_version)` before committing.
    pub async fn create_agent_with_harness_check<F>(
        &self,
        id: &str,
        workspace_id: &str,
        config: &Value,
        actor: impl Into<ResourceAttribution>,
        validate_harness: F,
    ) -> Result<AgentRecord, StoreError>
    where
        F: FnOnce(&str, i32, &Value) -> Result<(), String>,
    {
        let attribution = actor.into();
        let multiagent = config.get("multiagent").filter(|value| !value.is_null());
        let roster_entries = multiagent.map(parse_roster_input).transpose()?;
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let mut locked_members = std::collections::HashMap::new();
        if let Some(entries) = roster_entries.as_deref() {
            for member_id in referenced_ids(entries) {
                if let Some((latest_version, archived_at)) =
                    sqlx::query_as::<_, (i32, Option<time::OffsetDateTime>)>(
                        "SELECT latest_version, archived_at FROM agents \
                     WHERE workspace_id = $1 AND id = $2 FOR KEY SHARE",
                    )
                    .bind(workspace_id)
                    .bind(&member_id)
                    .fetch_optional(&mut *tx)
                    .await?
                {
                    locked_members.insert(
                        member_id,
                        super::LockedAgent {
                            latest_version,
                            archived_at,
                        },
                    );
                }
            }
        }
        let mut resolved_config = config.clone();
        if let Some(entries) = roster_entries.as_deref() {
            let resolved =
                resolve_roster_tx(&mut tx, workspace_id, id, 1, entries, &locked_members).await?;
            if let Some(object) = resolved_config.as_object_mut() {
                object.insert("multiagent".to_owned(), resolved);
            }
        }
        let config = &resolved_config;
        let name = config
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| StoreError::Invalid("agent config requires name".to_owned()))?;
        validate_mcp_references(config).map_err(StoreError::Invalid)?;
        let default_harness: Option<(String, i32)> = sqlx::query_as(
            "SELECT default_harness_id, default_harness_version \
             FROM workspaces WHERE id = $1 FOR KEY SHARE",
        )
        .bind(workspace_id)
        .fetch_optional(&mut *tx)
        .await?;
        let (harness_id, harness_version) =
            default_harness.unwrap_or_else(|| ("native".to_owned(), 1));
        validate_harness(&harness_id, harness_version, config).map_err(StoreError::Invalid)?;
        let row = sqlx::query_as::<_, AgentJoinedRow>(
            "INSERT INTO agents (id, workspace_id, name, latest_version, created_by_principal_id) \
             VALUES ($1, $2, $3, 1, $5) \
             RETURNING id, workspace_id, name, latest_version, archived_at, created_at, updated_at, \
                       $4::jsonb AS config",
        )
        .bind(id)
        .bind(workspace_id)
        .bind(name)
        .bind(config)
        .bind(attribution.created_by_principal_id())
        .fetch_one(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT INTO agent_versions \
             (agent_id, version, workspace_id, config, harness_id, harness_version) \
             VALUES ($1, 1, $2, $3, $4, $5)",
        )
        .bind(id)
        .bind(workspace_id)
        .bind(config)
        .bind(&harness_id)
        .bind(harness_version)
        .execute(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            &attribution.audit_actor,
            "agent.create",
            Some("agent"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row.into())
    }

    /// Creates an agent and its first immutable version without extra harness capability checks.
    pub async fn create_agent(
        &self,
        id: &str,
        workspace_id: &str,
        config: &Value,
        actor: impl Into<ResourceAttribution>,
    ) -> Result<AgentRecord, StoreError> {
        self.create_agent_with_harness_check(id, workspace_id, config, actor, |_, _, _| Ok(()))
            .await
    }

    /// Appends a new agent version without extra harness capability checks.
    pub async fn update_agent(
        &self,
        workspace_id: &str,
        id: &str,
        expected_version: Option<i64>,
        update: AgentUpdate,
        actor: &str,
    ) -> Result<AgentRecord, StoreError> {
        self.update_agent_with_harness_check(
            workspace_id,
            id,
            expected_version,
            update,
            actor,
            |_, _, _| Ok(()),
        )
        .await
    }

    /// Returns the workspace's default `(harness_id, harness_version)` inherited by new agents.
    pub async fn get_workspace_default_harness(
        &self,
        workspace_id: &str,
    ) -> Result<HarnessBinding, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let row = sqlx::query_as::<_, HarnessBinding>(
            "SELECT default_harness_id AS harness_id, \
                    default_harness_version AS harness_version \
             FROM workspaces WHERE id = $1",
        )
        .bind(workspace_id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(StoreError::NotFound)?;
        conn.finish().await?;
        Ok(row)
    }

    /// Updates the workspace's default `(harness_id, harness_version)` with an audit record.
    pub async fn set_workspace_default_harness(
        &self,
        workspace_id: &str,
        harness_id: &str,
        harness_version: i32,
        actor: &str,
    ) -> Result<HarnessBinding, StoreError> {
        let harness_id = validate_harness_pair(harness_id, harness_version)?;
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let row = sqlx::query_as::<_, HarnessBinding>(
            "UPDATE workspaces \
             SET default_harness_id = $2, default_harness_version = $3 \
             WHERE id = $1 \
             RETURNING default_harness_id AS harness_id, \
                       default_harness_version AS harness_version",
        )
        .bind(workspace_id)
        .bind(harness_id)
        .bind(harness_version)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "workspace.harness.update",
            Some("workspace"),
            Some(workspace_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Returns the latest version's pinned harness binding and snapshot for one agent.
    pub async fn get_agent_harness(
        &self,
        workspace_id: &str,
        agent_id: &str,
    ) -> Result<AgentHarnessBinding, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let row = sqlx::query_as::<_, AgentHarnessBinding>(
            "SELECT a.id AS agent_id, a.latest_version AS agent_version, \
                    v.harness_id, v.harness_version, v.config \
             FROM agents a \
             JOIN agent_versions v \
               ON v.workspace_id = a.workspace_id \
              AND v.agent_id = a.id \
              AND v.version = a.latest_version \
             WHERE a.workspace_id = $1 AND a.id = $2",
        )
        .bind(workspace_id)
        .bind(agent_id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(StoreError::NotFound)?;
        conn.finish().await?;
        Ok(row)
    }

    /// Appends a new immutable agent version pinning `(harness_id, harness_version)`.
    ///
    /// Runs `validate_config` against the locked `latest_version` config inside the same
    /// `FOR UPDATE` transaction so concurrent `POST /v1/agents/{id}` updates cannot bypass
    /// capability admission (TOCTOU-free). Existing sessions retain their originally pinned
    /// harness; new sessions targeting the agent's latest version adopt the updated binding.
    pub async fn set_agent_harness<F>(
        &self,
        workspace_id: &str,
        agent_id: &str,
        harness_id: &str,
        harness_version: i32,
        actor: &str,
        validate_config: F,
    ) -> Result<AgentHarnessBinding, StoreError>
    where
        F: FnOnce(&Value) -> Result<(), String>,
    {
        let harness_id = validate_harness_pair(harness_id, harness_version)?;
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let lock: Option<(i32, Option<time::OffsetDateTime>)> = sqlx::query_as(
            "SELECT latest_version, archived_at FROM agents \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(agent_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((latest_version, archived_at)) = lock else {
            return Err(StoreError::NotFound);
        };
        if archived_at.is_some() {
            return Err(StoreError::Conflict("agent is archived".to_owned()));
        }
        let current_config: Value = sqlx::query_scalar(
            "SELECT config FROM agent_versions \
             WHERE workspace_id = $1 AND agent_id = $2 AND version = $3",
        )
        .bind(workspace_id)
        .bind(agent_id)
        .bind(latest_version)
        .fetch_one(&mut *tx)
        .await?;
        validate_config(&current_config).map_err(StoreError::Invalid)?;
        let new_version = latest_version + 1;
        sqlx::query(
            "INSERT INTO agent_versions \
             (agent_id, version, workspace_id, config, harness_id, harness_version) \
             VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(agent_id)
        .bind(new_version)
        .bind(workspace_id)
        .bind(&current_config)
        .bind(harness_id)
        .bind(harness_version)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "UPDATE agents SET latest_version = $3, updated_at = now() \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(agent_id)
        .bind(new_version)
        .execute(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "agent.harness.update",
            Some("agent"),
            Some(agent_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(AgentHarnessBinding {
            agent_id: agent_id.to_owned(),
            agent_version: new_version,
            harness_id: harness_id.to_owned(),
            harness_version,
            config: current_config,
        })
    }
}
