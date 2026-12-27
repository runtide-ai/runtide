// SPDX-License-Identifier: Apache-2.0

//! Agent records and immutable version history.

mod harness;
mod roster;

pub use harness::{AgentHarnessBinding, HarnessBinding};
pub(crate) use roster::{
    AgentRowLock, LockedAgent, create_referenced_ids, lock_agent_row_tx, lock_update_agents_tx,
    parse_create_multiagent, parse_update_multiagent_patch, resolve_create_multiagent_tx,
    resolve_update_multiagent_tx,
};

use serde_json::{Map, Value};
use sqlx::FromRow;
use time::OffsetDateTime;

use crate::sessions::validate_agent_mcp_references;
use crate::{Store, StoreError};

fn validate_mcp_references(config: &Value) -> Result<(), String> {
    let tools = config
        .get("tools")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let servers = config
        .get("mcp_servers")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    validate_agent_mcp_references(tools, servers)
}

/// Agent record projected with the selected version's configuration.
#[derive(Debug, Clone)]
pub struct AgentRecord {
    /// Agent identifier.
    pub id: String,
    /// Owning workspace.
    pub workspace_id: String,
    /// Agent display name.
    pub name: String,
    /// Version number of the returned snapshot.
    pub version: i32,
    /// Archive timestamp, if archived.
    pub archived_at: Option<OffsetDateTime>,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
    /// Last update timestamp.
    pub updated_at: OffsetDateTime,
    /// Version configuration JSON.
    pub config: Value,
}

/// Mutable fields accepted by an agent update. Outer `Some` means provided;
/// inner `None` means an explicit `null` clear.
#[derive(Debug, Clone, Default)]
pub struct AgentUpdate {
    /// New display name.
    pub name: Option<String>,
    /// New description.
    pub description: Option<Option<String>>,
    /// New model value.
    pub model: Option<Value>,
    /// New system prompt.
    pub system: Option<Option<String>>,
    /// New tools array.
    pub tools: Option<Option<Vec<Value>>>,
    /// New MCP servers array.
    pub mcp_servers: Option<Option<Vec<Value>>>,
    /// New skills array.
    pub skills: Option<Option<Vec<Value>>>,
    /// New metadata patch or clear.
    pub metadata: Option<Option<Map<String, Value>>>,
    /// New multiagent configuration or clear.
    pub multiagent: Option<Option<Value>>,
}

#[derive(Debug, FromRow)]
struct AgentJoinedRow {
    id: String,
    workspace_id: String,
    name: String,
    latest_version: i32,
    archived_at: Option<OffsetDateTime>,
    created_at: OffsetDateTime,
    updated_at: OffsetDateTime,
    config: Value,
}

impl From<AgentJoinedRow> for AgentRecord {
    fn from(row: AgentJoinedRow) -> Self {
        Self {
            id: row.id,
            workspace_id: row.workspace_id,
            name: row.name,
            version: row.latest_version,
            archived_at: row.archived_at,
            created_at: row.created_at,
            updated_at: row.updated_at,
            config: row.config,
        }
    }
}

#[derive(Debug, FromRow)]
struct AgentVersionRow {
    id: String,
    workspace_id: String,
    version: i32,
    archived_at: Option<OffsetDateTime>,
    created_at: OffsetDateTime,
    config: Value,
}

impl Store {
    /// Fetches an agent with its latest version.
    pub async fn get_agent(&self, workspace_id: &str, id: &str) -> Result<AgentRecord, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let row = sqlx::query_as::<_, AgentJoinedRow>(
            "SELECT a.id, a.workspace_id, a.name, a.latest_version, a.archived_at, \
                    a.created_at, a.updated_at, v.config \
             FROM agents a \
             JOIN agent_versions v ON v.agent_id = a.id AND v.version = a.latest_version \
             WHERE a.workspace_id = $1 AND a.id = $2",
        )
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut *conn)
        .await?;
        row.map(Into::into).ok_or(StoreError::NotFound)
    }

    /// Fetches a specific immutable agent version.
    pub async fn get_agent_version(
        &self,
        workspace_id: &str,
        id: &str,
        version: i32,
    ) -> Result<AgentRecord, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let row = sqlx::query_as::<_, AgentVersionRow>(
            "SELECT a.id, a.workspace_id, v.version, a.archived_at, v.created_at, v.config \
             FROM agents a \
             JOIN agent_versions v ON v.agent_id = a.id \
             WHERE a.workspace_id = $1 AND a.id = $2 AND v.version = $3",
        )
        .bind(workspace_id)
        .bind(id)
        .bind(version)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(StoreError::NotFound)?;
        Ok(AgentRecord {
            name: row
                .config
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            id: row.id,
            workspace_id: row.workspace_id,
            version: row.version,
            archived_at: row.archived_at,
            created_at: row.created_at,
            updated_at: row.created_at,
            config: row.config,
        })
    }

    /// Lists agents ordered by identifier, optionally including archived records.
    pub async fn list_agents(
        &self,
        workspace_id: &str,
        include_archived: bool,
        after_id: Option<&str>,
        created_gte: Option<OffsetDateTime>,
        created_lte: Option<OffsetDateTime>,
        limit: i64,
    ) -> Result<Vec<AgentRecord>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let rows = sqlx::query_as::<_, AgentJoinedRow>(
            "SELECT a.id, a.workspace_id, a.name, a.latest_version, a.archived_at, \
                    a.created_at, a.updated_at, v.config \
             FROM agents a \
             JOIN agent_versions v ON v.agent_id = a.id AND v.version = a.latest_version \
             WHERE a.workspace_id = $1 \
               AND ($2 OR a.archived_at IS NULL) \
               AND ($3::text IS NULL OR a.id > $3) \
               AND ($4::timestamptz IS NULL OR a.created_at >= $4) \
               AND ($5::timestamptz IS NULL OR a.created_at <= $5) \
             ORDER BY a.id ASC LIMIT $6",
        )
        .bind(workspace_id)
        .bind(include_archived)
        .bind(after_id)
        .bind(created_gte)
        .bind(created_lte)
        .bind(limit)
        .fetch_all(&mut *conn)
        .await?;
        Ok(rows.into_iter().map(Into::into).collect())
    }

    /// Appends a new agent version, validating the merged config against the agent's preserved
    /// `(harness_id, harness_version)` inside the `FOR UPDATE` transaction.
    pub async fn update_agent_with_harness_check<F>(
        &self,
        workspace_id: &str,
        id: &str,
        expected_version: Option<i64>,
        update: AgentUpdate,
        actor: &str,
        validate_harness: F,
    ) -> Result<AgentRecord, StoreError>
    where
        F: FnOnce(&str, i32, &Value) -> Result<(), String>,
    {
        let multiagent_patch = match &update.multiagent {
            Some(Some(value)) => Some(parse_update_multiagent_patch(value)?),
            _ => None,
        };
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let (lock, locked_members) =
            lock_update_agents_tx(&mut tx, workspace_id, id, multiagent_patch.as_ref()).await?;
        let lock = lock.ok_or(StoreError::NotFound)?;
        if lock.archived_at.is_some() {
            return Err(StoreError::Conflict("agent is archived".to_owned()));
        }
        if let Some(expected) = expected_version
            && expected != i64::from(lock.latest_version)
        {
            return Err(StoreError::Conflict("agent version mismatch".to_owned()));
        }
        let new_version = lock.latest_version + 1;
        let (current_config, harness_id, harness_version): (Value, String, i32) = sqlx::query_as(
            "SELECT config, harness_id, harness_version FROM agent_versions \
             WHERE workspace_id = $1 AND agent_id = $2 AND version = $3",
        )
        .bind(workspace_id)
        .bind(id)
        .bind(lock.latest_version)
        .fetch_one(&mut *tx)
        .await?;
        let mut config = current_config.as_object().cloned().unwrap_or_default();
        if let Some(name) = &update.name {
            config.insert("name".to_owned(), Value::String(name.clone()));
        }
        if let Some(description) = update.description {
            config.insert(
                "description".to_owned(),
                Value::String(description.unwrap_or_default()),
            );
        }
        if let Some(model) = update.model {
            config.insert("model".to_owned(), model);
        }
        if let Some(system) = update.system {
            config.insert(
                "system".to_owned(),
                Value::String(system.unwrap_or_default()),
            );
        }
        if let Some(tools) = update.tools {
            config.insert("tools".to_owned(), Value::Array(tools.unwrap_or_default()));
        }
        if let Some(servers) = update.mcp_servers {
            config.insert(
                "mcp_servers".to_owned(),
                Value::Array(servers.unwrap_or_default()),
            );
        }
        if let Some(skills) = update.skills {
            config.insert(
                "skills".to_owned(),
                Value::Array(skills.unwrap_or_default()),
            );
        }
        if let Some(metadata) = update.metadata {
            let current = config.get("metadata").cloned().unwrap_or(Value::Null);
            let merged = match metadata {
                None => serde_json::json!({}),
                Some(patch) => crate::merge_metadata(&current, &patch),
            };
            if merged.as_object().is_some_and(|object| object.len() > 16) {
                return Err(StoreError::Invalid(
                    "metadata must contain at most 16 keys".to_owned(),
                ));
            }
            config.insert("metadata".to_owned(), merged);
        }
        if let Some(multiagent) = update.multiagent {
            let resolved = match multiagent {
                None => Value::Null,
                Some(_) => {
                    let patch = multiagent_patch.ok_or_else(|| {
                        StoreError::Invalid("multiagent configuration is invalid".to_owned())
                    })?;
                    let existing = config.get("multiagent");
                    resolve_update_multiagent_tx(
                        &mut tx,
                        workspace_id,
                        id,
                        new_version,
                        existing,
                        patch,
                        &locked_members,
                    )
                    .await?
                }
            };
            config.insert("multiagent".to_owned(), resolved);
        }
        let config_value = Value::Object(config);
        validate_mcp_references(&config_value).map_err(StoreError::Invalid)?;
        validate_harness(&harness_id, harness_version, &config_value)
            .map_err(StoreError::Invalid)?;
        let name = config_value
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| StoreError::Invalid("agent config requires name".to_owned()))?;
        sqlx::query(
            "INSERT INTO agent_versions \
             (agent_id, version, workspace_id, config, harness_id, harness_version) \
             VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(id)
        .bind(new_version)
        .bind(workspace_id)
        .bind(&config_value)
        .bind(&harness_id)
        .bind(harness_version)
        .execute(&mut *tx)
        .await?;
        let row = sqlx::query_as::<_, AgentJoinedRow>(
            "UPDATE agents SET name = $3, latest_version = $4, updated_at = now() \
             WHERE workspace_id = $1 AND id = $2 RETURNING \
             id, workspace_id, name, latest_version, archived_at, created_at, updated_at, $5::jsonb AS config",
        )
        .bind(workspace_id)
        .bind(id)
        .bind(name)
        .bind(new_version)
        .bind(&config_value)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "agent.update",
            Some("agent"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row.into())
    }

    /// Archives an agent; archiving an already archived agent is a no-op.
    pub async fn archive_agent(
        &self,
        workspace_id: &str,
        id: &str,
        actor: &str,
    ) -> Result<AgentRecord, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let locked: Option<Option<OffsetDateTime>> = sqlx::query_scalar(
            "SELECT archived_at FROM agents \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        let _ = locked.ok_or(StoreError::NotFound)?;
        let row = sqlx::query_as::<_, AgentJoinedRow>(
            "WITH updated AS ( \
               UPDATE agents SET archived_at = COALESCE(archived_at, now()), updated_at = now() \
               WHERE workspace_id = $1 AND id = $2 \
               RETURNING id, workspace_id, name, latest_version, archived_at, created_at, updated_at \
             ) \
             SELECT u.*, v.config FROM updated u \
             JOIN agent_versions v ON v.agent_id = u.id AND v.version = u.latest_version",
        )
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "agent.archive",
            Some("agent"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row.into())
    }

    /// Lists immutable versions of an agent in ascending version order.
    pub async fn list_agent_versions(
        &self,
        workspace_id: &str,
        agent_id: &str,
        after_version: Option<i32>,
        limit: i64,
    ) -> Result<Vec<AgentRecord>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let exists: Option<String> =
            sqlx::query_scalar("SELECT id FROM agents WHERE workspace_id = $1 AND id = $2")
                .bind(workspace_id)
                .bind(agent_id)
                .fetch_optional(&mut *conn)
                .await?;
        if exists.is_none() {
            return Err(StoreError::NotFound);
        }
        let rows = sqlx::query_as::<_, AgentVersionRow>(
            "SELECT a.id, a.workspace_id, v.version, a.archived_at, v.created_at, v.config \
             FROM agents a \
             JOIN agent_versions v ON v.agent_id = a.id \
             WHERE a.workspace_id = $1 AND a.id = $2 \
               AND ($3::int IS NULL OR v.version > $3) \
             ORDER BY v.version ASC LIMIT $4",
        )
        .bind(workspace_id)
        .bind(agent_id)
        .bind(after_version)
        .bind(limit)
        .fetch_all(&mut *conn)
        .await?;
        Ok(rows
            .into_iter()
            .map(|row| AgentRecord {
                name: row
                    .config
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned(),
                id: row.id,
                workspace_id: row.workspace_id,
                version: row.version,
                archived_at: row.archived_at,
                created_at: row.created_at,
                updated_at: row.created_at,
                config: row.config,
            })
            .collect())
    }
}
