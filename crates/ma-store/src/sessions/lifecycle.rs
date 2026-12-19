// SPDX-License-Identifier: Apache-2.0

//! Session lifecycle, creation, queries, updates, and status transitions.

use std::collections::HashMap;

use serde_json::{Map, Value, json};
use sqlx::{Postgres, QueryBuilder, Transaction};
use time::OffsetDateTime;

use super::{
    AgentSelection, NewSession, SESSION_COLUMNS, SessionFilters, SessionRow, SessionThreadRow,
    SessionUpdate, StoreError, THREAD_COLUMNS, ensure_session_work_idle, now_rfc3339,
    parse_domain_status, resource_id_for, validate_agent_mcp_references,
};
use crate::kms::Kms;
use crate::{Store, map_session_write_error, merge_metadata};

impl Store {
    async fn resolve_agent(
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        selection: &AgentSelection,
    ) -> Result<(String, i32, Value, String, i32), StoreError> {
        let agent: Option<(String, Option<OffsetDateTime>, i32)> = sqlx::query_as(
            "SELECT name, archived_at, latest_version FROM agents \
             WHERE workspace_id = $1 AND id = $2 FOR SHARE",
        )
        .bind(workspace_id)
        .bind(&selection.id)
        .fetch_optional(&mut **tx)
        .await?;
        let (name, archived_at, latest_version) = agent.ok_or(StoreError::NotFound)?;
        if archived_at.is_some() {
            return Err(StoreError::Invalid(
                "agent is archived and cannot start a session".to_owned(),
            ));
        }
        let version = selection.version.unwrap_or(latest_version);
        let config: Option<(Value, String, i32)> = sqlx::query_as(
            "SELECT config, harness_id, harness_version FROM agent_versions \
             WHERE agent_id = $1 AND version = $2",
        )
        .bind(&selection.id)
        .bind(version)
        .fetch_optional(&mut **tx)
        .await?;
        let (config, harness_id, harness_version) = config.ok_or(StoreError::NotFound)?;
        let mut config = config.as_object().cloned().unwrap_or_default();
        if let Some(overrides) = &selection.overrides
            && let Some(overrides) = overrides.as_object()
        {
            for key in ["model", "system", "tools", "mcp_servers", "skills"] {
                if let Some(value) = overrides.get(key) {
                    if key == "system" && value.is_null() {
                        config.insert("system".to_owned(), json!(""));
                    } else if key == "model"
                        && let Some(id) = value.as_str()
                    {
                        config.insert("model".to_owned(), json!({"id": id}));
                    } else {
                        config.insert(key.to_owned(), value.clone());
                    }
                }
            }
        }
        let snapshot = json!({
            "type": "agent",
            "id": selection.id.clone(),
            "version": version,
            "name": config.get("name").cloned().unwrap_or(Value::String(name)),
            "description": config.get("description").cloned().unwrap_or(Value::Null),
            "model": config.get("model").cloned().unwrap_or(Value::Null),
            "system": config.get("system").cloned().unwrap_or(json!("")),
            "tools": config.get("tools").cloned().unwrap_or(json!([])),
            "mcp_servers": config.get("mcp_servers").cloned().unwrap_or(json!([])),
            "skills": config.get("skills").cloned().unwrap_or(json!([])),
            "multiagent": config.get("multiagent").cloned().unwrap_or(Value::Null),
        });
        Ok((
            selection.id.clone(),
            version,
            snapshot,
            harness_id,
            harness_version,
        ))
    }

    pub(crate) async fn primary_thread_id(
        tx: &mut Transaction<'_, Postgres>,
        session_id: &str,
    ) -> Result<String, StoreError> {
        let id: Option<String> = sqlx::query_scalar(
            "SELECT id FROM session_threads WHERE session_id = $1 \
             AND parent_thread_id IS NULL ORDER BY created_at ASC, id ASC LIMIT 1",
        )
        .bind(session_id)
        .fetch_optional(&mut **tx)
        .await?;
        id.ok_or(StoreError::NotFound)
    }

    /// Creates a session with its primary thread, resources, and initial events.
    #[allow(clippy::too_many_lines, clippy::cognitive_complexity)]
    pub async fn create_session(
        &self,
        input: &NewSession,
        kms: &dyn Kms,
        actor: &str,
    ) -> Result<SessionRow, StoreError> {
        let needs_dek = input
            .resources
            .iter()
            .any(|resource| resource.kind == "github_repository");
        let dek = if needs_dek {
            Some(
                self.get_or_create_active_dek(&input.workspace_id, kms)
                    .await?,
            )
        } else {
            None
        };
        let mut tx = self.begin_scoped_tx(&input.workspace_id).await?;
        // Serialize session creation on the workspace limits row so concurrent
        // requests cannot both pass a max_active_sessions check.
        let configured_limit: Option<Option<i32>> = sqlx::query_scalar(
            "SELECT max_active_sessions FROM workspace_limits \
             WHERE workspace_id = $1 FOR UPDATE",
        )
        .bind(&input.workspace_id)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(Some(limit)) = configured_limit {
            if limit <= 0 {
                return Err(StoreError::RateLimited(
                    "workspace active session limit reached".to_owned(),
                ));
            }
            let active: i64 = sqlx::query_scalar(
                "SELECT count(*)::bigint FROM sessions \
                 WHERE workspace_id = $1 AND archived_at IS NULL AND status <> 'terminated'",
            )
            .bind(&input.workspace_id)
            .fetch_one(&mut *tx)
            .await?;
            if active >= i64::from(limit) {
                return Err(StoreError::RateLimited(
                    "workspace active session limit reached".to_owned(),
                ));
            }
        }
        let (agent_id, agent_version, agent_snapshot, harness_id, harness_version) =
            Self::resolve_agent(&mut tx, &input.workspace_id, &input.agent).await?;
        let environment: Option<Option<OffsetDateTime>> = sqlx::query_scalar(
            "SELECT archived_at FROM environments \
             WHERE workspace_id = $1 AND id = $2 FOR SHARE",
        )
        .bind(&input.workspace_id)
        .bind(&input.environment_id)
        .fetch_optional(&mut *tx)
        .await?;
        match environment {
            None => return Err(StoreError::NotFound),
            Some(Some(_)) => {
                return Err(StoreError::Invalid(
                    "environment is archived and cannot start a session".to_owned(),
                ));
            }
            Some(None) => {}
        }
        for vault_id in &input.vault_ids {
            let vault: Option<Option<OffsetDateTime>> = sqlx::query_scalar(
                "SELECT archived_at FROM vaults \
                 WHERE workspace_id = $1 AND id = $2 FOR SHARE",
            )
            .bind(&input.workspace_id)
            .bind(vault_id)
            .fetch_optional(&mut *tx)
            .await?;
            match vault {
                None => return Err(StoreError::NotFound),
                Some(Some(_)) => {
                    return Err(StoreError::Invalid(format!("vault {vault_id} is archived")));
                }
                Some(None) => {}
            }
        }
        let session_sql = format!(
            "INSERT INTO sessions \
             (id, workspace_id, environment_id, deployment_id, agent_id, agent_version, \
              agent_snapshot, title, metadata, status, vault_ids, revision, harness_id, \
              harness_version) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'idle', $10, 1, $11, $12) \
             RETURNING {SESSION_COLUMNS}"
        );
        let mut session = sqlx::query_as::<_, SessionRow>(&session_sql)
            .bind(&input.id)
            .bind(&input.workspace_id)
            .bind(&input.environment_id)
            .bind(&input.deployment_id)
            .bind(&agent_id)
            .bind(agent_version)
            .bind(&agent_snapshot)
            .bind(&input.title)
            .bind(&input.metadata)
            .bind(&input.vault_ids)
            .bind(&harness_id)
            .bind(harness_version)
            .fetch_one(&mut *tx)
            .await
            .map_err(|error| map_session_write_error(error, "session already exists"))?;
        let thread_sql = format!(
            "INSERT INTO session_threads \
             (id, workspace_id, session_id, parent_thread_id, status, agent_snapshot, \
              harness_id, harness_version) \
             VALUES ($1, $2, $3, NULL, 'idle', $4, $5, $6) \
             RETURNING {THREAD_COLUMNS}"
        );
        sqlx::query_as::<_, SessionThreadRow>(&thread_sql)
            .bind(&input.primary_thread_id)
            .bind(&input.workspace_id)
            .bind(&input.id)
            .bind(&agent_snapshot)
            .bind(&harness_id)
            .bind(harness_version)
            .fetch_one(&mut *tx)
            .await
            .map_err(|error| map_session_write_error(error, "session thread already exists"))?;
        let mut resource_count = 0usize;
        for resource in &input.resources {
            let resource_id = resource_id_for(resource);
            let resolved = Self::resolve_resource(
                &mut tx,
                &input.workspace_id,
                &input.id,
                &resource_id,
                resource,
                dek.as_ref(),
            )
            .await?;
            Self::ensure_resource_not_duplicated(&mut tx, &input.id, &resolved).await?;
            Self::insert_resource(
                &mut tx,
                &resource_id,
                &input.workspace_id,
                &input.id,
                &resolved,
            )
            .await?;
            resource_count += 1;
        }
        let mut outcomes: Vec<Value> = Vec::new();
        let mut next_seq = 0i64;
        let (initial_rows, new_count, new_actionable) = Self::append_event_rows(
            &mut tx,
            &input.workspace_id,
            &input.id,
            &input.primary_thread_id,
            &input.initial_events,
            &HashMap::new(),
            &mut next_seq,
            &mut outcomes,
        )
        .await?;
        if new_count > 0 {
            Self::wake_harness_on_events_tx(
                &mut tx,
                &input.workspace_id,
                &input.id,
                &input.primary_thread_id,
                &initial_rows,
                &session.status,
                session.stop_reason.as_ref(),
            )
            .await?;
        }
        let extra_revision = i64::try_from(resource_count + new_count).unwrap_or(0);
        if extra_revision > 0 || !outcomes.is_empty() {
            session = sqlx::query_as::<_, SessionRow>(&format!(
                "UPDATE sessions SET outcome_evaluations = $3, revision = revision + $4, \
                 updated_at = now() WHERE workspace_id = $1 AND id = $2 \
                 RETURNING {SESSION_COLUMNS}"
            ))
            .bind(&input.workspace_id)
            .bind(&input.id)
            .bind(Value::Array(outcomes))
            .bind(extra_revision)
            .fetch_one(&mut *tx)
            .await?;
            if new_count > 0 {
                Self::notify_session(&mut tx, &input.workspace_id, &input.id).await?;
            }
        }
        if new_actionable {
            Self::ensure_session_work_in_tx(
                &mut tx,
                &input.workspace_id,
                &input.id,
                &input.environment_id,
            )
            .await?;
        }
        self.append_audit(
            &mut tx,
            &input.workspace_id,
            actor,
            "session.create",
            Some("session"),
            Some(&input.id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(session)
    }

    /// Fetches one session.
    pub async fn get_session(
        &self,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<SessionRow, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, SessionRow>(&format!(
            "SELECT {SESSION_COLUMNS} FROM sessions WHERE workspace_id = $1 AND id = $2"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(StoreError::NotFound)
    }

    /// Lists sessions with filters and cursor pagination.
    pub async fn list_sessions(
        &self,
        workspace_id: &str,
        filters: &SessionFilters,
        limit: i64,
    ) -> Result<Vec<SessionRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let descending = filters.order == "desc";
        let mut builder = QueryBuilder::<Postgres>::new(format!(
            "SELECT {SESSION_COLUMNS} FROM sessions WHERE workspace_id = "
        ));
        builder.push_bind(workspace_id);
        if !filters.include_archived {
            builder.push(" AND archived_at IS NULL");
        }
        if let Some(agent_id) = &filters.agent_id {
            builder.push(" AND agent_id = ");
            builder.push_bind(agent_id);
        }
        if let Some(agent_version) = filters.agent_version {
            builder.push(" AND agent_version = ");
            builder.push_bind(agent_version);
        }
        if let Some(deployment_id) = &filters.deployment_id {
            builder.push(" AND deployment_id = ");
            builder.push_bind(deployment_id);
        }
        if !filters.statuses.is_empty() {
            builder.push(" AND status = ANY(");
            builder.push_bind(filters.statuses.clone());
            builder.push(")");
        }
        if let Some(memory_store_id) = &filters.memory_store_id {
            builder.push(
                " AND EXISTS (SELECT 1 FROM session_resources sr \
                 WHERE sr.session_id = sessions.id AND sr.memory_store_id = ",
            );
            builder.push_bind(memory_store_id);
            builder.push(")");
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
        if let Some(after) = &filters.after_id {
            if descending {
                builder.push(" AND id < ");
            } else {
                builder.push(" AND id > ");
            }
            builder.push_bind(after);
        }
        if descending {
            builder.push(" ORDER BY id DESC");
        } else {
            builder.push(" ORDER BY id ASC");
        }
        builder.push(" LIMIT ");
        builder.push_bind(limit);
        builder
            .build_query_as::<SessionRow>()
            .fetch_all(&mut *conn)
            .await
            .map_err(Into::into)
    }

    /// Updates a session's title, metadata patch, or agent tool configuration.
    pub async fn update_session(
        &self,
        workspace_id: &str,
        session_id: &str,
        update: &SessionUpdate,
        actor: &str,
    ) -> Result<SessionRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let current = sqlx::query_as::<_, SessionRow>(&format!(
            "SELECT {SESSION_COLUMNS} FROM sessions \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        if current.archived_at.is_some() {
            return Err(StoreError::Conflict("session is archived".to_owned()));
        }
        let title = match &update.title {
            Some(value) => value.clone(),
            None => current.title.clone(),
        };
        let metadata = match &update.metadata {
            Some(None) => json!({}),
            Some(Some(patch)) => {
                let merged = merge_metadata(&current.metadata, patch);
                if merged.as_object().is_some_and(|object| object.len() > 16) {
                    return Err(StoreError::Invalid(
                        "metadata must contain at most 16 pairs".to_owned(),
                    ));
                }
                merged
            }
            None => current.metadata.clone(),
        };
        let mut agent_snapshot = current.agent_snapshot.clone();
        if update.tools.is_some() || update.mcp_servers.is_some() {
            ensure_session_work_idle(
                &mut tx,
                workspace_id,
                session_id,
                &current.status,
                "session agent configuration cannot change while running",
            )
            .await?;
            if let Some(object) = agent_snapshot.as_object_mut() {
                if let Some(tools) = &update.tools {
                    object.insert("tools".to_owned(), Value::Array(tools.clone()));
                }
                if let Some(servers) = &update.mcp_servers {
                    object.insert("mcp_servers".to_owned(), Value::Array(servers.clone()));
                }
            }
            let tools = agent_snapshot
                .get("tools")
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let servers = agent_snapshot
                .get("mcp_servers")
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            validate_agent_mcp_references(tools, servers).map_err(StoreError::Invalid)?;
            sqlx::query(
                "UPDATE session_threads SET agent_snapshot = $3, updated_at = now() \
                 WHERE workspace_id = $1 AND session_id = $2 AND parent_thread_id IS NULL",
            )
            .bind(workspace_id)
            .bind(session_id)
            .bind(&agent_snapshot)
            .execute(&mut *tx)
            .await?;
        }
        let row = sqlx::query_as::<_, SessionRow>(&format!(
            "UPDATE sessions SET title = $3, metadata = $4, agent_snapshot = $5, \
             revision = revision + 1, updated_at = now() \
             WHERE workspace_id = $1 AND id = $2 RETURNING {SESSION_COLUMNS}"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .bind(&title)
        .bind(&metadata)
        .bind(&agent_snapshot)
        .fetch_one(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "session.update",
            Some("session"),
            Some(session_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    pub(crate) async fn stop_session_work_and_revoke_tokens(
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<(), StoreError> {
        sqlx::query(
            "UPDATE environment_work \
             SET state = 'stopped', stop_requested_at = COALESCE(stop_requested_at, now()), \
                 stopped_at = COALESCE(stopped_at, now()), claim_worker_id = NULL, \
                 claimed_at = NULL, revision = revision + 1, updated_at = now() \
             WHERE workspace_id = $1 AND data_type = 'session' AND data_id = $2 \
               AND state <> 'stopped'",
        )
        .bind(workspace_id)
        .bind(session_id)
        .execute(&mut **tx)
        .await?;
        sqlx::query(
            "UPDATE session_tokens SET revoked_at = COALESCE(revoked_at, now()) \
             WHERE workspace_id = $1 AND session_id = $2 AND revoked_at IS NULL",
        )
        .bind(workspace_id)
        .bind(session_id)
        .execute(&mut **tx)
        .await?;
        sqlx::query(
            "UPDATE harness_runs \
             SET state = 'cancelled', runnable = false, wake_reason = NULL, \
                 lease_owner = NULL, lease_expires_at = NULL, \
                 completed_at = COALESCE(completed_at, now()), updated_at = now() \
             WHERE workspace_id = $1 AND session_id = $2 \
               AND state NOT IN ('completed', 'cancelled', 'failed')",
        )
        .bind(workspace_id)
        .bind(session_id)
        .execute(&mut **tx)
        .await?;
        Ok(())
    }

    /// Archives a session.
    pub async fn archive_session(
        &self,
        workspace_id: &str,
        session_id: &str,
        actor: &str,
    ) -> Result<SessionRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let row = sqlx::query_as::<_, SessionRow>(&format!(
            "UPDATE sessions SET archived_at = COALESCE(archived_at, now()), \
             revision = revision + 1, updated_at = now() \
             WHERE workspace_id = $1 AND id = $2 RETURNING {SESSION_COLUMNS}"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        Self::stop_session_work_and_revoke_tokens(&mut tx, workspace_id, session_id).await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "session.archive",
            Some("session"),
            Some(session_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Permanently deletes a session and its children.
    pub async fn delete_session(
        &self,
        workspace_id: &str,
        session_id: &str,
        actor: &str,
    ) -> Result<String, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let deleted: Option<String> = sqlx::query_scalar(
            "DELETE FROM sessions WHERE workspace_id = $1 AND id = $2 RETURNING id",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut *tx)
        .await?;
        let id = deleted.ok_or(StoreError::NotFound)?;
        sqlx::query("DELETE FROM event_outbox WHERE workspace_id = $1 AND session_id = $2")
            .bind(workspace_id)
            .bind(session_id)
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "INSERT INTO deletion_tombstones \
             (workspace_id, resource_type, resource_id, status, attempts, completed_at) \
             VALUES ($1, 'session', $2, 'completed', 0, now()) \
             ON CONFLICT (resource_type, resource_id) DO UPDATE SET \
               status = 'completed', \
               completed_at = COALESCE(deletion_tombstones.completed_at, now()), \
               last_error = NULL \
             WHERE deletion_tombstones.workspace_id = EXCLUDED.workspace_id",
        )
        .bind(workspace_id)
        .bind(session_id)
        .execute(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "session.delete",
            Some("session"),
            Some(&id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(id)
    }

    /// Server-side status transition that appends the lifecycle event atomically.
    pub async fn set_session_status(
        &self,
        workspace_id: &str,
        session_id: &str,
        status: &str,
        stop_reason: Option<Value>,
        actor: &str,
    ) -> Result<SessionRow, StoreError> {
        let next_status = parse_domain_status(status)?;
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let current = sqlx::query_as::<_, SessionRow>(&format!(
            "SELECT {SESSION_COLUMNS} FROM sessions \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        if current.archived_at.is_some() {
            return Err(StoreError::Conflict("session is archived".to_owned()));
        }
        let current_status = parse_domain_status(&current.status)?;
        if !current_status.can_transition_to(next_status) {
            return Err(StoreError::Invalid(format!(
                "session status cannot transition from {} to {status}",
                current.status
            )));
        }
        let stop = if next_status == ma_domain::SessionStatus::Idle {
            stop_reason.or_else(|| Some(json!({"type": "end_turn"})))
        } else {
            None
        };
        let row = sqlx::query_as::<_, SessionRow>(&format!(
            "UPDATE sessions SET status = $3, stop_reason = $4, \
             revision = revision + 1, updated_at = now() \
             WHERE workspace_id = $1 AND id = $2 RETURNING {SESSION_COLUMNS}"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .bind(status)
        .bind(&stop)
        .fetch_one(&mut *tx)
        .await?;
        if next_status == ma_domain::SessionStatus::Terminated {
            Self::stop_session_work_and_revoke_tokens(&mut tx, workspace_id, session_id).await?;
        }
        let primary = Self::primary_thread_id(&mut tx, session_id).await?;
        let next_seq: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(seq), 0) + 1 FROM session_events WHERE session_id = $1",
        )
        .bind(session_id)
        .fetch_one(&mut *tx)
        .await?;
        let event_id = format!("sevt_{}", uuid::Uuid::now_v7().simple());
        let event_type = match next_status {
            ma_domain::SessionStatus::Rescheduling => "session.status_rescheduled",
            ma_domain::SessionStatus::Running => "session.status_running",
            ma_domain::SessionStatus::Idle => "session.status_idle",
            ma_domain::SessionStatus::Terminated => "session.status_terminated",
        };
        let mut payload = Map::new();
        payload.insert("type".to_owned(), Value::String(event_type.to_owned()));
        payload.insert("id".to_owned(), Value::String(event_id.clone()));
        payload.insert("processed_at".to_owned(), Value::String(now_rfc3339()));
        if next_status == ma_domain::SessionStatus::Idle {
            payload.insert(
                "stop_reason".to_owned(),
                stop.clone().unwrap_or_else(|| json!({"type": "end_turn"})),
            );
        }
        sqlx::query(
            "INSERT INTO session_events (workspace_id, session_id, seq, id, thread_id, type, data) \
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(workspace_id)
        .bind(session_id)
        .bind(next_seq)
        .bind(&event_id)
        .bind(&primary)
        .bind(event_type)
        .bind(Value::Object(payload))
        .execute(&mut *tx)
        .await?;
        crate::outbox::enqueue_event_outbox_tx(
            &mut tx,
            workspace_id,
            session_id,
            &event_id,
            next_seq,
            event_type,
        )
        .await?;
        Self::notify_session(&mut tx, workspace_id, session_id).await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "session.status",
            Some("session"),
            Some(session_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }
}
