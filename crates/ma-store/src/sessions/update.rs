// SPDX-License-Identifier: Apache-2.0

//! Session configuration updates with atomic `session.updated` event emission.

use serde_json::{Map, Value, json};
use sqlx::{Postgres, Transaction};

use super::snapshot::reject_reserved_tool_names;
use super::{
    SESSION_COLUMNS, SessionRow, SessionUpdate, StoreError, ensure_session_work_idle, now_rfc3339,
    validate_agent_mcp_references,
};
use crate::{Store, merge_metadata};

struct PreparedUpdate {
    title: Option<String>,
    metadata: Value,
    agent_snapshot: Value,
    title_changed: bool,
    metadata_changed: bool,
    agent_changed: bool,
}

impl PreparedUpdate {
    fn changed(&self) -> bool {
        self.title_changed || self.metadata_changed || self.agent_changed
    }
}

impl Store {
    /// Updates a session's title, metadata patch, or agent tool configuration.
    ///
    /// A change to any updatable field appends one `session.updated` event in the
    /// same transaction, carrying only the changed fields. No-op updates and
    /// rejected updates emit no event.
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
        let prepared = prepare_update(&mut tx, workspace_id, session_id, &current, update).await?;
        if prepared.agent_changed {
            sqlx::query(
                "DELETE FROM harness_mcp_tool_state \
                 WHERE workspace_id = $1 AND session_id = $2",
            )
            .bind(workspace_id)
            .bind(session_id)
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
        .bind(&prepared.title)
        .bind(&prepared.metadata)
        .bind(&prepared.agent_snapshot)
        .fetch_one(&mut *tx)
        .await?;
        append_updated_event(&mut tx, workspace_id, session_id, &prepared).await?;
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
}

async fn prepare_update(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
    current: &SessionRow,
    update: &SessionUpdate,
) -> Result<PreparedUpdate, StoreError> {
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
    let metadata_changed = update.metadata.is_some() && metadata != current.metadata;
    let mut agent_snapshot = current.agent_snapshot.clone();
    let mut agent_changed = false;
    if update.tools.is_some() || update.mcp_servers.is_some() {
        ensure_session_work_idle(
            tx,
            workspace_id,
            session_id,
            &current.status,
            "session agent configuration cannot change while running",
        )
        .await?;
        if let Some(object) = agent_snapshot.as_object_mut() {
            if let Some(tools) = &update.tools {
                let next = Value::Array(tools.clone());
                if current.agent_snapshot.get("tools") != Some(&next) {
                    agent_changed = true;
                }
                object.insert("tools".to_owned(), next);
            }
            if let Some(servers) = &update.mcp_servers {
                let next = Value::Array(servers.clone());
                if current.agent_snapshot.get("mcp_servers") != Some(&next) {
                    agent_changed = true;
                }
                object.insert("mcp_servers".to_owned(), next);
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
        reject_reserved_tool_names(&agent_snapshot, "session agent snapshot")?;
        sqlx::query(
            "UPDATE session_threads SET agent_snapshot = $3, updated_at = now() \
             WHERE workspace_id = $1 AND session_id = $2 AND parent_thread_id IS NULL",
        )
        .bind(workspace_id)
        .bind(session_id)
        .bind(&agent_snapshot)
        .execute(&mut **tx)
        .await?;
    }
    Ok(PreparedUpdate {
        title_changed: title != current.title,
        metadata_changed,
        agent_changed,
        title,
        metadata,
        agent_snapshot,
    })
}

async fn append_updated_event(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
    prepared: &PreparedUpdate,
) -> Result<(), StoreError> {
    if !prepared.changed() {
        return Ok(());
    }
    let primary = Store::primary_thread_id(tx, session_id).await?;
    let next_seq: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(seq), 0) + 1 FROM session_events \
         WHERE workspace_id = $1 AND session_id = $2",
    )
    .bind(workspace_id)
    .bind(session_id)
    .fetch_one(&mut **tx)
    .await?;
    let event_type = "session.updated";
    let event_id = format!("sevt_{}", uuid::Uuid::now_v7().simple());
    let mut payload = Map::new();
    payload.insert("type".to_owned(), Value::String(event_type.to_owned()));
    payload.insert("id".to_owned(), Value::String(event_id.clone()));
    payload.insert("processed_at".to_owned(), Value::String(now_rfc3339()));
    if prepared.title_changed {
        payload.insert(
            "title".to_owned(),
            prepared
                .title
                .as_ref()
                .map_or(Value::Null, |title| Value::String(title.clone())),
        );
    }
    if prepared.metadata_changed
        && prepared
            .metadata
            .as_object()
            .is_some_and(|object| !object.is_empty())
    {
        payload.insert("metadata".to_owned(), prepared.metadata.clone());
    }
    if prepared.agent_changed {
        payload.insert("agent".to_owned(), prepared.agent_snapshot.clone());
    }
    sqlx::query(
        "INSERT INTO session_events \
         (workspace_id, session_id, seq, id, thread_id, type, data, primary_visible) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, true)",
    )
    .bind(workspace_id)
    .bind(session_id)
    .bind(next_seq)
    .bind(&event_id)
    .bind(&primary)
    .bind(event_type)
    .bind(Value::Object(payload))
    .execute(&mut **tx)
    .await?;
    crate::outbox::enqueue_event_outbox_tx(
        tx,
        workspace_id,
        session_id,
        &event_id,
        next_seq,
        event_type,
    )
    .await?;
    Store::notify_session(tx, workspace_id, session_id).await?;
    Ok(())
}
