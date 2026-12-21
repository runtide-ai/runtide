// SPDX-License-Identifier: Apache-2.0

//! Per session/thread deferred MCP exposure and activation state (ADR 0053 Phase 3).

use serde_json::Value;
use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;

use crate::{Store, StoreError};

const STATE_COLUMNS: &str = "workspace_id, session_id, thread_id, mode, server_modes, \
    deferred_summary, active_tools, baseline_fingerprint, revision, created_at, updated_at";

/// Stored deferred MCP exposure baseline and activation state for one thread.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct HarnessMcpToolStateRow {
    /// Owning workspace.
    pub workspace_id: String,
    /// Owning session.
    pub session_id: String,
    /// Executing thread.
    pub thread_id: String,
    /// Frozen exposure mode for this baseline.
    pub mode: String,
    /// Frozen per-server exposure classification keyed by server name.
    pub server_modes: Value,
    /// Frozen bounded deferred-server summary for the system prompt.
    pub deferred_summary: String,
    /// Ordered active model-facing deferred MCP tool names.
    pub active_tools: Value,
    /// Fingerprint of the canonical snapshot and effective MCP deployment policy.
    pub baseline_fingerprint: String,
    /// Compare-and-set revision incremented on every state mutation.
    pub revision: i64,
    /// Creation time.
    pub created_at: OffsetDateTime,
    /// Last update time.
    pub updated_at: OffsetDateTime,
}

/// Upsertable deferred MCP exposure baseline and activation state for one thread.
#[derive(Debug, Clone, PartialEq)]
pub struct HarnessMcpToolStateWrite {
    /// Frozen exposure mode for this baseline.
    pub mode: String,
    /// Frozen per-server exposure classification keyed by server name.
    pub server_modes: Value,
    /// Frozen bounded deferred-server summary for the system prompt.
    pub deferred_summary: String,
    /// Ordered active model-facing deferred MCP tool names.
    pub active_tools: Value,
    /// Fingerprint of the canonical snapshot and effective MCP deployment policy.
    pub baseline_fingerprint: String,
}

impl Store {
    /// Loads the deferred MCP state row for one session thread, when present.
    pub async fn get_harness_mcp_tool_state(
        &self,
        workspace_id: &str,
        session_id: &str,
        thread_id: &str,
    ) -> Result<Option<HarnessMcpToolStateRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let row = sqlx::query_as::<_, HarnessMcpToolStateRow>(&format!(
            "SELECT {STATE_COLUMNS} FROM harness_mcp_tool_state \
             WHERE workspace_id = $1 AND session_id = $2 AND thread_id = $3"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .bind(thread_id)
        .fetch_optional(&mut *conn)
        .await?;
        Ok(row)
    }

    /// Inserts or replaces the deferred MCP state row for one session thread.
    ///
    /// A conflict on the thread key updates the stored frozen baseline and
    /// activation state in place and increments `revision`.
    pub async fn upsert_harness_mcp_tool_state(
        &self,
        workspace_id: &str,
        session_id: &str,
        thread_id: &str,
        write: &HarnessMcpToolStateWrite,
    ) -> Result<HarnessMcpToolStateRow, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let row = upsert_on(&mut conn, workspace_id, session_id, thread_id, write).await?;
        conn.finish().await?;
        Ok(row)
    }
}

pub(crate) async fn apply_commit_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
    thread_id: &str,
    clear_active_tools: bool,
    write: Option<&HarnessMcpToolStateWrite>,
) -> Result<(), StoreError> {
    if clear_active_tools {
        sqlx::query(
            "UPDATE harness_mcp_tool_state \
             SET active_tools = '[]'::jsonb, revision = revision + 1, updated_at = now() \
             WHERE workspace_id = $1 AND session_id = $2 AND thread_id = $3",
        )
        .bind(workspace_id)
        .bind(session_id)
        .bind(thread_id)
        .execute(&mut **tx)
        .await?;
    }
    if let Some(write) = write {
        upsert_on(tx, workspace_id, session_id, thread_id, write).await?;
    }
    Ok(())
}

async fn upsert_on(
    conn: &mut sqlx::PgConnection,
    workspace_id: &str,
    session_id: &str,
    thread_id: &str,
    write: &HarnessMcpToolStateWrite,
) -> Result<HarnessMcpToolStateRow, StoreError> {
    let row = sqlx::query_as::<_, HarnessMcpToolStateRow>(&format!(
        "INSERT INTO harness_mcp_tool_state \
         (workspace_id, session_id, thread_id, mode, server_modes, deferred_summary, \
          active_tools, baseline_fingerprint, revision) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 1) \
         ON CONFLICT (workspace_id, session_id, thread_id) DO UPDATE SET \
            mode = EXCLUDED.mode, \
            server_modes = EXCLUDED.server_modes, \
            deferred_summary = EXCLUDED.deferred_summary, \
            active_tools = EXCLUDED.active_tools, \
            baseline_fingerprint = EXCLUDED.baseline_fingerprint, \
            revision = harness_mcp_tool_state.revision + 1, \
            updated_at = now() \
         RETURNING {STATE_COLUMNS}"
    ))
    .bind(workspace_id)
    .bind(session_id)
    .bind(thread_id)
    .bind(&write.mode)
    .bind(&write.server_modes)
    .bind(&write.deferred_summary)
    .bind(&write.active_tools)
    .bind(&write.baseline_fingerprint)
    .fetch_one(conn)
    .await?;
    Ok(row)
}
