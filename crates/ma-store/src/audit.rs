// SPDX-License-Identifier: Apache-2.0

//! Append-only audit records and administrative audit queries.

use std::future::Future;

use serde_json::Value;
use sqlx::PgConnection;
use time::OffsetDateTime;

use crate::{Store, StoreError};

tokio::task_local! {
    static REQUEST_ID: String;
}

/// Generates a new request identifier.
#[must_use]
pub fn new_request_id() -> String {
    format!("req_{}", uuid::Uuid::now_v7().simple())
}

/// Runs `future` with `request_id` available to nested audit writes.
pub async fn with_request_id<F: Future>(request_id: String, future: F) -> F::Output {
    REQUEST_ID.scope(request_id, future).await
}

/// Returns the request id scoped by the HTTP middleware, or a fresh one outside
/// an HTTP request.
pub(crate) fn current_request_id() -> String {
    REQUEST_ID
        .try_with(Clone::clone)
        .unwrap_or_else(|_| new_request_id())
}

/// Stored append-only audit record.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct AuditRecord {
    /// Monotonic record identifier.
    pub id: i64,
    /// Owning workspace.
    pub workspace_id: String,
    /// Actor label.
    pub actor: String,
    /// Stable action name.
    pub action: String,
    /// Optional resource type.
    pub resource_type: Option<String>,
    /// Optional resource identifier.
    pub resource_id: Option<String>,
    /// Outcome (`success` or `failure`).
    pub outcome: String,
    /// Correlated HTTP request identifier.
    pub request_id: Option<String>,
    /// Optional structured details recorded with the audit event.
    pub details: Option<Value>,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
}

/// Filters for [`Store::list_audit_log`].
#[derive(Debug, Clone)]
pub struct AuditQuery {
    /// Workspace to query (always required).
    pub workspace_id: String,
    /// Exact action filter.
    pub action: Option<String>,
    /// Exact resource type filter.
    pub resource_type: Option<String>,
    /// Exact resource id filter.
    pub resource_id: Option<String>,
    /// Exact actor filter.
    pub actor: Option<String>,
    /// Exact outcome filter.
    pub outcome: Option<String>,
    /// Inclusive lower timestamp bound.
    pub from: Option<OffsetDateTime>,
    /// Inclusive upper timestamp bound.
    pub to: Option<OffsetDateTime>,
    /// Cursor: only records with `id < before_id`.
    pub before_id: Option<i64>,
    /// Maximum rows to return (caller requests limit + 1 for pagination).
    pub limit: i64,
}

impl Store {
    /// Appends one audit record inside the caller's transaction.
    #[allow(clippy::too_many_arguments)]
    pub async fn append_audit(
        &self,
        conn: &mut PgConnection,
        workspace_id: &str,
        actor: &str,
        action: &str,
        resource_type: Option<&str>,
        resource_id: Option<&str>,
        outcome: &str,
        request_id: Option<&str>,
    ) -> Result<(), StoreError> {
        self.append_audit_with_details(
            conn,
            workspace_id,
            actor,
            action,
            resource_type,
            resource_id,
            outcome,
            request_id,
            None,
        )
        .await
    }

    /// Appends one audit record with optional structured details.
    #[allow(clippy::too_many_arguments)]
    pub async fn append_audit_with_details(
        &self,
        conn: &mut PgConnection,
        workspace_id: &str,
        actor: &str,
        action: &str,
        resource_type: Option<&str>,
        resource_id: Option<&str>,
        outcome: &str,
        request_id: Option<&str>,
        details: Option<&Value>,
    ) -> Result<(), StoreError> {
        let request_id = request_id
            .map(str::to_owned)
            .unwrap_or_else(current_request_id);
        sqlx::query(
            "INSERT INTO audit_log \
             (workspace_id, actor, action, resource_type, resource_id, outcome, request_id, details) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        )
        .bind(workspace_id)
        .bind(actor)
        .bind(action)
        .bind(resource_type)
        .bind(resource_id)
        .bind(outcome)
        .bind(&request_id)
        .bind(details)
        .execute(conn)
        .await?;
        Ok(())
    }

    /// Lists workspace audit records newest-first with optional filters.
    ///
    /// Callers pass `limit + 1` to detect whether another page exists; the
    /// returned rows are not truncated here.
    pub async fn list_audit_log(&self, query: &AuditQuery) -> Result<Vec<AuditRecord>, StoreError> {
        let mut conn = self.scoped_conn(&query.workspace_id).await?;
        sqlx::query_as::<_, AuditRecord>(
            "SELECT id, workspace_id, actor, action, resource_type, resource_id, \
                    outcome, request_id, details, created_at \
             FROM audit_log \
             WHERE workspace_id = $1 \
               AND ($2::text IS NULL OR action = $2) \
               AND ($3::text IS NULL OR resource_type = $3) \
               AND ($4::text IS NULL OR resource_id = $4) \
               AND ($5::text IS NULL OR actor = $5) \
               AND ($6::text IS NULL OR outcome = $6) \
               AND ($7::timestamptz IS NULL OR created_at >= $7) \
               AND ($8::timestamptz IS NULL OR created_at <= $8) \
               AND ($9::bigint IS NULL OR id < $9) \
             ORDER BY id DESC \
             LIMIT $10",
        )
        .bind(&query.workspace_id)
        .bind(query.action.as_deref())
        .bind(query.resource_type.as_deref())
        .bind(query.resource_id.as_deref())
        .bind(query.actor.as_deref())
        .bind(query.outcome.as_deref())
        .bind(query.from)
        .bind(query.to)
        .bind(query.before_id)
        .bind(query.limit)
        .fetch_all(&mut *conn)
        .await
        .map_err(StoreError::from)
    }
}
