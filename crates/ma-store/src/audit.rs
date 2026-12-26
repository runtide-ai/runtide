// SPDX-License-Identifier: Apache-2.0

//! Append-only audit records and administrative audit queries.

use std::future::Future;

use serde_json::Value;
use sqlx::{PgConnection, Postgres, Transaction};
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
#[must_use]
pub fn current_request_id() -> String {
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
    /// Acting Workspace principal for structured authorization audit rows.
    pub principal_id: Option<String>,
    /// Global human user for structured human authorization audit rows.
    pub user_id: Option<String>,
    /// Affected subject type (for example `principal` or `workspace_members`).
    pub subject_type: Option<String>,
    /// Affected subject identifier.
    pub subject_id: Option<String>,
    /// Background execution identity (`worker`, `dream_executor`, `scheduler`).
    pub execution_identity: Option<String>,
    /// Structured authorization/isolation action.
    pub isolation_action: Option<String>,
    /// Structured authorization reason.
    pub reason: Option<String>,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
}

/// Outcome recorded by structured authorization audit rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthorizationOutcome {
    /// Authorization allowed the access path.
    Allow,
    /// Authorization denied or refused the access path.
    Deny,
}

impl AuthorizationOutcome {
    /// Returns the stored `outcome` value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Allow => "allow",
            Self::Deny => "deny",
        }
    }
}

/// Background execution identity for structured authorization audit rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionIdentity {
    /// Worker data-plane execution.
    Worker,
    /// Dream executor background execution.
    DreamExecutor,
    /// Deployment scheduler background execution.
    Scheduler,
}

impl ExecutionIdentity {
    /// Returns the stored `execution_identity` value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Worker => "worker",
            Self::DreamExecutor => "dream_executor",
            Self::Scheduler => "scheduler",
        }
    }
}

/// Structured reason for an authorization audit row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthorizationReason {
    /// Access through resource ownership.
    Owner,
    /// Access through an explicit resource grant.
    Grant,
    /// Implicit admin visibility override in `owner_scoped`.
    AdminOverride,
    /// Explicit break-glass access in `owner_scoped_strict`.
    BreakGlass,
    /// Authorization was revoked or could no longer be confirmed.
    AuthorizationRevoked,
}

impl AuthorizationReason {
    /// Returns the stored `reason` value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Owner => "owner",
            Self::Grant => "grant",
            Self::AdminOverride => "admin_override",
            Self::BreakGlass => "break_glass",
            Self::AuthorizationRevoked => "authorization_revoked",
        }
    }
}

/// Structured authorization audit entry written with its mutation.
#[derive(Debug, Clone)]
pub struct AuthorizationAudit<'a> {
    /// Owning workspace (never global; profile relaxation is not stored here).
    pub workspace_id: &'a str,
    /// Actor label retained for legacy readers.
    pub actor: &'a str,
    /// Stable action name.
    pub action: &'a str,
    /// Optional resource type.
    pub resource_type: Option<&'a str>,
    /// Optional resource identifier.
    pub resource_id: Option<&'a str>,
    /// Authorization outcome (`allow` or `deny`).
    pub outcome: AuthorizationOutcome,
    /// Optional correlated request identifier; a fresh one is generated when absent.
    pub request_id: Option<&'a str>,
    /// Acting Workspace principal.
    pub principal_id: Option<&'a str>,
    /// Global human user when the actor is a human identity.
    pub user_id: Option<&'a str>,
    /// Affected subject type.
    pub subject_type: Option<&'a str>,
    /// Affected subject identifier.
    pub subject_id: Option<&'a str>,
    /// Background execution identity, null for human/service API requests.
    pub execution_identity: Option<ExecutionIdentity>,
    /// Additive isolation/authorization action string.
    pub isolation_action: Option<&'a str>,
    /// Structured authorization reason.
    pub reason: Option<AuthorizationReason>,
    /// Optional supplementary payload; never the sole store of authorization facts.
    pub details: Option<&'a Value>,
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

    /// Appends one structured authorization audit row inside the caller's
    /// connection or transaction.
    pub async fn append_authorization_audit(
        &self,
        conn: &mut PgConnection,
        audit: &AuthorizationAudit<'_>,
    ) -> Result<(), StoreError> {
        let request_id = audit
            .request_id
            .map(str::to_owned)
            .unwrap_or_else(current_request_id);
        sqlx::query(
            "INSERT INTO audit_log \
             (workspace_id, actor, action, resource_type, resource_id, outcome, request_id, \
              details, principal_id, user_id, subject_type, subject_id, execution_identity, \
              reason, isolation_action) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)",
        )
        .bind(audit.workspace_id)
        .bind(audit.actor)
        .bind(audit.action)
        .bind(audit.resource_type)
        .bind(audit.resource_id)
        .bind(audit.outcome.as_str())
        .bind(&request_id)
        .bind(audit.details)
        .bind(audit.principal_id)
        .bind(audit.user_id)
        .bind(audit.subject_type)
        .bind(audit.subject_id)
        .bind(audit.execution_identity.map(ExecutionIdentity::as_str))
        .bind(audit.reason.map(AuthorizationReason::as_str))
        .bind(audit.isolation_action)
        .execute(conn)
        .await?;
        Ok(())
    }

    /// Appends one structured authorization audit row inside `tx`.
    ///
    /// Mutations that require mandatory audit call this with the same fenced or
    /// resource-locked transaction that performed the mutation.
    pub async fn append_authorization_audit_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        audit: &AuthorizationAudit<'_>,
    ) -> Result<(), StoreError> {
        self.append_authorization_audit(&mut *tx, audit).await
    }

    /// Lists workspace audit records newest-first with optional filters.
    ///
    /// Callers pass `limit + 1` to detect whether another page exists; the
    /// returned rows are not truncated here.
    pub async fn list_audit_log(&self, query: &AuditQuery) -> Result<Vec<AuditRecord>, StoreError> {
        let mut conn = self.scoped_conn(&query.workspace_id).await?;
        sqlx::query_as::<_, AuditRecord>(
            "SELECT id, workspace_id, actor, action, resource_type, resource_id, \
                    outcome, request_id, details, principal_id, user_id, subject_type, \
                    subject_id, execution_identity, isolation_action, reason, created_at \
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
