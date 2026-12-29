// SPDX-License-Identifier: Apache-2.0

//! Workspace limit and rate-limit types, limit persistence with cached reads,
//! fixed-window rate limiting, and monthly token budget queries.

use sqlx::FromRow;
use time::OffsetDateTime;

use super::validate_limits;
use crate::Store;
use crate::StoreError;

/// Stored per-workspace limits. `None` means the limit is not configured.
#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct WorkspaceLimits {
    /// Owning workspace.
    pub workspace_id: String,
    /// Maximum authenticated API requests per fixed 60-second window.
    pub requests_per_minute: Option<i32>,
    /// Maximum tokens per UTC calendar month.
    pub monthly_token_budget: Option<i64>,
    /// Maximum concurrently active (non-archived, non-terminated) sessions.
    pub max_active_sessions: Option<i32>,
    /// Maximum concurrently active auto-launched workers; `None` uses the
    /// deployment default.
    pub max_active_workers: Option<i32>,
    /// Last update timestamp.
    pub updated_at: OffsetDateTime,
}

/// Replacement values for [`WorkspaceLimits`]; `None` clears a limit.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WorkspaceLimitsUpdate {
    /// Requests per fixed 60-second window.
    pub requests_per_minute: Option<i32>,
    /// Monthly token budget.
    pub monthly_token_budget: Option<i64>,
    /// Maximum active sessions.
    pub max_active_sessions: Option<i32>,
    /// Maximum active auto-launched workers.
    pub max_active_workers: Option<i32>,
}

/// Result of checking the workspace fixed-window rate limiter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RateLimitDecision {
    /// Whether the request may proceed.
    pub allowed: bool,
    /// Configured requests-per-minute limit, if any.
    pub limit: Option<i32>,
    /// Requests counted in the current window, if a limit is configured.
    pub request_count: Option<i32>,
    /// Seconds until the current window resets when rejected.
    pub retry_after_seconds: Option<i64>,
}

impl RateLimitDecision {
    /// Decision used when no workspace limit is configured.
    #[must_use]
    pub const fn unlimited() -> Self {
        Self {
            allowed: true,
            limit: None,
            request_count: None,
            retry_after_seconds: None,
        }
    }
}

/// Result of checking a workspace's monthly token budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TokenBudgetStatus {
    /// Configured monthly token budget, if any.
    pub monthly_token_budget: Option<i64>,
    /// Tokens recorded in the current UTC calendar month.
    pub tokens_used: i64,
}

impl TokenBudgetStatus {
    /// Whether the workspace has reached or exceeded its configured budget.
    #[must_use]
    pub fn exceeded(&self) -> bool {
        self.monthly_token_budget
            .is_some_and(|budget| self.tokens_used >= budget)
    }
}

impl Store {
    async fn cached_workspace_limits(
        &self,
        workspace_id: &str,
    ) -> Result<Option<WorkspaceLimits>, StoreError> {
        if let Some(cached) = self.limits_cache.get(workspace_id) {
            return Ok(cached);
        }
        let mut conn = self.scoped_conn(workspace_id).await?;
        let row = sqlx::query_as::<_, WorkspaceLimits>(
            "SELECT workspace_id, requests_per_minute, monthly_token_budget, \
                    max_active_sessions, max_active_workers, updated_at \
             FROM workspace_limits WHERE workspace_id = $1",
        )
        .bind(workspace_id)
        .fetch_optional(&mut *conn)
        .await?;
        self.limits_cache.insert(workspace_id, row.clone());
        Ok(row)
    }

    /// Creates or replaces all limits for a workspace.
    pub async fn set_workspace_limits(
        &self,
        workspace_id: &str,
        update: WorkspaceLimitsUpdate,
        actor: &str,
    ) -> Result<WorkspaceLimits, StoreError> {
        validate_limits(&update)?;
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let row = sqlx::query_as::<_, WorkspaceLimits>(
            "INSERT INTO workspace_limits \
             (workspace_id, requests_per_minute, monthly_token_budget, max_active_sessions, \
              max_active_workers, updated_at) \
             VALUES ($1, $2, $3, $4, $5, now()) \
             ON CONFLICT (workspace_id) DO UPDATE SET \
                requests_per_minute = EXCLUDED.requests_per_minute, \
                monthly_token_budget = EXCLUDED.monthly_token_budget, \
                max_active_sessions = EXCLUDED.max_active_sessions, \
                max_active_workers = EXCLUDED.max_active_workers, \
                updated_at = now() \
             RETURNING workspace_id, requests_per_minute, monthly_token_budget, \
                       max_active_sessions, max_active_workers, updated_at",
        )
        .bind(workspace_id)
        .bind(update.requests_per_minute)
        .bind(update.monthly_token_budget)
        .bind(update.max_active_sessions)
        .bind(update.max_active_workers)
        .fetch_one(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "workspace.limits.update",
            Some("workspace"),
            Some(workspace_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        self.limits_cache.invalidate(workspace_id);
        Ok(row)
    }

    /// Loads configured workspace limits, or `None` when never configured.
    pub async fn get_workspace_limits(
        &self,
        workspace_id: &str,
    ) -> Result<Option<WorkspaceLimits>, StoreError> {
        self.cached_workspace_limits(workspace_id).await
    }

    /// Atomically counts a request in the current fixed 60-second window and
    /// compares it against the workspace `requests_per_minute` limit.
    ///
    /// Workspaces without a configured limit (or with a null limit) are not
    /// counted and are always allowed.
    pub async fn check_rate_limit(
        &self,
        workspace_id: &str,
    ) -> Result<RateLimitDecision, StoreError> {
        let configured = self.cached_workspace_limits(workspace_id).await?;
        let Some(limit) = configured.and_then(|limits| limits.requests_per_minute) else {
            return Ok(RateLimitDecision::unlimited());
        };
        let mut conn = self.scoped_conn(workspace_id).await?;
        let (request_count, retry_after_seconds): (i32, i64) = sqlx::query_as(
            "INSERT INTO workspace_rate_windows (workspace_id, window_start, request_count) \
             VALUES ($1, to_timestamp(floor(extract(epoch FROM now()) / 60) * 60), 1) \
             ON CONFLICT (workspace_id, window_start) DO UPDATE \
             SET request_count = workspace_rate_windows.request_count + 1 \
             RETURNING request_count, \
                GREATEST(1, CEIL(EXTRACT(EPOCH FROM \
                    (window_start + interval '1 minute' - now()))))::bigint",
        )
        .bind(workspace_id)
        .fetch_one(&mut *conn)
        .await?;
        conn.finish().await?;
        let allowed = request_count <= limit;
        Ok(RateLimitDecision {
            allowed,
            limit: Some(limit),
            request_count: Some(request_count),
            retry_after_seconds: if allowed {
                None
            } else {
                Some(retry_after_seconds)
            },
        })
    }

    /// Returns the current month's token usage and configured budget.
    pub async fn token_budget_status(
        &self,
        workspace_id: &str,
    ) -> Result<TokenBudgetStatus, StoreError> {
        let configured = self.cached_workspace_limits(workspace_id).await?;
        let Some(monthly_token_budget) = configured.and_then(|limits| limits.monthly_token_budget)
        else {
            return Ok(TokenBudgetStatus {
                monthly_token_budget: None,
                tokens_used: 0,
            });
        };
        let mut conn = self.scoped_conn(workspace_id).await?;
        let tokens_used: i64 = sqlx::query_scalar(
            "SELECT COALESCE(SUM(input_tokens + output_tokens + \
                    cache_read_input_tokens + cache_creation_input_tokens), 0)::bigint \
             FROM usage_ledger \
             WHERE workspace_id = $1 \
               AND recorded_at >= date_trunc('month', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'",
        )
        .bind(workspace_id)
        .fetch_one(&mut *conn)
        .await?;
        Ok(TokenBudgetStatus {
            monthly_token_budget: Some(monthly_token_budget),
            tokens_used,
        })
    }

    /// Reports whether the workspace has reached its monthly token budget.
    pub async fn token_budget_reached(&self, workspace_id: &str) -> Result<bool, StoreError> {
        Ok(self.token_budget_status(workspace_id).await?.exceeded())
    }

    /// Counts non-archived, non-terminated sessions in a workspace.
    pub async fn active_session_count(&self, workspace_id: &str) -> Result<i64, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_scalar(
            "SELECT count(*)::bigint FROM sessions \
             WHERE workspace_id = $1 AND archived_at IS NULL AND status <> 'terminated'",
        )
        .bind(workspace_id)
        .fetch_one(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Reports whether creating another session would exceed
    /// `max_active_sessions`.
    pub async fn session_quota_exceeded(&self, workspace_id: &str) -> Result<bool, StoreError> {
        let configured = self.cached_workspace_limits(workspace_id).await?;
        let Some(limit) = configured.and_then(|limits| limits.max_active_sessions) else {
            return Ok(false);
        };
        if limit <= 0 {
            return Ok(true);
        }
        let mut conn = self.scoped_conn(workspace_id).await?;
        let limit_exceeded: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM sessions \
             WHERE workspace_id = $1 AND archived_at IS NULL AND status <> 'terminated' \
             LIMIT 1 OFFSET $2)",
        )
        .bind(workspace_id)
        .bind(i64::from(limit) - 1)
        .fetch_one(&mut *conn)
        .await?;
        Ok(limit_exceeded)
    }
}
