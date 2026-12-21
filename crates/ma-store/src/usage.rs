// SPDX-License-Identifier: Apache-2.0

//! Workspace limits, fixed-window rate limiting, token usage ledger, model
//! pricing, and cost-attribution reports.

use serde_json::Value;
use sqlx::{FromRow, Postgres, Transaction};
use time::OffsetDateTime;

use crate::{Store, StoreError};

mod ledger;
mod limits;
/// Token counts for one model attempt.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TokenUsage {
    /// Non-cached input tokens.
    pub input_tokens: i64,
    /// Generated output tokens.
    pub output_tokens: i64,
    /// Tokens read from the provider cache.
    pub cache_read_input_tokens: i64,
    /// Tokens written to the provider cache.
    pub cache_creation_input_tokens: i64,
}
impl TokenUsage {
    /// Parses token usage from an attempt or session usage JSON object.
    #[must_use]
    pub fn from_json(value: &Value) -> Self {
        let field = |name: &str| value.get(name).and_then(Value::as_i64).unwrap_or(0).max(0);
        let flat_cache_creation = value
            .get("cache_creation_input_tokens")
            .and_then(Value::as_i64);
        let cache_creation_input_tokens = match flat_cache_creation {
            Some(tokens) => tokens.max(0),
            None => {
                let nested = value.get("cache_creation");
                let sum = |name: &str| {
                    nested
                        .and_then(|object| object.get(name))
                        .and_then(Value::as_i64)
                        .unwrap_or(0)
                        .max(0)
                };
                sum("ephemeral_5m_input_tokens").saturating_add(sum("ephemeral_1h_input_tokens"))
            }
        };
        Self {
            input_tokens: field("input_tokens"),
            output_tokens: field("output_tokens"),
            cache_read_input_tokens: field("cache_read_input_tokens"),
            cache_creation_input_tokens,
        }
    }

    /// Returns the total tokens counted against a monthly budget.
    #[must_use]
    pub fn total(&self) -> i64 {
        self.input_tokens
            .saturating_add(self.output_tokens)
            .saturating_add(self.cache_read_input_tokens)
            .saturating_add(self.cache_creation_input_tokens)
    }
}

/// Per-million-token prices in integer micro-USD.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ModelRates {
    /// Input token price per million tokens.
    pub input_micros_per_million: i64,
    /// Output token price per million tokens.
    pub output_micros_per_million: i64,
    /// Cache-read input price per million tokens.
    pub cache_read_micros_per_million: i64,
    /// Cache-creation input price per million tokens.
    pub cache_creation_micros_per_million: i64,
}

/// Computes integer micro-USD cost for `usage` at `rates`, rounding half up.
///
/// Returns zero when no price is configured for the provider/model pair.
#[must_use]
pub fn compute_cost_micros(usage: TokenUsage, rates: Option<ModelRates>) -> i64 {
    let Some(rates) = rates else {
        return 0;
    };
    let positive = |value: i64| i128::from(value.max(0));
    let numerator = positive(usage.input_tokens) * positive(rates.input_micros_per_million)
        + positive(usage.output_tokens) * positive(rates.output_micros_per_million)
        + positive(usage.cache_read_input_tokens) * positive(rates.cache_read_micros_per_million)
        + positive(usage.cache_creation_input_tokens)
            * positive(rates.cache_creation_micros_per_million);
    let rounded = (numerator + 500_000) / 1_000_000;
    i64::try_from(rounded).unwrap_or(i64::MAX).max(0)
}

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

/// Stored model price row.
#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct ModelPrice {
    /// Provider id.
    pub provider_id: String,
    /// Wire model id.
    pub model: String,
    /// Input token price per million tokens in micro-USD.
    pub input_micros_per_million: i64,
    /// Output token price per million tokens in micro-USD.
    pub output_micros_per_million: i64,
    /// Cache-read input price per million tokens in micro-USD.
    pub cache_read_micros_per_million: i64,
    /// Cache-creation input price per million tokens in micro-USD.
    pub cache_creation_micros_per_million: i64,
    /// Last update timestamp.
    pub updated_at: OffsetDateTime,
}

impl ModelPrice {
    /// Returns the rate fields for cost calculation.
    #[must_use]
    pub const fn rates(&self) -> ModelRates {
        ModelRates {
            input_micros_per_million: self.input_micros_per_million,
            output_micros_per_million: self.output_micros_per_million,
            cache_read_micros_per_million: self.cache_read_micros_per_million,
            cache_creation_micros_per_million: self.cache_creation_micros_per_million,
        }
    }
}

/// Input for upserting a model price.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelPriceUpsert {
    /// Provider id.
    pub provider_id: String,
    /// Wire model id.
    pub model: String,
    /// Input token price per million tokens in micro-USD.
    pub input_micros_per_million: i64,
    /// Output token price per million tokens in micro-USD.
    pub output_micros_per_million: i64,
    /// Cache-read input price per million tokens in micro-USD.
    pub cache_read_micros_per_million: i64,
    /// Cache-creation input price per million tokens in micro-USD.
    pub cache_creation_micros_per_million: i64,
}

#[derive(Debug, Clone, Copy, FromRow)]
struct ModelPriceRatesRow {
    input_micros_per_million: i64,
    output_micros_per_million: i64,
    cache_read_micros_per_million: i64,
    cache_creation_micros_per_million: i64,
}

impl From<ModelPriceRatesRow> for ModelRates {
    fn from(row: ModelPriceRatesRow) -> Self {
        Self {
            input_micros_per_million: row.input_micros_per_million,
            output_micros_per_million: row.output_micros_per_million,
            cache_read_micros_per_million: row.cache_read_micros_per_million,
            cache_creation_micros_per_million: row.cache_creation_micros_per_million,
        }
    }
}

/// Aggregated usage and cost totals.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, FromRow)]
pub struct UsageTotals {
    /// Number of ledger entries (completed attempts).
    pub requests: i64,
    /// Non-cached input tokens.
    pub input_tokens: i64,
    /// Output tokens.
    pub output_tokens: i64,
    /// Cache-read input tokens.
    pub cache_read_input_tokens: i64,
    /// Cache-creation input tokens.
    pub cache_creation_input_tokens: i64,
    /// Cost in integer micro-USD.
    pub cost_micros: i64,
}

impl UsageTotals {
    /// Returns the sum of all token categories.
    #[must_use]
    pub fn total_tokens(&self) -> i64 {
        self.input_tokens
            .saturating_add(self.output_tokens)
            .saturating_add(self.cache_read_input_tokens)
            .saturating_add(self.cache_creation_input_tokens)
    }
}

/// Usage and cost grouped by provider and model.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelUsageRow {
    /// Provider id.
    pub provider_id: String,
    /// Wire model id.
    pub model: String,
    /// Aggregated totals.
    pub totals: UsageTotals,
}

/// Usage and cost grouped by session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionUsageRow {
    /// Session id.
    pub session_id: String,
    /// Aggregated totals.
    pub totals: UsageTotals,
}

/// Usage and cost grouped by UTC calendar day.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DailyUsageRow {
    /// UTC date in `YYYY-MM-DD` form.
    pub date: String,
    /// Aggregated totals.
    pub totals: UsageTotals,
}

/// Aggregated usage and cost report for one workspace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsageReport {
    /// Totals across the selected window.
    pub totals: UsageTotals,
    /// Totals grouped by provider and model.
    pub by_model: Vec<ModelUsageRow>,
    /// Totals grouped by session.
    pub by_session: Vec<SessionUsageRow>,
    /// Totals grouped by UTC day.
    pub by_day: Vec<DailyUsageRow>,
}

#[derive(Debug, Clone, FromRow)]
struct ModelUsageRaw {
    provider_id: String,
    model: String,
    requests: i64,
    input_tokens: i64,
    output_tokens: i64,
    cache_read_input_tokens: i64,
    cache_creation_input_tokens: i64,
    cost_micros: i64,
}

impl ModelUsageRaw {
    fn into_row(self) -> ModelUsageRow {
        ModelUsageRow {
            provider_id: self.provider_id,
            model: self.model,
            totals: UsageTotals {
                requests: self.requests,
                input_tokens: self.input_tokens,
                output_tokens: self.output_tokens,
                cache_read_input_tokens: self.cache_read_input_tokens,
                cache_creation_input_tokens: self.cache_creation_input_tokens,
                cost_micros: self.cost_micros,
            },
        }
    }
}

#[derive(Debug, Clone, FromRow)]
struct SessionUsageRaw {
    session_id: String,
    requests: i64,
    input_tokens: i64,
    output_tokens: i64,
    cache_read_input_tokens: i64,
    cache_creation_input_tokens: i64,
    cost_micros: i64,
}

impl SessionUsageRaw {
    fn into_row(self) -> SessionUsageRow {
        SessionUsageRow {
            session_id: self.session_id,
            totals: UsageTotals {
                requests: self.requests,
                input_tokens: self.input_tokens,
                output_tokens: self.output_tokens,
                cache_read_input_tokens: self.cache_read_input_tokens,
                cache_creation_input_tokens: self.cache_creation_input_tokens,
                cost_micros: self.cost_micros,
            },
        }
    }
}

#[derive(Debug, Clone, FromRow)]
struct DailyUsageRaw {
    day: String,
    requests: i64,
    input_tokens: i64,
    output_tokens: i64,
    cache_read_input_tokens: i64,
    cache_creation_input_tokens: i64,
    cost_micros: i64,
}

impl DailyUsageRaw {
    fn into_row(self) -> DailyUsageRow {
        DailyUsageRow {
            date: self.day,
            totals: UsageTotals {
                requests: self.requests,
                input_tokens: self.input_tokens,
                output_tokens: self.output_tokens,
                cache_read_input_tokens: self.cache_read_input_tokens,
                cache_creation_input_tokens: self.cache_creation_input_tokens,
                cost_micros: self.cost_micros,
            },
        }
    }
}

fn validate_limits(update: &WorkspaceLimitsUpdate) -> Result<(), StoreError> {
    if update.requests_per_minute.is_some_and(|value| value < 0) {
        return Err(StoreError::Invalid(
            "requests_per_minute must be zero or greater".to_owned(),
        ));
    }
    if update.monthly_token_budget.is_some_and(|value| value < 0) {
        return Err(StoreError::Invalid(
            "monthly_token_budget must be zero or greater".to_owned(),
        ));
    }
    if update.max_active_sessions.is_some_and(|value| value < 0) {
        return Err(StoreError::Invalid(
            "max_active_sessions must be zero or greater".to_owned(),
        ));
    }
    Ok(())
}

fn validate_model_price(price: &ModelPriceUpsert) -> Result<(), StoreError> {
    if price.provider_id.trim().is_empty() {
        return Err(StoreError::Invalid(
            "provider_id must not be empty".to_owned(),
        ));
    }
    if price.model.trim().is_empty() {
        return Err(StoreError::Invalid("model must not be empty".to_owned()));
    }
    for (name, value) in [
        ("input_micros_per_million", price.input_micros_per_million),
        ("output_micros_per_million", price.output_micros_per_million),
        (
            "cache_read_micros_per_million",
            price.cache_read_micros_per_million,
        ),
        (
            "cache_creation_micros_per_million",
            price.cache_creation_micros_per_million,
        ),
    ] {
        if value < 0 {
            return Err(StoreError::Invalid(format!(
                "{name} must be zero or greater"
            )));
        }
    }
    Ok(())
}

/// Entry recorded in the usage ledger for a terminal model attempt.
#[derive(Debug, Clone, Copy)]
pub(crate) struct UsageLedgerEntry<'a> {
    pub(crate) workspace_id: &'a str,
    pub(crate) session_id: &'a str,
    pub(crate) attempt_id: &'a str,
    pub(crate) provider_id: &'a str,
    pub(crate) model: &'a str,
    pub(crate) usage: TokenUsage,
}

/// Records terminal attempt usage inside the caller's transaction.
///
/// Cost is priced from `model_prices` (zero when unpriced). The unique
/// `attempt_id` constraint makes repeated commits of the same attempt a no-op.
pub(crate) async fn record_usage_tx(
    tx: &mut Transaction<'_, Postgres>,
    entry: UsageLedgerEntry<'_>,
) -> Result<(), StoreError> {
    let rates = sqlx::query_as::<_, ModelPriceRatesRow>(
        "SELECT input_micros_per_million, output_micros_per_million, \
                cache_read_micros_per_million, cache_creation_micros_per_million \
         FROM model_prices \
         WHERE workspace_id = $1 AND provider_id = $2 AND model = $3",
    )
    .bind(entry.workspace_id)
    .bind(entry.provider_id)
    .bind(entry.model)
    .fetch_optional(&mut **tx)
    .await?;
    let cost_micros = compute_cost_micros(entry.usage, rates.map(ModelRates::from));
    sqlx::query(
        "INSERT INTO usage_ledger \
         (workspace_id, session_id, attempt_id, provider_id, model, input_tokens, \
          output_tokens, cache_read_input_tokens, cache_creation_input_tokens, cost_micros) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) \
         ON CONFLICT (attempt_id) DO NOTHING",
    )
    .bind(entry.workspace_id)
    .bind(entry.session_id)
    .bind(entry.attempt_id)
    .bind(entry.provider_id)
    .bind(entry.model)
    .bind(entry.usage.input_tokens)
    .bind(entry.usage.output_tokens)
    .bind(entry.usage.cache_read_input_tokens)
    .bind(entry.usage.cache_creation_input_tokens)
    .bind(cost_micros)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

impl Store {
    /// Lists model prices for one workspace ordered by provider and model.
    pub async fn list_model_prices(
        &self,
        workspace_id: &str,
    ) -> Result<Vec<ModelPrice>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, ModelPrice>(
            "SELECT provider_id, model, input_micros_per_million, output_micros_per_million, \
                    cache_read_micros_per_million, cache_creation_micros_per_million, updated_at \
             FROM model_prices WHERE workspace_id = $1 \
             ORDER BY provider_id ASC, model ASC",
        )
        .bind(workspace_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Loads one workspace model price.
    pub async fn get_model_price(
        &self,
        workspace_id: &str,
        provider_id: &str,
        model: &str,
    ) -> Result<Option<ModelPrice>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, ModelPrice>(
            "SELECT provider_id, model, input_micros_per_million, output_micros_per_million, \
                    cache_read_micros_per_million, cache_creation_micros_per_million, updated_at \
             FROM model_prices WHERE workspace_id = $1 AND provider_id = $2 AND model = $3",
        )
        .bind(workspace_id)
        .bind(provider_id)
        .bind(model)
        .fetch_optional(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Inserts or updates a workspace model price.
    pub async fn upsert_model_price(
        &self,
        workspace_id: &str,
        price: &ModelPriceUpsert,
        actor: &str,
    ) -> Result<ModelPrice, StoreError> {
        validate_model_price(price)?;
        let resource_id = format!("{}/{}", price.provider_id, price.model);
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let row = sqlx::query_as::<_, ModelPrice>(
            "INSERT INTO model_prices \
             (workspace_id, provider_id, model, input_micros_per_million, output_micros_per_million, \
              cache_read_micros_per_million, cache_creation_micros_per_million, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, now()) \
             ON CONFLICT (workspace_id, provider_id, model) DO UPDATE SET \
                input_micros_per_million = EXCLUDED.input_micros_per_million, \
                output_micros_per_million = EXCLUDED.output_micros_per_million, \
                cache_read_micros_per_million = EXCLUDED.cache_read_micros_per_million, \
                cache_creation_micros_per_million = EXCLUDED.cache_creation_micros_per_million, \
                updated_at = now() \
             RETURNING provider_id, model, input_micros_per_million, output_micros_per_million, \
                       cache_read_micros_per_million, cache_creation_micros_per_million, updated_at",
        )
        .bind(workspace_id)
        .bind(&price.provider_id)
        .bind(&price.model)
        .bind(price.input_micros_per_million)
        .bind(price.output_micros_per_million)
        .bind(price.cache_read_micros_per_million)
        .bind(price.cache_creation_micros_per_million)
        .fetch_one(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "model_price.upsert",
            Some("model_price"),
            Some(&resource_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Deletes a workspace model price. Returns `false` when absent.
    pub async fn delete_model_price(
        &self,
        workspace_id: &str,
        provider_id: &str,
        model: &str,
        actor: &str,
    ) -> Result<bool, StoreError> {
        let resource_id = format!("{provider_id}/{model}");
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let result = sqlx::query(
            "DELETE FROM model_prices \
             WHERE workspace_id = $1 AND provider_id = $2 AND model = $3",
        )
        .bind(workspace_id)
        .bind(provider_id)
        .bind(model)
        .execute(&mut *tx)
        .await?;
        let deleted = result.rows_affected() == 1;
        if deleted {
            self.append_audit(
                &mut tx,
                workspace_id,
                actor,
                "model_price.delete",
                Some("model_price"),
                Some(&resource_id),
                "success",
                None,
            )
            .await?;
        }
        tx.commit().await?;
        Ok(deleted)
    }

    /// Aggregates usage and cost for a workspace over an optional `[from, to)`
    /// window, including model, session, and UTC-day breakdowns.
    pub async fn usage_cost_report(
        &self,
        workspace_id: &str,
        from: Option<OffsetDateTime>,
        to: Option<OffsetDateTime>,
    ) -> Result<UsageReport, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let totals = sqlx::query_as::<_, UsageTotals>(
            "SELECT COUNT(*)::bigint AS requests, \
                    COALESCE(SUM(input_tokens), 0)::bigint AS input_tokens, \
                    COALESCE(SUM(output_tokens), 0)::bigint AS output_tokens, \
                    COALESCE(SUM(cache_read_input_tokens), 0)::bigint AS cache_read_input_tokens, \
                    COALESCE(SUM(cache_creation_input_tokens), 0)::bigint AS cache_creation_input_tokens, \
                    COALESCE(SUM(cost_micros), 0)::bigint AS cost_micros \
             FROM usage_ledger \
             WHERE workspace_id = $1 \
               AND ($2::timestamptz IS NULL OR recorded_at >= $2) \
               AND ($3::timestamptz IS NULL OR recorded_at < $3)",
        )
        .bind(workspace_id)
        .bind(from)
        .bind(to)
        .fetch_one(&mut *conn)
        .await?;

        let by_model = sqlx::query_as::<_, ModelUsageRaw>(
            "SELECT provider_id, model, \
                    COUNT(*)::bigint AS requests, \
                    COALESCE(SUM(input_tokens), 0)::bigint AS input_tokens, \
                    COALESCE(SUM(output_tokens), 0)::bigint AS output_tokens, \
                    COALESCE(SUM(cache_read_input_tokens), 0)::bigint AS cache_read_input_tokens, \
                    COALESCE(SUM(cache_creation_input_tokens), 0)::bigint AS cache_creation_input_tokens, \
                    COALESCE(SUM(cost_micros), 0)::bigint AS cost_micros \
             FROM usage_ledger \
             WHERE workspace_id = $1 \
               AND ($2::timestamptz IS NULL OR recorded_at >= $2) \
               AND ($3::timestamptz IS NULL OR recorded_at < $3) \
             GROUP BY provider_id, model \
             ORDER BY cost_micros DESC, provider_id ASC, model ASC",
        )
        .bind(workspace_id)
        .bind(from)
        .bind(to)
        .fetch_all(&mut *conn)
        .await?
        .into_iter()
        .map(ModelUsageRaw::into_row)
        .collect();

        let by_session = sqlx::query_as::<_, SessionUsageRaw>(
            "SELECT session_id, \
                    COUNT(*)::bigint AS requests, \
                    COALESCE(SUM(input_tokens), 0)::bigint AS input_tokens, \
                    COALESCE(SUM(output_tokens), 0)::bigint AS output_tokens, \
                    COALESCE(SUM(cache_read_input_tokens), 0)::bigint AS cache_read_input_tokens, \
                    COALESCE(SUM(cache_creation_input_tokens), 0)::bigint AS cache_creation_input_tokens, \
                    COALESCE(SUM(cost_micros), 0)::bigint AS cost_micros \
             FROM usage_ledger \
             WHERE workspace_id = $1 \
               AND ($2::timestamptz IS NULL OR recorded_at >= $2) \
               AND ($3::timestamptz IS NULL OR recorded_at < $3) \
             GROUP BY session_id \
             ORDER BY cost_micros DESC, session_id ASC",
        )
        .bind(workspace_id)
        .bind(from)
        .bind(to)
        .fetch_all(&mut *conn)
        .await?
        .into_iter()
        .map(SessionUsageRaw::into_row)
        .collect();

        let by_day = sqlx::query_as::<_, DailyUsageRaw>(
            "SELECT to_char(recorded_at AT TIME ZONE 'UTC', 'YYYY-MM-DD') AS day, \
                    COUNT(*)::bigint AS requests, \
                    COALESCE(SUM(input_tokens), 0)::bigint AS input_tokens, \
                    COALESCE(SUM(output_tokens), 0)::bigint AS output_tokens, \
                    COALESCE(SUM(cache_read_input_tokens), 0)::bigint AS cache_read_input_tokens, \
                    COALESCE(SUM(cache_creation_input_tokens), 0)::bigint AS cache_creation_input_tokens, \
                    COALESCE(SUM(cost_micros), 0)::bigint AS cost_micros \
             FROM usage_ledger \
             WHERE workspace_id = $1 \
               AND ($2::timestamptz IS NULL OR recorded_at >= $2) \
               AND ($3::timestamptz IS NULL OR recorded_at < $3) \
             GROUP BY day \
             ORDER BY day ASC",
        )
        .bind(workspace_id)
        .bind(from)
        .bind(to)
        .fetch_all(&mut *conn)
        .await?
        .into_iter()
        .map(DailyUsageRaw::into_row)
        .collect();

        Ok(UsageReport {
            totals,
            by_model,
            by_session,
            by_day,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_flat_and_nested_cache_creation_usage() {
        let flat = TokenUsage::from_json(&json!({
            "input_tokens": 10,
            "output_tokens": 4,
            "cache_read_input_tokens": 2,
            "cache_creation_input_tokens": 3
        }));
        assert_eq!(
            flat,
            TokenUsage {
                input_tokens: 10,
                output_tokens: 4,
                cache_read_input_tokens: 2,
                cache_creation_input_tokens: 3,
            }
        );
        assert_eq!(flat.total(), 19);

        let nested = TokenUsage::from_json(&json!({
            "input_tokens": 1,
            "output_tokens": 2,
            "cache_read_input_tokens": 3,
            "cache_creation": {
                "ephemeral_5m_input_tokens": 4,
                "ephemeral_1h_input_tokens": 5
            }
        }));
        assert_eq!(nested.cache_creation_input_tokens, 9);

        let negative = TokenUsage::from_json(&json!({ "input_tokens": -5 }));
        assert_eq!(negative, TokenUsage::default());
    }

    #[test]
    fn computes_integer_micros_cost_with_rounding_half_up() {
        let usage = TokenUsage {
            input_tokens: 1000,
            output_tokens: 500,
            cache_read_input_tokens: 200,
            cache_creation_input_tokens: 100,
        };
        let rates = ModelRates {
            input_micros_per_million: 1_000_000,
            output_micros_per_million: 2_000_000,
            cache_read_micros_per_million: 100_000,
            cache_creation_micros_per_million: 1_250_000,
        };
        // 1000*1 + 500*2 + 200*0.1 + 100*1.25 = 2145 micros.
        assert_eq!(compute_cost_micros(usage, Some(rates)), 2145);
        assert_eq!(compute_cost_micros(usage, None), 0);

        let half = TokenUsage {
            input_tokens: 1,
            ..Default::default()
        };
        let half_rate = ModelRates {
            input_micros_per_million: 500_000,
            ..Default::default()
        };
        assert_eq!(compute_cost_micros(half, Some(half_rate)), 1);
        assert_eq!(compute_cost_micros(half, Some(ModelRates::default())), 0);
    }

    #[test]
    fn validates_limits_and_price_inputs() {
        assert!(validate_limits(&WorkspaceLimitsUpdate::default()).is_ok());
        assert!(
            validate_limits(&WorkspaceLimitsUpdate {
                requests_per_minute: Some(-1),
                ..Default::default()
            })
            .is_err()
        );
        let mut price = ModelPriceUpsert {
            provider_id: "p".to_owned(),
            model: "m".to_owned(),
            input_micros_per_million: 1,
            output_micros_per_million: 0,
            cache_read_micros_per_million: 0,
            cache_creation_micros_per_million: 0,
        };
        assert!(validate_model_price(&price).is_ok());
        price.model.clear();
        assert!(validate_model_price(&price).is_err());
    }

    #[test]
    fn budget_exceeded_compares_against_configured_budget() {
        assert!(
            !TokenBudgetStatus {
                monthly_token_budget: None,
                tokens_used: 100,
            }
            .exceeded()
        );
        assert!(
            TokenBudgetStatus {
                monthly_token_budget: Some(100),
                tokens_used: 100,
            }
            .exceeded()
        );
        assert!(
            !TokenBudgetStatus {
                monthly_token_budget: Some(101),
                tokens_used: 100,
            }
            .exceeded()
        );
    }
}
