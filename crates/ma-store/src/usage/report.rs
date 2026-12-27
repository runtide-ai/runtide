// SPDX-License-Identifier: Apache-2.0

//! Usage and cost report types plus single-pass aggregation over `usage_ledger`.

use sqlx::FromRow;
use time::OffsetDateTime;

use crate::{Store, StoreError};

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

/// Maximum number of highest-cost session rows returned in [`UsageReport::by_session`].
pub const USAGE_REPORT_SESSION_LIMIT: i64 = 100;

/// Aggregated usage and cost report for one workspace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsageReport {
    /// Totals across the selected window.
    pub totals: UsageTotals,
    /// Totals grouped by provider and model.
    pub by_model: Vec<ModelUsageRow>,
    /// Highest-cost sessions, ordered by cost descending then session id; bounded by
    /// [`USAGE_REPORT_SESSION_LIMIT`].
    pub by_session: Vec<SessionUsageRow>,
    /// Totals grouped by UTC day.
    pub by_day: Vec<DailyUsageRow>,
}

#[derive(FromRow)]
struct UsageReportRow {
    kind: String,
    provider_id: Option<String>,
    model: Option<String>,
    session_id: Option<String>,
    day: Option<String>,
    requests: i64,
    input_tokens: i64,
    output_tokens: i64,
    cache_read_input_tokens: i64,
    cache_creation_input_tokens: i64,
    cost_micros: i64,
}

impl Store {
    /// Aggregates usage and cost for a workspace over an optional `[from, to)`
    /// window, including model, session, and UTC-day breakdowns.
    pub async fn usage_cost_report(
        &self,
        workspace_id: &str,
        from: Option<OffsetDateTime>,
        to: Option<OffsetDateTime>,
    ) -> Result<UsageReport, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let rows = sqlx::query_as::<_, UsageReportRow>(
            "WITH grouped AS ( \
                 SELECT CASE \
                            WHEN GROUPING(session_id) = 0 THEN 'session' \
                            WHEN GROUPING(provider_id) = 0 THEN 'model' \
                            WHEN GROUPING(day) = 0 THEN 'day' \
                            ELSE 'total' \
                        END AS kind, \
                        provider_id, model, session_id, day, \
                        COUNT(*)::bigint AS requests, \
                        COALESCE(SUM(input_tokens), 0)::bigint AS input_tokens, \
                        COALESCE(SUM(output_tokens), 0)::bigint AS output_tokens, \
                        COALESCE(SUM(cache_read_input_tokens), 0)::bigint AS cache_read_input_tokens, \
                        COALESCE(SUM(cache_creation_input_tokens), 0)::bigint AS cache_creation_input_tokens, \
                        COALESCE(SUM(cost_micros), 0)::bigint AS cost_micros \
                 FROM ( \
                     SELECT provider_id, model, session_id, \
                            to_char(recorded_at AT TIME ZONE 'UTC', 'YYYY-MM-DD') AS day, \
                            input_tokens, output_tokens, cache_read_input_tokens, \
                            cache_creation_input_tokens, cost_micros \
                     FROM usage_ledger \
                     WHERE workspace_id = $1 \
                       AND ($2::timestamptz IS NULL OR recorded_at >= $2) \
                       AND ($3::timestamptz IS NULL OR recorded_at < $3) \
                 ) filtered \
                 GROUP BY GROUPING SETS ((provider_id, model), (session_id), (day), ()) \
             ), \
             bounded_sessions AS ( \
                 SELECT kind, provider_id, model, session_id, day, requests, input_tokens, \
                        output_tokens, cache_read_input_tokens, cache_creation_input_tokens, \
                        cost_micros \
                 FROM grouped \
                 WHERE kind = 'session' \
                 ORDER BY cost_micros DESC, session_id ASC \
                 LIMIT $4 \
             ), \
             report AS ( \
                 SELECT kind, provider_id, model, session_id, day, requests, input_tokens, \
                        output_tokens, cache_read_input_tokens, cache_creation_input_tokens, \
                        cost_micros \
                 FROM bounded_sessions \
                 UNION ALL \
                 SELECT kind, provider_id, model, session_id, day, requests, input_tokens, \
                        output_tokens, cache_read_input_tokens, cache_creation_input_tokens, \
                        cost_micros \
                 FROM grouped \
                 WHERE kind <> 'session' \
             ) \
             SELECT kind, provider_id, model, session_id, day, requests, input_tokens, \
                    output_tokens, cache_read_input_tokens, cache_creation_input_tokens, \
                    cost_micros \
             FROM report \
             ORDER BY CASE kind WHEN 'total' THEN 0 WHEN 'model' THEN 1 \
                                WHEN 'session' THEN 2 ELSE 3 END, \
                      CASE WHEN kind IN ('model', 'session') THEN cost_micros END DESC NULLS LAST, \
                      CASE WHEN kind = 'model' THEN provider_id END ASC NULLS LAST, \
                      CASE WHEN kind = 'model' THEN model END ASC NULLS LAST, \
                      CASE WHEN kind = 'session' THEN session_id END ASC NULLS LAST, \
                      CASE WHEN kind = 'day' THEN day END ASC NULLS LAST",
        )
        .bind(workspace_id)
        .bind(from)
        .bind(to)
        .bind(USAGE_REPORT_SESSION_LIMIT)
        .fetch_all(&mut *conn)
        .await?;

        let mut totals = UsageTotals::default();
        let mut by_model = Vec::new();
        let mut by_session = Vec::new();
        let mut by_day = Vec::new();
        for row in rows {
            let UsageReportRow {
                kind,
                provider_id,
                model,
                session_id,
                day,
                requests,
                input_tokens,
                output_tokens,
                cache_read_input_tokens,
                cache_creation_input_tokens,
                cost_micros,
            } = row;
            let row_totals = UsageTotals {
                requests,
                input_tokens,
                output_tokens,
                cache_read_input_tokens,
                cache_creation_input_tokens,
                cost_micros,
            };
            match (kind.as_str(), provider_id, model, session_id, day) {
                ("total", _, _, _, _) => totals = row_totals,
                ("model", Some(provider_id), Some(model), _, _) => {
                    by_model.push(ModelUsageRow {
                        provider_id,
                        model,
                        totals: row_totals,
                    });
                }
                ("session", _, _, Some(session_id), _) => {
                    by_session.push(SessionUsageRow {
                        session_id,
                        totals: row_totals,
                    });
                }
                ("day", _, _, _, Some(date)) => {
                    by_day.push(DailyUsageRow {
                        date,
                        totals: row_totals,
                    });
                }
                _ => {}
            }
        }
        Ok(UsageReport {
            totals,
            by_model,
            by_session,
            by_day,
        })
    }
}
