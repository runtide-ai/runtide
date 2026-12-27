// SPDX-License-Identifier: Apache-2.0

//! Non-transactional usage-ledger writes for single-attempt endpoints and
//! batched in-transaction attempt writes.

use sqlx::{FromRow, Postgres, Transaction};

use super::{ModelRates, TokenUsage, compute_cost_micros};
use crate::{Store, StoreError};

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

/// One terminal attempt entry in a batched usage-ledger write.
#[derive(Debug, Clone, Copy)]
pub(crate) struct UsageLedgerBatchEntry<'a> {
    pub(crate) session_id: &'a str,
    pub(crate) attempt_id: &'a str,
    pub(crate) provider_id: &'a str,
    pub(crate) model: &'a str,
    pub(crate) usage: TokenUsage,
}

#[derive(FromRow)]
struct ModelPriceLookupRow {
    provider_id: String,
    model: String,
    input_micros_per_million: i64,
    output_micros_per_million: i64,
    cache_read_micros_per_million: i64,
    cache_creation_micros_per_million: i64,
}

impl ModelPriceLookupRow {
    fn rates(&self) -> ModelRates {
        ModelRates {
            input_micros_per_million: self.input_micros_per_million,
            output_micros_per_million: self.output_micros_per_million,
            cache_read_micros_per_million: self.cache_read_micros_per_million,
            cache_creation_micros_per_million: self.cache_creation_micros_per_million,
        }
    }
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

/// Records terminal attempt usage in one batched insert inside the caller's
/// transaction. Entries are priced from `model_prices`; duplicate `attempt_id`
/// rows are ignored in input order, matching per-entry writes.
pub(crate) async fn record_usage_batch_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    entries: &[UsageLedgerBatchEntry<'_>],
) -> Result<(), StoreError> {
    if entries.is_empty() {
        return Ok(());
    }
    let provider_ids: Vec<&str> = entries.iter().map(|entry| entry.provider_id).collect();
    let models: Vec<&str> = entries.iter().map(|entry| entry.model).collect();
    let prices: Vec<ModelPriceLookupRow> = sqlx::query_as(
        "SELECT DISTINCT p.provider_id, p.model, p.input_micros_per_million, \
                p.output_micros_per_million, p.cache_read_micros_per_million, \
                p.cache_creation_micros_per_million \
         FROM model_prices p \
         JOIN UNNEST($2::text[], $3::text[]) AS req(provider_id, model) \
           ON p.provider_id = req.provider_id AND p.model = req.model \
         WHERE p.workspace_id = $1",
    )
    .bind(workspace_id)
    .bind(&provider_ids)
    .bind(&models)
    .fetch_all(&mut **tx)
    .await?;
    let session_ids: Vec<&str> = entries.iter().map(|entry| entry.session_id).collect();
    let attempt_ids: Vec<&str> = entries.iter().map(|entry| entry.attempt_id).collect();
    let input_tokens: Vec<i64> = entries
        .iter()
        .map(|entry| entry.usage.input_tokens)
        .collect();
    let output_tokens: Vec<i64> = entries
        .iter()
        .map(|entry| entry.usage.output_tokens)
        .collect();
    let cache_read: Vec<i64> = entries
        .iter()
        .map(|entry| entry.usage.cache_read_input_tokens)
        .collect();
    let cache_creation: Vec<i64> = entries
        .iter()
        .map(|entry| entry.usage.cache_creation_input_tokens)
        .collect();
    let costs: Vec<i64> = entries
        .iter()
        .map(|entry| {
            let rates = prices
                .iter()
                .find(|row| row.provider_id == entry.provider_id && row.model == entry.model)
                .map(ModelPriceLookupRow::rates);
            compute_cost_micros(entry.usage, rates)
        })
        .collect();
    sqlx::query(
        "INSERT INTO usage_ledger \
         (workspace_id, session_id, attempt_id, provider_id, model, input_tokens, \
          output_tokens, cache_read_input_tokens, cache_creation_input_tokens, cost_micros) \
         SELECT $1, session_id, attempt_id, provider_id, model, input_tokens, output_tokens, \
                cache_read_input_tokens, cache_creation_input_tokens, cost_micros \
         FROM UNNEST($2::text[], $3::text[], $4::text[], $5::text[], $6::bigint[], \
                     $7::bigint[], $8::bigint[], $9::bigint[], $10::bigint[]) \
           AS u(session_id, attempt_id, provider_id, model, input_tokens, output_tokens, \
                cache_read_input_tokens, cache_creation_input_tokens, cost_micros) \
         ON CONFLICT (attempt_id) DO NOTHING",
    )
    .bind(workspace_id)
    .bind(&session_ids)
    .bind(&attempt_ids)
    .bind(&provider_ids)
    .bind(&models)
    .bind(&input_tokens)
    .bind(&output_tokens)
    .bind(&cache_read)
    .bind(&cache_creation)
    .bind(&costs)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

impl Store {
    /// Records terminal attempt usage for `workspace_id` outside a caller transaction.
    ///
    /// Cost is priced from `model_prices` (zero when unpriced). The unique
    /// `attempt_id` constraint makes repeated writes of the same attempt a no-op.
    pub async fn record_usage(
        &self,
        workspace_id: &str,
        session_id: &str,
        attempt_id: &str,
        provider_id: &str,
        model: &str,
        usage: TokenUsage,
    ) -> Result<(), StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        record_usage_tx(
            &mut tx,
            UsageLedgerEntry {
                workspace_id,
                session_id,
                attempt_id,
                provider_id,
                model,
                usage,
            },
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }
}
