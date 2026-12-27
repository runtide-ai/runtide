// SPDX-License-Identifier: Apache-2.0

//! Model price persistence and integer micro-USD cost computation.

use sqlx::FromRow;
use time::OffsetDateTime;

use super::{TokenUsage, validate_model_price};
use crate::{Store, StoreError};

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
}
