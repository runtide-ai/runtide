// SPDX-License-Identifier: Apache-2.0

//! Validation for workspace operational limit replacements and model price
//! inputs.

use super::{ModelPriceUpsert, WorkspaceLimitsUpdate};
use crate::StoreError;

pub(crate) fn validate_limits(update: &WorkspaceLimitsUpdate) -> Result<(), StoreError> {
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
    if update.max_active_workers.is_some_and(|value| value < 0) {
        return Err(StoreError::Invalid(
            "max_active_workers must be zero or greater".to_owned(),
        ));
    }
    Ok(())
}

pub(crate) fn validate_model_price(price: &ModelPriceUpsert) -> Result<(), StoreError> {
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
