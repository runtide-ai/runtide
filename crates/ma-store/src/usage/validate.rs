// SPDX-License-Identifier: Apache-2.0

//! Validation for workspace operational limit replacements.

use super::WorkspaceLimitsUpdate;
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
