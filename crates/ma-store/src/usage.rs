// SPDX-License-Identifier: Apache-2.0

//! Workspace limits, fixed-window rate limiting, token usage ledger, model
//! pricing, and cost-attribution reports.

mod ledger;
mod limits;
mod pricing;
mod report;
mod tokens;
mod validate;

pub(crate) use ledger::{
    UsageLedgerBatchEntry, UsageLedgerEntry, record_usage_batch_tx, record_usage_tx,
};
pub use limits::{RateLimitDecision, TokenBudgetStatus, WorkspaceLimits, WorkspaceLimitsUpdate};
pub use pricing::{ModelPrice, ModelPriceUpsert, ModelRates, compute_cost_micros};
pub use report::{
    DailyUsageRow, ModelUsageRow, SessionUsageRow, USAGE_REPORT_SESSION_LIMIT, UsageReport,
    UsageTotals,
};
pub use tokens::TokenUsage;
use validate::{validate_limits, validate_model_price};

#[cfg(test)]
mod tests;
