// SPDX-License-Identifier: Apache-2.0

//! Synthetic usage-ledger writes committed with harness outcome evaluation (ADR 0047).

use serde_json::Value;
use sqlx::{Postgres, Transaction};

use super::HarnessLease;
use crate::StoreError;
use crate::usage::{TokenUsage, UsageLedgerEntry};

/// One synthetic usage-ledger entry recorded atomically with a harness commit.
///
/// Used by outcome judge calls, which have no `harness_model_attempts` row: the deterministic
/// `attempt_id` makes repeated commits of the same evaluation cycle idempotent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HarnessUsageWrite {
    /// Synthetic attempt key (unique in `usage_ledger.attempt_id`).
    pub attempt_id: String,
    /// Provider that served the auxiliary model request.
    pub provider_id: String,
    /// Wire model id used for the auxiliary request.
    pub model: String,
    /// Flat token usage JSON (`input_tokens`, `output_tokens`, cache counters).
    pub usage: Value,
}

pub(crate) async fn record_usage_ledger_tx(
    tx: &mut Transaction<'_, Postgres>,
    lease: &HarnessLease,
    entries: &[HarnessUsageWrite],
) -> Result<(), StoreError> {
    for entry in entries {
        crate::usage::record_usage_tx(
            tx,
            UsageLedgerEntry {
                workspace_id: &lease.workspace_id,
                session_id: &lease.session_id,
                attempt_id: &entry.attempt_id,
                provider_id: &entry.provider_id,
                model: &entry.model,
                usage: TokenUsage::from_json(&entry.usage),
            },
        )
        .await?;
    }
    Ok(())
}
