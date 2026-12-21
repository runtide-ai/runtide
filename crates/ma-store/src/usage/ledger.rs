// SPDX-License-Identifier: Apache-2.0

//! Non-transactional usage-ledger writes for single-attempt endpoints.

use super::{TokenUsage, UsageLedgerEntry, record_usage_tx};
use crate::{Store, StoreError};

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
