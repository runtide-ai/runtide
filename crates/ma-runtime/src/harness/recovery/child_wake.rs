// SPDX-License-Identifier: Apache-2.0

//! Bounded wake retries for active child harness runs during parent recovery.

use ma_store::harness::HarnessLease;

use super::super::{HarnessError, HarnessRuntime};

/// Attempts per active child run before parent recovery fails and re-leases.
pub(super) const CHILD_RUN_WAKE_ATTEMPTS: usize = 3;

impl HarnessRuntime {
    /// Makes active child runs claimable before the parent parks on them.
    ///
    /// The wake is an idempotent update, so transient failures are retried a
    /// bounded number of times and logged. A child that still cannot be woken
    /// fails this recovery pass with the store error instead of parking the
    /// parent on a child that will never be claimed; the lease then expires
    /// and recovery re-enters.
    pub(super) async fn ensure_child_runs_runnable(
        &self,
        lease: &HarnessLease,
        child_ids: &[String],
    ) -> Result<(), HarnessError> {
        for child_id in child_ids {
            let mut last_error = None;
            for attempt in 1..=CHILD_RUN_WAKE_ATTEMPTS {
                match self
                    .store
                    .ensure_child_run_runnable(&lease.workspace_id, &lease.session_id, child_id)
                    .await
                {
                    Ok(()) => {
                        last_error = None;
                        break;
                    }
                    Err(error) => {
                        tracing::warn!(
                            workspace_id = %lease.workspace_id,
                            session_id = %lease.session_id,
                            child_thread_id = %child_id,
                            attempt,
                            max_attempts = CHILD_RUN_WAKE_ATTEMPTS,
                            error = %error,
                            "failed to wake child harness run"
                        );
                        last_error = Some(error);
                    }
                }
            }
            if let Some(error) = last_error {
                return Err(error.into());
            }
        }
        Ok(())
    }
}
