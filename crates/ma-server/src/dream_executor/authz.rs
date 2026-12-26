// SPDX-License-Identifier: Apache-2.0

//! Recorded-creator authorization re-check between lease claim and input reads.

use ma_api::resources::DreamInput;
use ma_domain::authorization::ResourceType;
use ma_store::StoreError;
use ma_store::dream_execution::{DreamCreatorDenial, DreamLease};

use super::{DreamExecutionOutcome, DreamExecutor};
use crate::handlers::dreams::dream_input_references;

/// Where a claimed lease stands after the creator re-check.
pub(super) enum CreatorRecheck {
    /// The recorded creator still authorizes every input; continue execution.
    Proceed,
    /// Execution stopped: the dream failed the re-check or the lease was lost.
    Stopped(DreamExecutionOutcome),
}

/// Resource references captured in a claimed dream lease.
///
/// Unparseable stored inputs yield no references: the prompt builder reports that
/// failure, and no input content is read either way.
fn input_references(lease: &DreamLease) -> Vec<(ResourceType, String)> {
    let Ok(inputs) = serde_json::from_value::<Vec<DreamInput>>(lease.inputs.clone()) else {
        return Vec::new();
    };
    dream_input_references(&inputs)
}

impl DreamExecutor {
    /// Re-checks the dream's recorded creator against every input under the current
    /// isolation profile, before any input content is read, the model is called, or
    /// any output or usage is written.
    ///
    /// A denial fails the dream and writes the mandatory `authorization_revoked`
    /// audit inside the same lease/claim-generation fenced transaction. A lost lease
    /// abandons the execution so a newer claim or a cancellation is never overwritten
    /// and no denial audit is written for it.
    pub(super) async fn recheck_creator_access(
        &self,
        lease: &DreamLease,
    ) -> Result<CreatorRecheck, StoreError> {
        let references = input_references(lease);
        let borrowed: Vec<(ResourceType, &str)> = references
            .iter()
            .map(|(resource_type, id)| (*resource_type, id.as_str()))
            .collect();
        let denial = self
            .store
            .recheck_dream_creator_access(
                &lease.workspace_id,
                lease.created_by_principal_id.as_deref(),
                &borrowed,
                self.isolation.local_profile(),
            )
            .await?;
        let Some(denial) = denial else {
            return Ok(CreatorRecheck::Proceed);
        };
        self.fail_authorization_revoked(lease, &denial).await
    }

    async fn fail_authorization_revoked(
        &self,
        lease: &DreamLease,
        denial: &DreamCreatorDenial,
    ) -> Result<CreatorRecheck, StoreError> {
        match self
            .store
            .fail_dream_authorization_revoked(lease, denial)
            .await
        {
            Ok(()) => {
                tracing::warn!(
                    dream_id = %lease.dream_id,
                    cause = denial.cause.as_str(),
                    "dream creator no longer authorizes the dream inputs"
                );
                Ok(CreatorRecheck::Stopped(DreamExecutionOutcome::Failed))
            }
            Err(StoreError::DreamLeaseLost) => {
                Ok(CreatorRecheck::Stopped(DreamExecutionOutcome::Abandoned))
            }
            Err(error) => Err(error),
        }
    }
}
