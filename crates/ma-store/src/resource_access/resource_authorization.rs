// SPDX-License-Identifier: Apache-2.0

//! Unified point authorization gate for privacy resources.
//!
//! One implementation owns scoped transaction opening, canonical Workspace
//! before resource lock ordering, owner/grant/creator fact loading, policy
//! evaluation, and mandatory visible-deny audit emission. Point resource
//! actions, share/revoke/transfer/claim ownership management, share listing, and
//! the Dream creator re-check share the same fact-loading and decision helpers.
//! Each action family maps denials through its existing wire error contract.

use ma_domain::ErrorCode;
use ma_domain::authorization::{
    AccessScope, Action, AuthorizationDecision, AuthorizationExplanation, BuiltinPolicyProvider,
    CreatorFacts, PolicyProvider, ResourceDescriptor, ResourceGrant, ResourceType,
};
use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;

use super::grant_activity::ActiveGrant;
pub(crate) use super::resource_denial::DenialKind;
use super::resource_denial::denial_error;
use super::resource_policy::{LoadedPointFacts, explain_resource_action, load_point_facts_tx};
use crate::audit::AuthorizationOutcome;
use crate::mutation_guard::{
    ensure_workspace_readable, lock_workspace_archived_share, lock_workspace_for_mutation,
};
use crate::resource_access::ResourceAccess;
use crate::resource_audit::{append_point_allow_audit, append_point_audit};
use crate::resource_gate::{lock_resource_scoped, resource_access_exists};
use crate::{Store, StoreError};

/// Workspace-level check or lock acquired before point facts are loaded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WorkspaceGate {
    /// No Workspace check before fact loading.
    None,
    /// Reject a missing or archived Workspace without locking.
    Readable,
    /// Lock the Workspace row `FOR UPDATE` and reject missing or archived.
    LockForMutation,
}

/// Grant rows loaded into point authorization facts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GrantSelection {
    /// Load only active grants matching the caller's effective subjects.
    MatchingSubjects,
    /// Load every active grant on the resource for management views.
    AllActive,
}

/// Requested action, optionally resolved from ownership state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GateAction {
    /// Evaluate a fixed action.
    Fixed(Action),
    /// Evaluate `share` for owned resources and `view` for owner-null ones.
    ShareIfOwnedElseView,
}

/// Configuration for one point authorization gate evaluation.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PointGateConfig<'a> {
    /// Privacy resource type.
    pub(crate) resource_type: ResourceType,
    /// Privacy resource identifier.
    pub(crate) resource_id: &'a str,
    /// Action to authorize, or ownership-derived action selection.
    pub(crate) action: GateAction,
    /// Workspace check or lock before fact loading.
    pub(crate) workspace_gate: WorkspaceGate,
    /// Lock the resource row `FOR UPDATE` while loading attribution facts.
    pub(crate) lock_resource: bool,
    /// Lock Workspace `FOR SHARE` and the scoped resource row on allow.
    pub(crate) post_lock: bool,
    /// Which active grants are loaded as policy facts.
    pub(crate) grant_selection: GrantSelection,
    /// Load recorded-creator activity facts for claim/capabilities.
    pub(crate) load_creator: bool,
    /// Load owner/creation attribution facts even in `workspace_shared`.
    pub(crate) load_owner: bool,
    /// Wire error family for denials.
    pub(crate) denial: DenialKind,
}

/// Successful point authorization with loaded descriptor and facts.
pub(crate) struct PointAuthorization {
    /// Resource descriptor that was evaluated.
    pub(crate) descriptor: ResourceDescriptor,
    /// Action that was authorized.
    pub(crate) action: Action,
    /// Policy explanation for the requested action.
    pub(crate) explanation: AuthorizationExplanation,
    /// Compiled scope for the requested action.
    pub(crate) scope: AccessScope,
    /// Archived flag read when `lock = true` acquired `workspaces FOR SHARE`.
    pub(crate) workspace_archived: Option<bool>,
    /// Transaction-scoped evaluation instant.
    pub(crate) now: OffsetDateTime,
    /// Loaded active grants selected by the gate configuration.
    pub(crate) grants: Vec<ActiveGrant>,
    /// Recorded creator facts, when requested.
    pub(crate) recorded_creator: Option<CreatorFacts>,
}

/// Low-level point authorization outcome before deny-error mapping.
pub(crate) enum PointAuth {
    /// Access is allowed; the caller must still execute the scoped query.
    Allow(PointAuthorization),
    /// Resource is absent or invisible; return the existing 404.
    NotFound,
    /// Visible resource denied with a 403; any deny audit is already written.
    Denied(StoreError),
}

/// Typed denial carrying the descriptor and explanation used for wire mapping.
pub(crate) struct PointDenial {
    /// Evaluated resource descriptor including owner.
    pub(crate) descriptor: ResourceDescriptor,
    /// Action that was denied.
    pub(crate) action: Action,
    /// Policy explanation for the denial.
    pub(crate) explanation: AuthorizationExplanation,
}

enum PointOutcome {
    Allow(PointAuthorization),
    NotFound,
    Denied(PointDenial),
}

/// An open, workspace-scoped transaction whose point authorization succeeded.
pub(crate) struct AuthorizedPointTx<'a> {
    /// Active Postgres transaction.
    pub(crate) tx: Transaction<'a, Postgres>,
    /// Evaluated point authorization, scope, action, and loaded facts.
    pub(crate) auth: PointAuthorization,
}

impl AuthorizedPointTx<'_> {
    /// Compiled SQL access scope for the authorized action.
    pub(crate) fn scope(&self) -> &AccessScope {
        &self.auth.scope
    }

    /// Workspace archived flag captured during `lock = true` authorization.
    pub(crate) fn workspace_archived(&self) -> Result<bool, StoreError> {
        self.auth.workspace_archived.ok_or(StoreError::NotFound)
    }

    /// Confirms the authorized resource row still exists under the compiled scope.
    pub(crate) async fn ensure_exists(&mut self) -> Result<(), StoreError> {
        if !resource_access_exists(
            &mut self.tx,
            &self.auth.scope,
            &self.auth.descriptor.workspace_id,
            self.auth.descriptor.resource_type,
            &self.auth.descriptor.resource_id,
        )
        .await?
        {
            return Err(StoreError::NotFound);
        }
        Ok(())
    }

    /// Appends the mandatory allow audit row (when applicable) and commits.
    pub(crate) async fn commit_allowed(
        mut self,
        store: &Store,
        access: &ResourceAccess<'_>,
    ) -> Result<(), StoreError> {
        append_point_allow_audit(store, &mut self.tx, access, &self.auth, self.auth.action).await?;
        self.tx.commit().await?;
        Ok(())
    }

    /// Commits a transaction after a mutation wrote its own ownership audit rows.
    pub(crate) async fn commit_mutation(self) -> Result<(), StoreError> {
        self.tx.commit().await?;
        Ok(())
    }

    /// Commits a transaction after a secondary visible-deny audit was appended,
    /// returning the denial error.
    pub(crate) async fn commit_denied(self, error: StoreError) -> StoreError {
        if let Err(commit_error) = self.tx.commit().await {
            return commit_error.into();
        }
        error
    }
}

async fn evaluate_point_tx(
    store: &Store,
    tx: &mut Transaction<'_, Postgres>,
    access: &ResourceAccess<'_>,
    config: PointGateConfig<'_>,
) -> Result<PointOutcome, StoreError> {
    let workspace_id = access.subject.workspace_id.as_str();
    let LoadedPointFacts {
        owner,
        grants,
        recorded_creator,
        now,
        action,
        facts_now,
    } = load_point_facts_tx(tx, access, config).await?;
    let matching_grants: Vec<ResourceGrant> =
        grants.iter().map(ActiveGrant::resource_grant).collect();
    let descriptor = ResourceDescriptor {
        workspace_id: workspace_id.to_owned(),
        resource_type: config.resource_type,
        resource_id: config.resource_id.to_owned(),
        owner,
    };
    let explanation = explain_resource_action(
        access.profile,
        access.subject,
        access.context,
        &descriptor,
        action,
        &matching_grants,
        recorded_creator.clone(),
        &facts_now,
    );
    let provider = BuiltinPolicyProvider::for_profile(access.profile);
    match explanation.decision {
        AuthorizationDecision::Allow => {
            let scope = provider.list_scope(access.subject, config.resource_type, action);
            let workspace_archived = if config.post_lock {
                let archived = lock_workspace_archived_share(tx, workspace_id).await?;
                if !lock_resource_scoped(
                    tx,
                    &scope,
                    workspace_id,
                    config.resource_type,
                    config.resource_id,
                )
                .await?
                {
                    return Ok(PointOutcome::NotFound);
                }
                archived
            } else {
                None
            };
            Ok(PointOutcome::Allow(PointAuthorization {
                descriptor,
                action,
                explanation,
                scope,
                workspace_archived,
                now,
                grants,
                recorded_creator,
            }))
        }
        AuthorizationDecision::Deny => {
            if explanation.visible {
                append_point_audit(
                    store,
                    tx,
                    access,
                    &descriptor,
                    action,
                    &explanation,
                    AuthorizationOutcome::Deny,
                )
                .await?;
            }
            Ok(PointOutcome::Denied(PointDenial {
                descriptor,
                action,
                explanation,
            }))
        }
        AuthorizationDecision::NotFound => Ok(PointOutcome::NotFound),
    }
}

impl Store {
    /// Opens a workspace-scoped transaction and evaluates point authorization
    /// for `(resource_type, resource_id, action)`.
    ///
    /// On a visible deny, commits the deny-audit transaction before returning
    /// `Err(StoreError::Forbidden)`. On `NotFound`, drops and rolls back the
    /// transaction. When `lock` is true, locks `workspaces FOR SHARE` followed
    /// by the scoped resource row `FOR UPDATE`.
    pub(crate) async fn begin_authorized_point(
        &self,
        access: &ResourceAccess<'_>,
        resource_type: ResourceType,
        resource_id: &str,
        action: Action,
        lock: bool,
    ) -> Result<AuthorizedPointTx<'static>, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let tx = self.begin_scoped_tx(workspace_id).await?;
        self.authorize_point_in_tx(tx, access, resource_type, resource_id, action, lock)
            .await
    }

    /// Evaluates point authorization inside an already-open workspace-scoped
    /// transaction, taking ownership so visible denials always commit their
    /// audit row and non-visible denials roll back.
    pub(crate) async fn authorize_point_in_tx(
        &self,
        tx: Transaction<'static, Postgres>,
        access: &ResourceAccess<'_>,
        resource_type: ResourceType,
        resource_id: &str,
        action: Action,
        lock: bool,
    ) -> Result<AuthorizedPointTx<'static>, StoreError> {
        let config = action_point_gate_config(access, resource_type, resource_id, action, lock);
        self.authorize_point_in_tx_with_config(tx, access, config)
            .await
    }

    /// Opens a workspace-scoped transaction and runs a configured point gate,
    /// committing visible-deny audits before returning the denial error.
    pub(crate) async fn begin_authorized_point_operation(
        &self,
        access: &ResourceAccess<'_>,
        config: PointGateConfig<'_>,
    ) -> Result<AuthorizedPointTx<'static>, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let tx = self.begin_scoped_tx(workspace_id).await?;
        self.authorize_point_in_tx_with_config(tx, access, config)
            .await
    }

    /// Evaluates a configured point gate inside an existing transaction.
    pub(crate) async fn authorize_point_in_tx_with_config(
        &self,
        mut tx: Transaction<'static, Postgres>,
        access: &ResourceAccess<'_>,
        config: PointGateConfig<'_>,
    ) -> Result<AuthorizedPointTx<'static>, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        match config.workspace_gate {
            WorkspaceGate::None => {}
            WorkspaceGate::Readable => {
                ensure_workspace_readable(&mut tx, workspace_id).await?;
            }
            WorkspaceGate::LockForMutation => {
                lock_workspace_for_mutation(&mut tx, workspace_id).await?;
            }
        }
        match evaluate_point_tx(self, &mut tx, access, config).await? {
            PointOutcome::Allow(auth) => Ok(AuthorizedPointTx { tx, auth }),
            PointOutcome::NotFound => Err(StoreError::NotFound),
            PointOutcome::Denied(denial) => {
                let error = denial_error(
                    config.denial,
                    &denial.explanation,
                    denial.descriptor.owner.as_ref(),
                    denial.action,
                );
                tx.commit().await?;
                Err(error)
            }
        }
    }

    /// Same as [`Self::begin_authorized_point`] with `lock = true`, also
    /// rejecting archived Workspaces without acquiring `workspaces` twice.
    pub(crate) async fn begin_authorized_point_for_new_work(
        &self,
        access: &ResourceAccess<'_>,
        resource_type: ResourceType,
        resource_id: &str,
        action: Action,
    ) -> Result<AuthorizedPointTx<'static>, StoreError> {
        let gate = self
            .begin_authorized_point(access, resource_type, resource_id, action, true)
            .await?;
        if gate.workspace_archived()? {
            return Err(StoreError::forbidden(
                ErrorCode::WorkspaceArchived,
                "workspace is archived",
            ));
        }
        Ok(gate)
    }
}

/// Evaluates point authorization inside `tx` using Postgres transaction `now()`
/// and writes any mandatory deny audit.
pub(crate) async fn authorize_point_tx(
    store: &Store,
    tx: &mut Transaction<'_, Postgres>,
    access: &ResourceAccess<'_>,
    resource_type: ResourceType,
    resource_id: &str,
    action: Action,
    lock: bool,
) -> Result<PointAuth, StoreError> {
    let config = action_point_gate_config(access, resource_type, resource_id, action, lock);
    match evaluate_point_tx(store, tx, access, config).await? {
        PointOutcome::Allow(auth) => Ok(PointAuth::Allow(auth)),
        PointOutcome::NotFound => Ok(PointAuth::NotFound),
        PointOutcome::Denied(denial) => Ok(PointAuth::Denied(denial_error(
            DenialKind::Action,
            &denial.explanation,
            denial.descriptor.owner.as_ref(),
            denial.action,
        ))),
    }
}

fn action_point_gate_config<'a>(
    access: &ResourceAccess<'_>,
    resource_type: ResourceType,
    resource_id: &'a str,
    action: Action,
    lock: bool,
) -> PointGateConfig<'a> {
    PointGateConfig {
        resource_type,
        resource_id,
        action: GateAction::Fixed(action),
        workspace_gate: WorkspaceGate::None,
        lock_resource: false,
        post_lock: lock,
        grant_selection: GrantSelection::MatchingSubjects,
        load_creator: false,
        load_owner: access.profile.is_owner_scoped(),
        denial: DenialKind::Action,
    }
}
