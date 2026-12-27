// SPDX-License-Identifier: Apache-2.0

//! Policy fact loading and pure evaluation shared by the point gate, share
//! capability projection, and the Dream creator re-check.

use ma_domain::authorization::{
    Action, AuthorizationContext, AuthorizationExplanation, AuthorizationFacts,
    AuthorizationRequest, BuiltinPolicyProvider, CreatorFacts, IsolationProfile, PolicyProvider,
    ResourceDescriptor, ResourceGrant, Subject, SubjectContext,
};
use sqlx::{PgConnection, Postgres, Transaction};
use time::OffsetDateTime;

use super::grant_activity::{
    ActiveGrant, load_active_grants, load_matching_active_grants, transaction_now,
};
use super::resource_authorization::{GateAction, GrantSelection, PointGateConfig};
use crate::StoreError;
use crate::resource_access::{
    ResourceAccess, load_principal_activity_facts, load_resource_attribution, parse_timestamp,
};

/// Loaded point authorization facts before policy evaluation.
pub(crate) struct LoadedPointFacts {
    /// Canonical owner, or `None` for owner-null resources.
    pub(crate) owner: Option<Subject>,
    /// Active grants selected by the gate configuration.
    pub(crate) grants: Vec<ActiveGrant>,
    /// Recorded creator facts, when requested.
    pub(crate) recorded_creator: Option<CreatorFacts>,
    /// Transaction-scoped evaluation instant.
    pub(crate) now: OffsetDateTime,
    /// Action resolved from ownership state.
    pub(crate) action: Action,
    /// Evaluation instant formatted for the policy provider.
    pub(crate) facts_now: String,
}

/// Loads owner, creator, active grants, and the transaction clock for one gate.
pub(crate) async fn load_point_facts_tx(
    tx: &mut Transaction<'_, Postgres>,
    access: &ResourceAccess<'_>,
    config: PointGateConfig<'_>,
) -> Result<LoadedPointFacts, StoreError> {
    let workspace_id = access.subject.workspace_id.as_str();
    if !config.load_owner {
        let action = match config.action {
            GateAction::Fixed(action) => action,
            GateAction::ShareIfOwnedElseView => Action::View,
        };
        return Ok(LoadedPointFacts {
            owner: None,
            grants: Vec::new(),
            recorded_creator: None,
            now: OffsetDateTime::UNIX_EPOCH,
            action,
            facts_now: String::new(),
        });
    }
    let attribution = load_resource_attribution(
        tx,
        workspace_id,
        config.resource_type,
        config.resource_id,
        config.lock_resource,
    )
    .await?
    .ok_or(StoreError::NotFound)?;
    let now = transaction_now(tx).await?;
    let grants = match config.grant_selection {
        GrantSelection::MatchingSubjects => {
            load_matching_active_grants(
                tx,
                workspace_id,
                config.resource_type,
                config.resource_id,
                &access.subject.effective_subjects,
            )
            .await?
        }
        GrantSelection::AllActive => {
            load_active_grants(tx, workspace_id, config.resource_type, config.resource_id).await?
        }
    };
    let recorded_creator = if config.load_creator {
        load_creator_facts(
            tx,
            workspace_id,
            attribution.created_by_principal_id.as_deref(),
        )
        .await?
    } else {
        None
    };
    let action = match config.action {
        GateAction::Fixed(action) => action,
        GateAction::ShareIfOwnedElseView if attribution.owner.is_some() => Action::Share,
        GateAction::ShareIfOwnedElseView => Action::View,
    };
    Ok(LoadedPointFacts {
        owner: attribution.owner,
        grants,
        recorded_creator,
        now,
        action,
        facts_now: parse_timestamp(now),
    })
}

/// Loads recorded-creator activity facts for claim eligibility.
pub(crate) async fn load_creator_facts(
    conn: &mut PgConnection,
    workspace_id: &str,
    created_by_principal_id: Option<&str>,
) -> Result<Option<CreatorFacts>, StoreError> {
    let Some(principal_id) = created_by_principal_id else {
        return Ok(None);
    };
    let active = load_principal_activity_facts(conn, workspace_id, principal_id)
        .await?
        .is_some_and(|facts| facts.is_active_grantee());
    Ok(Some(CreatorFacts {
        principal_id: principal_id.to_owned(),
        active,
    }))
}

/// Evaluates one action through the built-in policy provider.
#[allow(clippy::too_many_arguments)]
pub(crate) fn explain_resource_action(
    profile: IsolationProfile,
    subject: &SubjectContext,
    context: &AuthorizationContext,
    descriptor: &ResourceDescriptor,
    action: Action,
    grants: &[ResourceGrant],
    recorded_creator: Option<CreatorFacts>,
    now: &str,
) -> AuthorizationExplanation {
    let provider = BuiltinPolicyProvider::for_profile(profile);
    let request = AuthorizationRequest {
        subject: subject.clone(),
        resource: descriptor.clone(),
        action,
        context: context.clone(),
    };
    let facts = AuthorizationFacts {
        profile,
        workspace_archived: false,
        matching_grants: grants.to_vec(),
        recorded_creator,
        now: now.to_owned(),
    };
    provider.explain(&request, &facts)
}
