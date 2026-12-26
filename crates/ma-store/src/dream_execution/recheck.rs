// SPDX-License-Identifier: Apache-2.0

//! Recorded-creator re-check for claimed Dream executions.
//!
//! A Dream runs as background execution, so it can reach resources its creator
//! could no longer read (Confused Deputy). After a lease is claimed and before any
//! input content is read, the executor re-evaluates the Dream's recorded creator
//! against every input under the current isolation profile and current facts. No
//! decision is cached: every claim re-reads principals, memberships, owners, and
//! grants.

use ma_domain::authorization::{
    Action, AuthorizationContext, AuthorizationDecision, AuthorizationFacts, AuthorizationRequest,
    BuiltinPolicyProvider, CredentialKind, IsolationProfile, PolicyProvider, ResourceDescriptor,
    ResourceType, ScopeSet, Subject, SubjectContext,
};
use ma_domain::identity::Role;
use serde_json::{Value, json};
use sqlx::{Postgres, Transaction};

use super::DreamLease;
use crate::audit::{
    AuthorizationAudit, AuthorizationOutcome, AuthorizationReason, ExecutionIdentity,
};
use crate::resource_access::{
    PrincipalActivityFacts, load_principal_activity_facts, load_resource_attribution,
    parse_timestamp, transaction_now,
};
use crate::{Store, StoreError};

/// Stable machine-readable cause of a failed creator re-check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DreamRecheckCause {
    /// Recorded creator principal is missing, disabled, or not a user/service principal.
    CreatorUnavailable,
    /// Human creator is no longer an active Workspace member.
    MembershipRemoved,
    /// Recorded creator can no longer view one of the Dream's inputs.
    InputAccessRevoked,
    /// Dream has no recorded creator and at least one input resource has an owner.
    OwnedInputWithoutCreator,
}

impl DreamRecheckCause {
    /// Returns the stored audit `details` value for this cause.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CreatorUnavailable => "creator_unavailable",
            Self::MembershipRemoved => "membership_removed",
            Self::InputAccessRevoked => "input_access_revoked",
            Self::OwnedInputWithoutCreator => "owned_input_without_creator",
        }
    }
}

/// Creator and input state behind a failed Dream execution re-check, used to
/// populate the structured denial audit written with the fenced failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DreamCreatorDenial {
    /// Recorded creator principal; `None` for historical or background dreams.
    pub creator_principal_id: Option<String>,
    /// Global human user when the recorded creator is an active human member.
    pub creator_user_id: Option<String>,
    /// Cause of the denial.
    pub cause: DreamRecheckCause,
    /// Input resource the creator can no longer view, when an input caused it.
    pub denied_input: Option<(ResourceType, String)>,
}

impl DreamCreatorDenial {
    fn new(
        creator_principal_id: Option<&str>,
        creator_user_id: Option<&str>,
        cause: DreamRecheckCause,
        denied_input: Option<(ResourceType, &str)>,
    ) -> Self {
        Self {
            creator_principal_id: creator_principal_id.map(str::to_owned),
            creator_user_id: creator_user_id.map(str::to_owned),
            cause,
            denied_input: denied_input.map(|(kind, id)| (kind, id.to_owned())),
        }
    }

    fn details(&self) -> Value {
        let mut details = json!({ "cause": self.cause.as_str() });
        if let (Some((resource_type, resource_id)), Some(object)) =
            (&self.denied_input, details.as_object_mut())
        {
            object.insert(
                "input_resource_type".to_owned(),
                Value::String(resource_type.as_str().to_owned()),
            );
            object.insert(
                "input_resource_id".to_owned(),
                Value::String(resource_id.clone()),
            );
        }
        details
    }
}

/// Evaluated subject built from a Dream's recorded creator.
struct CreatorSubject {
    context: SubjectContext,
    credential: CredentialKind,
    user_id: Option<String>,
}

impl Store {
    /// Re-checks a Dream's recorded creator against every input reference.
    ///
    /// Returns `Ok(None)` when the creator still authorizes every input, and
    /// `Ok(Some(denial))` when the execution must fail closed. `inputs` are
    /// references only; no input content is read. A missing input row is not a
    /// re-check failure: the existing input-validation path reports it.
    pub async fn recheck_dream_creator_access(
        &self,
        workspace_id: &str,
        created_by_principal_id: Option<&str>,
        inputs: &[(ResourceType, &str)],
        profile: IsolationProfile,
    ) -> Result<Option<DreamCreatorDenial>, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let denial = self
            .recheck_dream_creator_tx(
                &mut tx,
                workspace_id,
                created_by_principal_id,
                inputs,
                profile,
            )
            .await?;
        tx.commit().await?;
        Ok(denial)
    }

    /// Appends the mandatory `authorization_revoked` denial audit row for a failed
    /// re-check inside the fenced terminal transaction.
    pub(super) async fn append_dream_revoked_audit(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        lease: &DreamLease,
        denial: &DreamCreatorDenial,
    ) -> Result<(), StoreError> {
        let details = denial.details();
        self.append_authorization_audit_tx(
            tx,
            &AuthorizationAudit {
                workspace_id: &lease.workspace_id,
                actor: super::DREAM_EXECUTOR_ACTOR,
                action: "dream.use",
                resource_type: Some("dream"),
                resource_id: Some(&lease.dream_id),
                outcome: AuthorizationOutcome::Deny,
                request_id: None,
                principal_id: denial.creator_principal_id.as_deref(),
                user_id: denial.creator_user_id.as_deref(),
                subject_type: denial.creator_principal_id.as_deref().map(|_| "principal"),
                subject_id: denial.creator_principal_id.as_deref(),
                execution_identity: Some(ExecutionIdentity::DreamExecutor),
                isolation_action: Some("access_denied"),
                reason: Some(AuthorizationReason::AuthorizationRevoked),
                details: Some(&details),
            },
        )
        .await
    }

    async fn recheck_dream_creator_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        created_by_principal_id: Option<&str>,
        inputs: &[(ResourceType, &str)],
        profile: IsolationProfile,
    ) -> Result<Option<DreamCreatorDenial>, StoreError> {
        let creator = self
            .dream_creator_evaluation(tx, workspace_id, created_by_principal_id)
            .await?;
        let creator = match creator {
            Ok(subject) => subject,
            Err(denial) => return Ok(Some(denial)),
        };
        let now = parse_timestamp(transaction_now(tx).await?);
        for &(resource_type, resource_id) in inputs {
            let owner =
                load_resource_attribution(tx, workspace_id, resource_type, resource_id, false)
                    .await?
                    .and_then(|facts| facts.owner);
            match (&creator, owner) {
                (CreatorEvaluation::WithoutCreator, Some(_)) => {
                    return Ok(Some(DreamCreatorDenial::new(
                        None,
                        None,
                        DreamRecheckCause::OwnedInputWithoutCreator,
                        Some((resource_type, resource_id)),
                    )));
                }
                (CreatorEvaluation::WithCreator(subject), owner) => {
                    let descriptor = ResourceDescriptor {
                        workspace_id: workspace_id.to_owned(),
                        resource_type,
                        resource_id: resource_id.to_owned(),
                        owner,
                    };
                    if !self
                        .creator_allows_view(tx, subject, profile, &now, descriptor)
                        .await?
                    {
                        return Ok(Some(DreamCreatorDenial::new(
                            Some(subject.context.primary.subject_id.as_str()),
                            subject.user_id.as_deref(),
                            DreamRecheckCause::InputAccessRevoked,
                            Some((resource_type, resource_id)),
                        )));
                    }
                }
                (CreatorEvaluation::WithoutCreator, None) => {}
            }
        }
        Ok(None)
    }

    /// Resolves the recorded creator into an evaluated subject, or the denial that
    /// stops the execution before any input is inspected.
    async fn dream_creator_evaluation(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        created_by_principal_id: Option<&str>,
    ) -> Result<Result<CreatorEvaluation, DreamCreatorDenial>, StoreError> {
        let Some(principal_id) = created_by_principal_id else {
            return Ok(Ok(CreatorEvaluation::WithoutCreator));
        };
        let facts = load_principal_activity_facts(tx, workspace_id, principal_id).await?;
        let Some(facts) = facts else {
            return Ok(Err(DreamCreatorDenial::new(
                Some(principal_id),
                None,
                DreamRecheckCause::CreatorUnavailable,
                None,
            )));
        };
        let unavailable = || {
            Ok(Err(DreamCreatorDenial::new(
                Some(principal_id),
                facts.user_id.as_deref(),
                DreamRecheckCause::CreatorUnavailable,
                None,
            )))
        };
        match facts.kind.as_str() {
            "user" if facts.disabled => unavailable(),
            "user" if !facts.active_human_member => Ok(Err(DreamCreatorDenial::new(
                Some(principal_id),
                facts.user_id.as_deref(),
                DreamRecheckCause::MembershipRemoved,
                None,
            ))),
            "service_account" if facts.disabled => unavailable(),
            "user" | "service_account" => Ok(Ok(CreatorEvaluation::WithCreator(
                creator_subject(workspace_id, principal_id, &facts, tx).await?,
            ))),
            _ => unavailable(),
        }
    }

    async fn creator_allows_view(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        subject: &CreatorSubject,
        profile: IsolationProfile,
        now: &str,
        descriptor: ResourceDescriptor,
    ) -> Result<bool, StoreError> {
        let grants = self
            .load_matching_grants(
                tx,
                &subject.context.workspace_id,
                descriptor.resource_type,
                &descriptor.resource_id,
                &subject.context.effective_subjects,
            )
            .await?;
        let request = AuthorizationRequest {
            subject: subject.context.clone(),
            resource: descriptor,
            action: Action::View,
            context: AuthorizationContext {
                credential: subject.credential,
                request_id: None,
            },
        };
        let facts = AuthorizationFacts {
            profile,
            workspace_archived: false,
            matching_grants: grants,
            recorded_creator: None,
            now: now.to_owned(),
        };
        Ok(
            BuiltinPolicyProvider::for_profile(profile).decide(&request, &facts)
                == AuthorizationDecision::Allow,
        )
    }
}

enum CreatorEvaluation {
    /// Historical or background Dream with no recorded creator.
    WithoutCreator,
    /// Dream with a recorded user or service principal to evaluate per input.
    WithCreator(CreatorSubject),
}

/// Builds the evaluated subject for a recorded Dream creator.
///
/// The creator is evaluated with the Workspace RBAC role recorded for it, so an
/// administrator creator keeps the visibility the equivalent HTTP request would
/// have. A creator principal with no recorded role is evaluated as the
/// least-privileged role.
async fn creator_subject(
    workspace_id: &str,
    principal_id: &str,
    facts: &PrincipalActivityFacts,
    tx: &mut Transaction<'_, Postgres>,
) -> Result<CreatorSubject, StoreError> {
    let roles = crate::mutation_guard::principal_roles(tx, workspace_id, principal_id).await?;
    let primary = Subject::principal(principal_id);
    let mut effective_subjects = vec![primary.clone()];
    if facts.active_human_member {
        effective_subjects.push(Subject::workspace_members(workspace_id));
    }
    Ok(CreatorSubject {
        context: SubjectContext {
            workspace_id: workspace_id.to_owned(),
            primary,
            effective_subjects,
            workspace_role: Role::highest(roles).unwrap_or(Role::Viewer),
            scopes: ScopeSet::empty(),
            break_glass: None,
        },
        credential: if facts.kind == "user" {
            CredentialKind::HumanBoundKey
        } else {
            CredentialKind::ServiceKey
        },
        user_id: facts.user_id.clone(),
    })
}
